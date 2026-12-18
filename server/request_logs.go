package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/db3ai/framework-go/internal/ulid"
)

// RequestLogOptions configures exchange capture independently of the request lifecycle.
type RequestLogOptions struct {
	Environment   string
	RequestBodies bool
	// LogHiddenRequestBodies enables markers for excluded routes in request-only mode.
	LogHiddenRequestBodies bool
	MaxBodyBytes           int
	Exclude                func(*http.Request) bool
}

type requestLoggerKey struct{}

// requestLogState shares correlation and body privacy across derived request contexts.
type requestLogState struct {
	id       string
	hideBody atomic.Bool
}

// HideRequestBody keeps the entire request body out of the exchange log.
// Call from trusted route code. The body remains available to the handler.
func HideRequestBody(request *http.Request) {
	if state, ok := request.Context().Value(requestLoggerKey{}).(*requestLogState); ok {
		state.hideBody.Store(true)
	}
}

// WithRequestLogging adds correlated request records and bounded, route-aware
// previews. Streaming bodies and upgrade data flow through the original transport.
func WithRequestLogging(next http.Handler, logger *slog.Logger, options RequestLogOptions) http.Handler {
	if logger == nil {
		return next
	}
	environment := strings.ToLower(strings.TrimSpace(options.Environment))
	development := environment == "development" || environment == "dev" || environment == "local"
	limit := options.MaxBodyBytes
	if limit <= 0 {
		limit = 16384
	}
	limit = min(limit, 65536)
	return http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		id, _ := ulid.New()
		start := time.Now()
		logger := logger.With("reqId", id)
		state := &requestLogState{id: id}
		request = request.WithContext(context.WithValue(request.Context(), requestLoggerKey{}, state))
		path := request.URL.EscapedPath()
		logger.InfoContext(request.Context(), "incoming request", "req", map[string]any{
			"method": request.Method, "url": path,
		})

		writer := &exchangeWriter{ResponseWriter: w}
		var input *requestPreview
		enabled := logger.Enabled(request.Context(), slog.LevelInfo) && environment != "test"
		capture := enabled && (development || options.RequestBodies) && (options.Exclude == nil || !options.Exclude(request))
		hiddenOnly := enabled && !development && options.RequestBodies && options.LogHiddenRequestBodies
		if capture || hiddenOnly {
			if request.Body != nil && request.Body != http.NoBody {
				input = &requestPreview{ReadCloser: request.Body, state: state}
				if capture {
					input.body.limit = limit
				}
				request.Body = input
			}
			if development {
				writer.body.limit = limit
			}
		}
		completed := false
		defer func() {
			if !completed {
				logger.WarnContext(request.Context(), "request aborted")
			}
		}()
		next.ServeHTTP(writer, request)
		completed = true

		if capture || hiddenOnly && state.hideBody.Load() {
			body := bodyPreview{}
			if input != nil {
				body = input.body
			}
			var requestBody map[string]any
			if state.hideBody.Load() {
				requestBody = map[string]any{"kind": "hidden", "note": "This route marks its input secret."}
			} else {
				requestBody = body.capture(request.Header.Get("Content-Type"))
			}
			if development {
				logger.InfoContext(request.Context(), "request exchange", "httpExchange", map[string]any{
					"request": map[string]any{"method": request.Method, "url": path,
						"headers": safeHeaders(request.Header), "body": requestBody},
					"response": map[string]any{"statusCode": writer.statusCode(),
						"headers": safeHeaders(writer.Header()), "body": writer.body.capture(writer.Header().Get("Content-Type"))},
				})
			} else if body.size > 0 {
				logger.InfoContext(request.Context(), "request body", "requestHeaders", safeHeaders(request.Header),
					"requestBody", requestBody)
			}
		}
		logger.InfoContext(request.Context(), "request completed", "res", map[string]int{"statusCode": writer.statusCode()},
			"responseTime", float64(time.Since(start))/float64(time.Millisecond))
	})
}

// requestLogger retrieves an existing correlated logger while leaving standalone error boundaries usable.
func requestLogger(ctx context.Context, fallback *slog.Logger) *slog.Logger {
	if state, ok := ctx.Value(requestLoggerKey{}).(*requestLogState); ok {
		return fallback.With("reqId", state.id)
	}
	return fallback
}

// bodyPreview retains at most a configured prefix while counting forwarded bytes.
type bodyPreview struct {
	limit  int
	size   int64
	bytes  []byte
	stream bool
}

// observe keeps only bytes already read or written by the underlying handler.
func (preview *bodyPreview) observe(data []byte) {
	preview.size += int64(len(data))
	if !preview.stream && len(preview.bytes) < preview.limit {
		preview.bytes = append(preview.bytes, data[:min(len(data), preview.limit-len(preview.bytes))]...)
	}
}

// capture renders complete structured previews and classifies opaque or partial bodies.
func (preview bodyPreview) capture(contentType string) map[string]any {
	body := map[string]any{"kind": "empty"}
	if contentType != "" {
		body["contentType"] = contentType
	}
	if preview.stream {
		body["kind"] = "stream"
		return body
	}
	if preview.size == 0 {
		return body
	}
	body["sizeBytes"] = preview.size
	contentType = strings.ToLower(contentType)
	structured := strings.Contains(contentType, "json") || strings.Contains(contentType, "x-www-form-urlencoded")
	text := strings.HasPrefix(contentType, "text/") || strings.Contains(contentType, "xml") || strings.Contains(contentType, "javascript")
	if !text && !structured {
		body["kind"] = "binary"
		return body
	}
	body["kind"] = "text"
	if structured {
		body["kind"] = "json"
	}
	if int64(len(preview.bytes)) < preview.size {
		body["truncated"] = true
		return body
	}
	if structured {
		if value, ok := structuredPreview(preview.bytes, contentType); ok {
			budget := 2000
			body["value"] = sanitizeBody(value, 0, &budget)
		}
	} else {
		body["value"] = string(preview.bytes)
	}
	return body
}

// structuredPreview parses JSON or URL-encoded data before redacting credential fields.
func structuredPreview(data []byte, contentType string) (any, bool) {
	if strings.Contains(contentType, "x-www-form-urlencoded") {
		values, err := url.ParseQuery(string(data))
		result := make(map[string]any, len(values))
		for name, entries := range values {
			if len(entries) == 1 {
				result[name] = entries[0]
			} else {
				result[name] = entries
			}
		}
		return result, err == nil
	}
	if !json.Valid(data) {
		return nil, false
	}
	var value any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	err := decoder.Decode(&value)
	return value, err == nil
}

// sanitizeBody masks nested credential values without retaining the original payload.
func sanitizeBody(value any, depth int, remaining *int) any {
	switch data := value.(type) {
	case map[string]any:
		if depth >= 12 {
			return "[Maximum depth reached]"
		}
		captured := make(map[string]any, min(len(data), *remaining))
		for name, child := range data {
			if *remaining == 0 {
				captured["[capture]"] = "Property limit reached"
				break
			}
			*remaining--
			if sensitiveBodyField(name, child) {
				captured[name] = "[REDACTED]"
			} else {
				captured[name] = sanitizeBody(child, depth+1, remaining)
			}
		}
		return captured
	case []any:
		if depth >= 12 {
			return "[Maximum depth reached]"
		}
		captured := make([]any, 0, min(len(data), *remaining))
		for _, child := range data {
			if *remaining == 0 {
				captured = append(captured, "[Capture limit reached]")
				break
			}
			*remaining--
			captured = append(captured, sanitizeBody(child, depth+1, remaining))
		}
		return captured
	}
	return value
}

var sensitiveFieldSeparators = strings.NewReplacer("-", "", "_", "")

// sensitiveBodyField masks credential fields and recognizes names such as newPassword,
// while preserving numeric telemetry under unrelated names such as maxTokens.
func sensitiveBodyField(name string, value any) bool {
	name = sensitiveFieldSeparators.Replace(strings.ToLower(name))
	switch name {
	case "credential", "code", "otp", "twofactor", "recoverycodes", "challenge":
		return true
	}
	switch value.(type) {
	case string, []string, []any:
		return credentialName(name)
	default:
		return false
	}
}

// credentialName checks a normalized key for credential-bearing names.
func credentialName(name string) bool {
	for _, word := range []string{"password", "passphrase", "secret", "token", "apikey", "privatekey", "authorization", "cookie"} {
		if strings.Contains(name, word) {
			return true
		}
	}
	return false
}

// safeHeaders retains bounded metadata, masking authorization and cookie values.
func safeHeaders(headers http.Header) map[string]string {
	result := make(map[string]string, min(len(headers), 64))
	for name, values := range headers {
		if len(result) >= 64 {
			break
		}
		if len(values) == 0 {
			continue
		}
		lower := strings.ToLower(name)
		normalized := sensitiveFieldSeparators.Replace(lower)
		if credentialName(normalized) || strings.Contains(normalized, "key") ||
			strings.Contains(normalized, "auth") || strings.Contains(normalized, "signature") {
			result[lower] = "[REDACTED]"
		} else {
			value := values[0]
			end := min(len(value), 1024)
			for end < len(value) && !utf8.RuneStart(value[end]) && end > 0 {
				end--
			}
			result[lower] = value[:end]
		}
	}
	return result
}

// requestPreview observes the handler's reads without reading or replacing the payload.
type requestPreview struct {
	io.ReadCloser
	body  bodyPreview
	state *requestLogState
}

// Read forwards the underlying reader result and observes only the bytes it returned.
func (preview *requestPreview) Read(data []byte) (int, error) {
	count, err := preview.ReadCloser.Read(data)
	if preview.state.hideBody.Load() {
		preview.body.size += int64(count)
	} else {
		preview.body.observe(data[:count])
	}
	return count, err
}

// exchangeWriter observes the committed status and preserves transport control methods.
type exchangeWriter struct {
	http.ResponseWriter
	status int
	body   bodyPreview
}

// statusCode supplies the default HTTP status for a handler that wrote no body.
func (writer *exchangeWriter) statusCode() int {
	if writer.status == 0 {
		return http.StatusOK
	}
	return writer.status
}

// Unwrap gives ResponseController access to the original transport.
func (writer *exchangeWriter) Unwrap() http.ResponseWriter { return writer.ResponseWriter }

// WriteHeader observes the first terminal status while preserving informational replies.
func (writer *exchangeWriter) WriteHeader(status int) {
	if writer.status == 0 && (status >= 200 || status == http.StatusSwitchingProtocols) {
		writer.status = status
	}
	writer.ResponseWriter.WriteHeader(status)
}

// Write observes bytes accepted by the response transport.
func (writer *exchangeWriter) Write(data []byte) (int, error) {
	if writer.status == 0 {
		writer.status = http.StatusOK
	}
	count, err := writer.ResponseWriter.Write(data)
	writer.body.observe(data[:count])
	return count, err
}

// Flush lets existing streaming handlers send output immediately.
func (writer *exchangeWriter) Flush() { _ = writer.FlushError() }

// FlushError classifies the body as streamed and forwards the flush unchanged.
func (writer *exchangeWriter) FlushError() error {
	writer.body.stream = true
	writer.body.bytes = nil
	if writer.status == 0 {
		writer.status = http.StatusOK
	}
	return http.NewResponseController(writer.ResponseWriter).Flush()
}

// Hijack delegates upgrades and omits all subsequent frames from logging.
func (writer *exchangeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	connection, buffer, err := http.NewResponseController(writer.ResponseWriter).Hijack()
	if err == nil {
		writer.status = http.StatusSwitchingProtocols
		writer.body.stream = true
		writer.body.bytes = nil
	}
	return connection, buffer, err
}

// ReadFrom preserves the underlying transport's bulk copy path and classifies it as a stream.
func (writer *exchangeWriter) ReadFrom(source io.Reader) (int64, error) {
	writer.body.stream = true
	writer.body.bytes = nil
	if writer.status == 0 {
		writer.status = http.StatusOK
	}
	return io.Copy(writer.ResponseWriter, source)
}

// Push preserves HTTP/2 push for transports that support it.
func (writer *exchangeWriter) Push(target string, options *http.PushOptions) error {
	if transport, ok := writer.ResponseWriter.(http.Pusher); ok {
		return transport.Push(target, options)
	}
	return http.ErrNotSupported
}
