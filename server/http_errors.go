package server

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"

	"github.com/db3ai/framework-go/internal/ulid"
)

const publicFailureMessage = "Unexpected server error"

// httpErrorBoundaryKey marks framework-owned input failures for the protected client envelope.
type httpErrorBoundaryKey struct{}

const maxErrorEvidenceBytes = 16 * 1024

// HTTPErrorOptions configures the opt-in HTTP response boundary.
type HTTPErrorOptions struct {
	// Environment selects diagnostics only for explicit development environments.
	Environment string
	// Logger records server-only diagnostics. Nil uses slog.Default.
	Logger *slog.Logger
	// OnServerError receives one server-only support record per failed response.
	OnServerError func(ServerErrorContext) error
}

// ServerErrorContext carries the original failure and a bounded body for trusted logging.
type ServerErrorContext struct {
	Method       string
	Path         string
	StatusCode   int
	Reference    string
	Err          error
	ResponseBody string
	Stack        []byte
}

// WithHTTPErrorBoundary protects ordinary 5xx replies and records failures before commitment.
// Previously committed responses keep their status and terminate if their handler panics.
// Buffered JSON navigation formatting runs after the boundary has selected the reply.
func WithHTTPErrorBoundary(next http.Handler, options HTTPErrorOptions) http.Handler {
	logger := options.Logger
	if logger == nil {
		logger = slog.Default()
	}
	development := developmentHTTPEnvironment(options.Environment)
	return WithBrowserJSONFormatting(http.HandlerFunc(func(out http.ResponseWriter, request *http.Request) {
		writer := &failureWriter{ResponseWriter: out, development: development, method: request.Method}
		defer func() {
			failure := recover()
			if failure == http.ErrAbortHandler {
				panic(failure)
			}
			started := writer.committed || writer.hijacked
			if failure != nil {
				if original, ok := failure.(error); ok {
					writer.failure = original
				} else {
					writer.failure = fmt.Errorf("%v", failure)
				}
				writer.stack = debug.Stack()
			}
			if writer.failure != nil && !started && (failure != nil || !writer.isFailure()) {
				writer.status = http.StatusInternalServerError
			}
			if writer.isFailure() || writer.failure != nil {
				writer.record(request, logger, options.OnServerError)
			}
			if writer.replaceBody() {
				_ = writer.commitFailure()
			}
			if failure != nil && started {
				panic(http.ErrAbortHandler)
			}
		}()
		ctx := context.WithValue(request.Context(), httpErrorBoundaryKey{}, true)
		next.ServeHTTP(writer, request.WithContext(ctx))
	}))
}

// RecordHTTPError marks a private failure so a handler cannot relabel it as a client or success response.
// It is safe to call from a handler shared with a host that has not installed the boundary.
func RecordHTTPError(w http.ResponseWriter, err error) {
	if err == nil {
		return
	}
	for w != nil {
		if writer, ok := w.(*failureWriter); ok {
			if writer.failure == nil {
				writer.failure = err
			}
			return
		}
		wrapper, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return
		}
		w = wrapper.Unwrap()
	}
}

// developmentHTTPEnvironment recognizes the same explicit environments as the TypeScript boundary.
func developmentHTTPEnvironment(environment string) bool {
	switch strings.ToLower(strings.TrimSpace(environment)) {
	case "dev", "develop", "development", "local", "test":
		return true
	default:
		return false
	}
}

type failureWriter struct {
	http.ResponseWriter
	method      string
	development bool
	status      int
	failure     error
	reference   string
	body        []byte
	stack       []byte
	committed   bool
	replaced    bool
	hijacked    bool
}

// WriteHeader delays a replaceable failure while forwarding ordinary and informational responses.
func (w *failureWriter) WriteHeader(code int) {
	if w.status != 0 || w.hijacked {
		return
	}
	if code >= 100 && code < 200 && code != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(code)
		return
	}
	if w.failure != nil && (code < 500 || code >= 600) {
		code = http.StatusInternalServerError
	}
	w.status = code
	if !w.replaceBody() {
		w.ResponseWriter.WriteHeader(code)
		w.committed = true
	}
}

// Write retains a bounded diagnostic body only for failures.
func (w *failureWriter) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if w.isFailure() {
		w.body = append(w.body, data[:min(len(data), maxErrorEvidenceBytes-len(w.body))]...)
		if w.replaced || w.replaceBody() {
			return len(data), nil
		}
	}
	return w.ResponseWriter.Write(data)
}

// Unwrap preserves the server controller's underlying deadline and duplex capabilities.
func (w *failureWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Flush makes the error boundary usable with standard streaming handlers.
func (w *failureWriter) Flush() { _ = w.FlushError() }

// FlushError commits a safe envelope before an explicit flush of a pending failure.
func (w *failureWriter) FlushError() error {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if w.replaceBody() {
		if err := w.commitFailure(); err != nil {
			return err
		}
	}
	return http.NewResponseController(w.ResponseWriter).Flush()
}

// Hijack preserves authorized upgrades and prevents bypassing a pending failure.
func (w *failureWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if w.isFailure() || w.failure != nil {
		return nil, nil, http.ErrNotSupported
	}
	connection, buffer, err := http.NewResponseController(w.ResponseWriter).Hijack()
	w.hijacked = err == nil
	return connection, buffer, err
}

// isFailure checks the final status, excluding transport informational headers.
func (w *failureWriter) isFailure() bool { return w.status >= 500 && w.status < 600 }

// replaceBody identifies failures whose wire body still belongs to the boundary.
func (w *failureWriter) replaceBody() bool {
	return !w.hijacked && !w.committed && w.isFailure() && (!w.development || w.failure != nil)
}

// failureReference generates one id for the reply, application observer and server log.
func (w *failureWriter) failureReference() string {
	if w.reference == "" {
		w.reference, _ = ulid.New()
	}
	return w.reference
}

// commitFailure sends only the response envelope owned by the boundary.
func (w *failureWriter) commitFailure() error {
	message := publicFailureMessage
	if w.development && w.failure != nil {
		message = w.failure.Error()
	}
	payload, _ := json.Marshal(map[string]string{"error": "server_error", "message": message, "reference": w.failureReference()})
	headers := w.Header()
	for _, name := range []string{"Content-Encoding", "Content-Range", "Content-Disposition", "ETag", "Digest", "Content-Digest", "Content-MD5", "Trailer", "Transfer-Encoding"} {
		headers.Del(name)
	}
	for name := range headers {
		if strings.HasPrefix(name, http.TrailerPrefix) {
			delete(headers, name)
		}
	}
	headers.Set("Content-Type", "application/json")
	headers.Set("Content-Length", strconv.Itoa(len(payload)))
	headers.Set("Cache-Control", "no-store")
	w.committed = true
	w.replaced = true
	if w.method == http.MethodHead {
		w.ResponseWriter.WriteHeader(w.status)
		return nil
	}
	return WriteJSONBytes(w.ResponseWriter, w.status, payload)
}

// record preserves the original error once, keeping observer errors out of the reply.
func (w *failureWriter) record(request *http.Request, logger *slog.Logger, observe func(ServerErrorContext) error) {
	status := w.status
	if status < 500 {
		status = http.StatusInternalServerError
	}
	failure := w.failure
	if failure == nil {
		failure = errors.New(http.StatusText(status))
	}
	record := ServerErrorContext{Method: request.Method, Path: request.URL.Path, StatusCode: status,
		Reference: w.failureReference(), Err: failure, ResponseBody: string(w.body), Stack: w.stack}
	context := request.Context()
	logger = requestLogger(context, logger)
	logger.ErrorContext(context, "Request failed with server error", "reference", record.Reference,
		"requestMethod", record.Method, "requestPath", record.Path, "statusCode", record.StatusCode,
		"err", record.Err, "responseBody", record.ResponseBody, "stack", string(record.Stack))
	if observe == nil {
		return
	}
	defer func() {
		if cause := recover(); cause != nil {
			logger.ErrorContext(context, "Server error observer failed", "reference", record.Reference, "err", cause)
		}
	}()
	if err := observe(record); err != nil {
		logger.ErrorContext(context, "Server error observer failed", "reference", record.Reference, "err", err)
	}
}
