package server

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"
)

const maxBrowserJSONUnits = 1_000_000
const maxBrowserJSONDepth = 64
const maxBrowserJSONOutput = 4_000_000

var jsonIndent = strings.Repeat("  ", maxBrowserJSONDepth)
var jsonPreservingHeaders = [...]string{"Content-Encoding", "Content-Disposition", "ETag", "Content-Digest", "Digest", "Content-MD5"}

// WithBrowserJSONFormatting enables negotiation for buffered JSON replies sent through
// WriteJSON and WriteJSONBytes. Raw writes and streams flow directly to the transport.
func WithBrowserJSONFormatting(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodGet && findBrowserJSON(w) == nil {
			mode := request.Header.Values("Sec-Fetch-Mode")
			w = &browserJSONWriter{ResponseWriter: w, navigate: len(mode) == 1 && mode[0] == "navigate"}
		}
		next.ServeHTTP(w, request)
	})
}

// WriteJSON marshals an application-owned value before committing its status and headers.
// WithBrowserJSONFormatting can present it as readable JSON during direct navigation.
func WriteJSON(w http.ResponseWriter, status int, value any) error {
	body, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return WriteJSONBytes(w, status, append(body, '\n'))
}

// WriteJSONBytes sends buffered serialized JSON, retaining the caller's content type when set.
// Navigation formatting preserves number and string tokens without a decode/encode round trip.
func WriteJSONBytes(w http.ResponseWriter, status int, body []byte) error {
	headers := w.Header()
	if headers.Get("Content-Type") == "" {
		headers.Set("Content-Type", "application/json; charset=utf-8")
	}
	if request := findBrowserJSON(w); request != nil && eligibleBrowserJSON(headers, body) {
		varyByFetchMode(headers)
		if request.navigate {
			if formatted := formatBrowserJSON(body); formatted != nil && !bytes.Equal(formatted, body) {
				body = formatted
				headers.Set("Content-Length", strconv.Itoa(len(body)))
			}
		}
	}
	w.WriteHeader(status)
	_, err := w.Write(body)
	return err
}

// browserJSONWriter carries request metadata without intercepting any transport writes.
type browserJSONWriter struct {
	http.ResponseWriter
	navigate bool
}

// Unwrap exposes underlying transport capabilities to http.ResponseController.
func (w *browserJSONWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Flush forwards explicit flushes to streaming transports.
func (w *browserJSONWriter) Flush() { _ = w.FlushError() }

// FlushError retains flush errors for callers using the response controller.
func (w *browserJSONWriter) FlushError() error {
	return http.NewResponseController(w.ResponseWriter).Flush()
}

// Hijack delegates an application-authorized connection upgrade.
func (w *browserJSONWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return http.NewResponseController(w.ResponseWriter).Hijack()
}

// ReadFrom copies a stream directly to the existing transport.
func (w *browserJSONWriter) ReadFrom(source io.Reader) (int64, error) {
	return io.Copy(w.ResponseWriter, source)
}

// Push delegates server push when the underlying transport supports it.
func (w *browserJSONWriter) Push(target string, options *http.PushOptions) error {
	if transport, ok := w.ResponseWriter.(http.Pusher); ok {
		return transport.Push(target, options)
	}
	return http.ErrNotSupported
}

// findBrowserJSON locates request metadata through other framework middleware.
func findBrowserJSON(w http.ResponseWriter) *browserJSONWriter {
	for w != nil {
		if writer, ok := w.(*browserJSONWriter); ok {
			return writer
		}
		wrapper, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			break
		}
		w = wrapper.Unwrap()
	}
	return nil
}

// eligibleBrowserJSON selects the same bounded JSON representation as the TypeScript send hook.
func eligibleBrowserJSON(headers http.Header, body []byte) bool {
	contentType := headers.Get("Content-Type")
	if mediaType, _, parameters := strings.Cut(contentType, ";"); parameters {
		contentType = strings.TrimRight(mediaType, " \t")
	}
	if !strings.EqualFold(contentType, "application/json") {
		return false
	}
	for _, name := range jsonPreservingHeaders {
		if _, present := headers[http.CanonicalHeaderKey(name)]; present {
			return false
		}
	}
	return len(body) <= maxBrowserJSONUnits ||
		len(body) <= 3*maxBrowserJSONUnits && browserJSONUnits(body) <= maxBrowserJSONUnits
}

// varyByFetchMode protects cached representations while preserving every existing Vary field.
func varyByFetchMode(headers http.Header) {
	for _, value := range headers.Values("Vary") {
		for token := range strings.SplitSeq(value, ",") {
			token = strings.TrimSpace(token)
			if token == "*" || strings.EqualFold(token, "Sec-Fetch-Mode") {
				return
			}
		}
	}
	if values := strings.Join(headers.Values("Vary"), ", "); values != "" {
		headers.Set("Vary", values+", Sec-Fetch-Mode")
	} else {
		headers.Set("Vary", "Sec-Fetch-Mode")
	}
}

// browserJSONUnits measures UTF-16 code units, the same limit used by the pinned adapter.
func browserJSONUnits(data []byte) int {
	units := 0
	for _, character := range string(data) {
		units++
		if character >= 0x10000 {
			units++
		}
	}
	return units
}

// formatBrowserJSON indents a validated document without interpreting any scalar values.
// It returns nil on invalid input or when the nesting or formatted-size budget is exhausted.
func formatBrowserJSON(source []byte) []byte {
	if !utf8.Valid(source) || !json.Valid(source) {
		return nil
	}
	output := make([]byte, 0, len(source))
	depth, units := 0, 0
	for index := 0; index < len(source); {
		start := len(output)
		token := source[index]
		index++
		switch token {
		case ' ', '\n', '\r', '\t':
			continue
		case '"':
			end := stringTokenEnd(source, index)
			output = append(output, source[index-1:end]...)
			index = end
		case '{', '[':
			output = append(output, token)
			index = skipJSONSpace(source, index)
			if source[index] == '}' || source[index] == ']' {
				output = append(output, source[index])
				index++
			} else {
				if depth == maxBrowserJSONDepth {
					return nil
				}
				depth++
				output = appendJSONIndent(output, depth)
			}
		case '}', ']':
			depth--
			output = append(appendJSONIndent(output, depth), token)
		case ',':
			output = appendJSONIndent(append(output, token), depth)
		case ':':
			output = append(output, ':', ' ')
		default:
			output = append(output, token)
		}
		units += browserJSONUnits(output[start:])
		if units > maxBrowserJSONOutput {
			return nil
		}
	}
	return output
}

// stringTokenEnd finds the first byte after a string in already validated JSON.
func stringTokenEnd(source []byte, index int) int {
	for source[index] != '"' {
		if source[index] == '\\' {
			index++
		}
		index++
	}
	return index + 1
}

// skipJSONSpace finds the next token after a validated opening delimiter.
func skipJSONSpace(source []byte, index int) int {
	for strings.IndexByte(" \t\r\n", source[index]) >= 0 {
		index++
	}
	return index
}

// appendJSONIndent writes a newline and one pair of spaces per container.
func appendJSONIndent(output []byte, depth int) []byte {
	return append(append(output, '\n'), jsonIndent[:2*depth]...)
}
