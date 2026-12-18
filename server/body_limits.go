package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
)

// WithBufferedBodyLimit collects at most maximum request bytes before invoking next.
// A declared or counted overflow receives a 413. Use http.MaxBytesReader directly
// when the application needs to stream the input to another service.
func WithBufferedBodyLimit(next http.Handler, maximum int64) http.Handler {
	return withBufferedBodyLimit(next, maximum, false)
}

// WithBufferedJSONBodyLimit bounds input and checks application/json syntax before the handler.
// The HTTP error boundary selects the protected response format when enabled.
func WithBufferedJSONBodyLimit(next http.Handler, maximum int64) http.Handler {
	return withBufferedBodyLimit(next, maximum, true)
}

// withBufferedBodyLimit reads bounded input before passing the same bytes to the handler.
func withBufferedBodyLimit(next http.Handler, maximum int64, validateJSON bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.ContentLength > maximum {
			writeBodyFailure(w, request, http.StatusRequestEntityTooLarge, "Request body is too large")
			return
		}
		var body []byte
		if request.Body != nil && request.Body != http.NoBody {
			var err error
			body, err = io.ReadAll(http.MaxBytesReader(w, request.Body, maximum))
			if err != nil {
				var overflow *http.MaxBytesError
				if errors.As(err, &overflow) {
					writeBodyFailure(w, request, http.StatusRequestEntityTooLarge, "Request body is too large")
				} else if request.Context().Err() == nil {
					writeBodyFailure(w, request, http.StatusBadRequest, "Invalid request.")
				}
				return
			}
		}
		contentType, _, _ := strings.Cut(request.Header.Get("Content-Type"), ";")
		if validateJSON && strings.EqualFold(strings.TrimSpace(contentType), "application/json") {
			if len(body) == 0 {
				writeBodyFailure(w, request, http.StatusBadRequest, "Body cannot be empty when content-type is set to 'application/json'")
				return
			}
			if !json.Valid(body) {
				writeBodyFailure(w, request, http.StatusBadRequest, "Body is not valid JSON but content-type is set to 'application/json'")
				return
			}
		}
		if request.Body == nil || request.Body == http.NoBody {
			next.ServeHTTP(w, request)
			return
		}
		request = request.WithContext(request.Context())
		request.Body = http.NoBody
		request.ContentLength = int64(len(body))
		if len(body) != 0 {
			request.Body = io.NopCloser(bytes.NewReader(body))
		}
		next.ServeHTTP(w, request)
	})
}

// writeBodyFailure sends a safe input error without including the rejected bytes.
func writeBodyFailure(w http.ResponseWriter, request *http.Request, status int, message string) {
	// Release HTTP/1 without waiting for the rest of a rejected upload.
	if request.ProtoMajor == 1 {
		w.Header().Set("Connection", "close")
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	body := map[string]string{"message": message}
	if request.Context().Value(httpErrorBoundaryKey{}) == true {
		body["error"] = "bad_request"
		if status == http.StatusRequestEntityTooLarge {
			body["error"] = "request_failed"
		}
	} else if status == http.StatusRequestEntityTooLarge {
		body["message"] = "Payload too large."
	} else {
		body["message"] = "Invalid request."
	}
	_ = WriteJSON(w, status, body)
}
