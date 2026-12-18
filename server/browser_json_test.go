package server

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

// TestBrowserJSONNegotiatesBufferedReplies covers navigation, explicit non-navigation and method selection.
func TestBrowserJSONNegotiatesBufferedReplies(t *testing.T) {
	const raw = `{"id":9007199254740993,"huge":1e309,"zero":-0,"text":"{, \"escaped\" : [ ]}","empty":[{},[]],"nonAscii":"🤝"}`
	const pretty = "{\n  \"id\": 9007199254740993,\n  \"huge\": 1e309,\n  \"zero\": -0,\n  \"text\": \"{, \\\"escaped\\\" : [ ]}\",\n  \"empty\": [\n    {},\n    []\n  ],\n  \"nonAscii\": \"🤝\"\n}"
	handler := WithBrowserJSONFormatting(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
		w.Header().Set("Vary", "Origin")
		if err := WriteJSONBytes(w, 201, []byte(raw)); err != nil {
			t.Fatal(err)
		}
	}))
	for _, test := range []struct{ method, mode, body, vary string }{
		{"GET", "navigate", pretty, "Origin, Sec-Fetch-Mode"},
		{"GET", "same-origin", raw, "Origin, Sec-Fetch-Mode"},
		{"GET", "", raw, "Origin, Sec-Fetch-Mode"},
		{"POST", "navigate", raw, "Origin"},
	} {
		request := httptest.NewRequest(test.method, "/", nil)
		request.Header.Set("Accept", "text/html")
		if test.mode != "" {
			request.Header.Set("Sec-Fetch-Mode", test.mode)
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != 201 || response.Body.String() != test.body ||
			response.Header().Get("Vary") != test.vary || response.Header().Get("Content-Length") != strconv.Itoa(len(test.body)) {
			t.Fatalf("%s %q: %d %q %#v", test.method, test.mode, response.Code, response.Body.String(), response.Header())
		}
	}
}

// TestBrowserJSONSkipsProtectedRepresentations checks encoded, downloadable and hashed bytes.
func TestBrowserJSONSkipsProtectedRepresentations(t *testing.T) {
	for _, name := range jsonPreservingHeaders {
		handler := WithBrowserJSONFormatting(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set(name, "preserved")
			if err := WriteJSONBytes(w, 200, []byte(`{"value":1}`)); err != nil {
				t.Fatal(err)
			}
		}))
		request := httptest.NewRequest("GET", "/", nil)
		request.Header.Set("Sec-Fetch-Mode", "navigate")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Body.String() != `{"value":1}` || response.Header().Get("Vary") != "" {
			t.Fatalf("%s was reformatted", name)
		}
	}
}

// TestBrowserJSONLeavesStreamingWritesDirect verifies incremental output can flush as before.
func TestBrowserJSONLeavesStreamingWritesDirect(t *testing.T) {
	handler := WithBrowserJSONFormatting(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"value":`))
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Fatal(err)
		}
		_, _ = w.Write([]byte(`1}`))
	}))
	request := httptest.NewRequest("GET", "/", nil)
	request.Header.Set("Sec-Fetch-Mode", "navigate")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if !response.Flushed || response.Body.String() != `{"value":1}` || response.Header().Get("Vary") != "" {
		t.Fatalf("stream changed: %#v %s", response.Header(), response.Body)
	}
}

// TestBrowserJSONBoundsFormatting verifies input, expanded output and depth are bounded separately.
func TestBrowserJSONBoundsFormatting(t *testing.T) {
	deep := strings.Repeat("[", 65) + "0" + strings.Repeat("]", 65)
	expanded := strings.Repeat("[", 64) + strings.Repeat("0,", 32_000) + "0" + strings.Repeat("]", 64)
	for _, body := range []string{deep, expanded, `{"invalid":}`} {
		if result := formatBrowserJSON([]byte(body)); result != nil {
			t.Fatal("formatted a body outside the validation or output budget")
		}
	}
	headers := http.Header{"Content-Type": {"application/json"}}
	for _, body := range []string{strings.Repeat("z", 1_000_001), strings.Repeat("🤝", 500_001)} {
		if eligibleBrowserJSON(headers, []byte(body)) {
			t.Fatal("formatted a body outside the input budget")
		}
	}
	if !eligibleBrowserJSON(headers, []byte(strings.Repeat("界", 999_998))) {
		t.Fatal("UTF-8 byte size must not exclude a response within the UTF-16 budget")
	}
}
