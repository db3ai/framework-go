package network

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestGuardedDestinationChecks validates literal, resolved and explicitly scoped destinations.
func TestGuardedDestinationChecks(t *testing.T) {
	var visits atomic.Int32
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		visits.Add(1)
		_, _ = io.WriteString(w, "allowed")
	}))
	defer source.Close()
	port := source.Listener.Addr().(*net.TCPAddr).Port
	public := testClient(t, Options{Resolver: testResolver{[]netip.Addr{netip.MustParseAddr("127.0.0.1")}}})
	for _, target := range []string{source.URL, fmt.Sprintf("http://source.test:%d/text", port)} {
		response, err := public.Open(t.Context(), Request{URL: target})
		if response != nil {
			_ = response.Body.Close()
		}
		if !errors.Is(err, ErrDestinationDenied) {
			t.Fatalf("public destination returned %v", err)
		}
	}
	if visits.Load() != 0 {
		t.Fatal("a disallowed resolution reached the test source")
	}
	allowed := testClient(t, Options{AllowPrivate: true, AllowedOrigin: source.URL})
	if response, err := allowed.Open(t.Context(), Request{URL: source.URL + "/text"}); err != nil {
		t.Fatal(err)
	} else {
		defer response.Body.Close()
		bytes, err := io.ReadAll(response.Body)
		if err != nil || string(bytes) != "allowed" {
			t.Fatalf("scoped response = %q, %v", bytes, err)
		}
	}
}

// TestRedirectMethodsAndCredentialScope checks rewrites, body replay, manual redirects and origin boundaries.
func TestRedirectMethodsAndCredentialScope(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "" || request.Header.Get("Cookie") != "" {
			t.Error("an external redirect received the previous origin's credentials")
		}
		body, _ := io.ReadAll(request.Body)
		_, _ = io.WriteString(w, request.Method+" "+string(body)+" "+request.Header.Get("Content-Type"))
	}))
	defer target.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/loop":
			w.Header().Set("Location", "/loop")
			w.WriteHeader(http.StatusFound)
		case "/rewrite":
			w.Header().Set("Location", target.URL+"/body")
			w.WriteHeader(http.StatusSeeOther)
		default:
			w.Header().Set("Location", target.URL+"/body")
			w.WriteHeader(http.StatusTemporaryRedirect)
		}
	}))
	defer origin.Close()

	client := testClient(t, Options{AllowPrivate: true})
	for _, example := range []struct{ path, expected string }{{"/rewrite", "GET  "}, {"/keep", "POST payload text/plain"}} {
		request := Request{URL: origin.URL + example.path, Method: http.MethodPost, Body: []byte("payload"),
			Header: http.Header{"authorization": {"Bearer fixture"}, "cookie": {"session=fixture"}, "content-type": {"text/plain"}}}
		reply, err := client.Open(t.Context(), request)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(reply.Body)
		_ = reply.Body.Close()
		if err != nil || string(data) != example.expected || reply.FinalURL != target.URL+"/body" {
			t.Fatalf("redirect %s returned %q for %s: %v", example.path, data, reply.FinalURL, err)
		}
	}
	if _, err := client.Open(t.Context(), Request{URL: origin.URL + "/loop"}); !errors.Is(err, ErrRedirectLimit) {
		t.Fatalf("redirect loop error = %v", err)
	}
	scoped := testClient(t, Options{AllowPrivate: true, AllowedOrigin: origin.URL})
	if _, err := scoped.Open(t.Context(), Request{URL: origin.URL + "/rewrite"}); !errors.Is(err, ErrDestinationDenied) {
		t.Fatalf("origin-bound redirect error = %v", err)
	}
	manual := testClient(t, Options{AllowPrivate: true, ManualRedirects: true})
	response, err := manual.Open(t.Context(), Request{URL: origin.URL + "/rewrite"})
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusSeeOther || response.FinalURL != origin.URL+"/rewrite" {
		t.Fatalf("manual redirect = %#v", response)
	}
}

// TestDecodedBodyBudgetAndDeadline uses an actual compressed and a stalled HTTP body.
func TestDecodedBodyBudgetAndDeadline(t *testing.T) {
	closed := make(chan struct{})
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/slow" {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-request.Context().Done()
			close(closed)
			return
		}
		w.Header().Set("Content-Encoding", "gzip")
		compressed := gzip.NewWriter(w)
		_, _ = io.WriteString(compressed, strings.Repeat("bounded bytes ", 256))
		_ = compressed.Close()
	}))
	defer source.Close()

	client := testClient(t, Options{AllowPrivate: true, MaxResponseBytes: 512, Timeout: 250 * time.Millisecond})
	document, err := client.Open(t.Context(), Request{URL: source.URL})
	if err != nil {
		t.Fatal(err)
	}
	bytes, err := io.ReadAll(document.Body)
	_ = document.Body.Close()
	if len(bytes) != 512 || !errors.Is(err, ErrBodyLimit) {
		t.Fatalf("bounded gzip returned %d bytes, %v", len(bytes), err)
	}
	delayed, err := client.Open(t.Context(), Request{URL: source.URL + "/slow"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(delayed.Body); !errors.Is(err, ErrTimeout) {
		t.Fatalf("delayed body error = %v", err)
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("deadline left the source connection open")
	}
}

type testResolver struct{ answers []netip.Addr }

// LookupNetIP supplies only owned loopback answers to the normal checked connector.
func (resolver testResolver) LookupNetIP(context.Context, string, string) ([]netip.Addr, error) {
	return resolver.answers, nil
}

// testClient owns the real transport and closes its unused connections at test cleanup.
func testClient(t *testing.T, options Options) *Client {
	t.Helper()
	client, err := NewClient(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.CloseIdleConnections)
	return client
}
