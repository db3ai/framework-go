package server_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/db3ai/framework-go/server"
)

// observedListener signals when admission closes, without polling for port state.
type observedListener struct {
	net.Listener
	closed chan struct{}
	once   sync.Once
}

// Close shuts down the owned test listener before publishing its closed signal.
func (listener *observedListener) Close() error {
	err := listener.Listener.Close()
	listener.once.Do(func() { close(listener.closed) })
	return err
}

// TestGracefulShutdown checks that an admitted stream can finish after admission closes.
func TestGracefulShutdown(t *testing.T) {
	socket, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := &observedListener{Listener: socket, closed: make(chan struct{})}
	t.Cleanup(func() { _ = listener.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{}, 1)
	drained := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(drained) }) }
	t.Cleanup(release)
	finished := make(chan error, 1)
	go func() {
		finished <- server.Serve(ctx, listener, http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
			if _, err := io.WriteString(w, "first "); err != nil {
				return
			}
			if err := http.NewResponseController(w).Flush(); err != nil {
				return
			}
			entered <- struct{}{}
			<-drained
			if request.Context().Err() == nil {
				_, _ = io.WriteString(w, "last")
			}
		}), server.Options{DrainTimeout: 2 * time.Second})
	}()
	type result struct {
		status int
		body   string
		err    error
	}
	responded := make(chan result, 1)
	go func() {
		client := &http.Client{Timeout: 3 * time.Second}
		response, err := client.Get("http://" + listener.Addr().String())
		if err != nil {
			responded <- result{err: err}
			return
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		responded <- result{status: response.StatusCode, body: string(body), err: err}
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("web role did not start")
	}
	cancel()
	select {
	case <-listener.closed:
	case <-time.After(time.Second):
		t.Fatal("listener remained open after cancellation")
	}
	release()
	select {
	case reply := <-responded:
		if reply.err != nil || reply.status != http.StatusOK || reply.body != "first last" {
			t.Fatalf("in-flight stream ended with %+v", reply)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight request did not complete")
	}
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("web role did not drain")
	}
}
