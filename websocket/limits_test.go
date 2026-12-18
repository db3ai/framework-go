package websocket_test

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	transport "github.com/coder/websocket"
	"github.com/db3ai/framework-go/websocket"
)

const limitsOrigin = "https://notes.example.test"

// serveSocket creates one disposable endpoint using the public hub and HTTP upgrade path.
func serveSocket(t *testing.T, options websocket.Options, endpoint websocket.Endpoint) (*websocket.Hub, string) {
	t.Helper()
	options.Origins = []string{limitsOrigin}
	hub, err := websocket.New(options)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := hub.Handler("/ws", endpoint)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := hub.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return hub, "ws" + strings.TrimPrefix(server.URL, "http") + "/ws"
}

// connectPublic opens one accepted socket and consumes its authentication response.
func connectPublic(t *testing.T, ctx context.Context, endpoint string) *transport.Conn {
	t.Helper()
	client := dial(t, ctx, endpoint, limitsOrigin)
	write(t, ctx, client, map[string]string{"type": "connect"})
	if ready := read(t, ctx, client); ready.Type != "ready" {
		t.Fatalf("expected ready, got %+v", ready)
	}
	return client
}

// TestPendingActions counts the executing handler and queued ordinary actions before closing.
func TestPendingActions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := make(chan string, 3)
	closed := make(chan websocket.Closed, 1)
	_, endpoint := serveSocket(t, websocket.Options{MaxPendingMessages: 2}, websocket.Endpoint{
		Mode: websocket.Public,
		Message: func(ctx context.Context, _ websocket.Socket, data json.RawMessage) error {
			started <- string(data)
			<-ctx.Done()
			return nil
		},
		Closed: func(state websocket.Closed) { closed <- state },
	})
	client := connectPublic(t, ctx, endpoint)
	write(t, ctx, client, map[string]string{"type": "message", "data": "first note"})
	select {
	case action := <-started:
		if action != "\"first note\"" {
			t.Fatalf("unexpected active action %s", action)
		}
	case <-ctx.Done():
		t.Fatal("controller did not start")
	}
	for _, note := range []string{"second note", "third note"} {
		write(t, ctx, client, map[string]string{"type": "message", "data": note})
	}
	if _, _, err := client.Read(ctx); transport.CloseStatus(err) != transport.StatusPolicyViolation {
		t.Fatalf("expected the pending action close code, got %v", err)
	}
	select {
	case state := <-closed:
		if state.Code != int(transport.StatusPolicyViolation) || len(started) != 0 {
			t.Fatalf("closing ran queued controller work or changed the status: %+v", state)
		}
	case <-ctx.Done():
		t.Fatal("controller did not observe cancellation")
	}
}

// TestBufferedBytes enforces an outbound budget independent of the inbound frame size.
func TestBufferedBytes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, endpoint := serveSocket(t, websocket.Options{MaxPayloadBytes: 512, MaxBufferedBytes: 96}, websocket.Endpoint{
		Mode: websocket.Public,
		Message: func(ctx context.Context, socket websocket.Socket, data json.RawMessage) error {
			socket.Send(ctx, data)
			return nil
		},
	})
	client := connectPublic(t, ctx, endpoint)
	write(t, ctx, client, map[string]string{"type": "message", "data": "note saved"})
	if frame := read(t, ctx, client); frame.Type != "message" || string(frame.Data) != "\"note saved\"" {
		t.Fatalf("small frame was not delivered: %+v", frame)
	}
	write(t, ctx, client, map[string]string{"type": "message", "data": strings.Repeat("é", 40)})
	if _, _, err := client.Read(ctx); transport.CloseStatus(err) != transport.StatusMessageTooBig {
		t.Fatalf("expected the outbound byte limit close code, got %v", err)
	}
}

// TestShutdownTimeout releases an upgraded transport when the client leaves its close unread.
func TestShutdownTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	closed := make(chan websocket.Closed, 1)
	hub, endpoint := serveSocket(t, websocket.Options{ShutdownTimeout: 100 * time.Millisecond}, websocket.Endpoint{
		Mode: websocket.Public, Closed: func(state websocket.Closed) { closed <- state },
	})
	connectPublic(t, ctx, endpoint)
	if err := hub.Close(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case state := <-closed:
		if state.Code != int(transport.StatusGoingAway) {
			t.Fatalf("expected shutdown close code, got %+v", state)
		}
	case <-ctx.Done():
		t.Fatal("transport did not finish within the configured close budget")
	}
}
