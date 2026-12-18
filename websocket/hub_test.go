package websocket_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	transport "github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/db3ai/framework-go/websocket"
)

// TestEndpointModes checks private capacity, explicit service credentials and current authorization.
func TestEndpointModes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const origin = "https://notes.example.test"
	hub, err := websocket.New(websocket.Options{
		Origins: []string{origin}, MaxConnections: 3, MaxPublicConnections: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	var serviceEnabled atomic.Bool
	serviceEnabled.Store(true)
	actions := make(chan websocket.Closed, 1)
	mux := http.NewServeMux()
	for path, endpoint := range map[string]websocket.Endpoint{
		"/public": {Mode: websocket.Public},
		"/worker": {
			Mode: websocket.Token,
			Verify: func(_ context.Context, credential string) (string, error) {
				if serviceEnabled.Load() && credential == "synthetic-worker" {
					return "worker-1", nil
				}
				return "", nil
			},
			ResolveToken: func(*http.Request) string { return "ignored-browser-session" },
			Open: func(ctx context.Context, socket websocket.Socket) error {
				if socket.Access.UserID != "" || socket.Access.PrincipalID != "worker-1" || !socket.Send(ctx, nil) {
					return errors.New("worker received the wrong context or did not send its greeting")
				}
				return nil
			},
			Closed: func(context websocket.Closed) { actions <- context },
		},
	} {
		handler, err := hub.Handler(path, endpoint)
		if err != nil {
			t.Fatal(err)
		}
		mux.Handle(path, handler)
	}
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	t.Cleanup(func() {
		drain, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		if err := hub.Close(drain); err != nil {
			t.Error(err)
		}
	})

	base := "ws" + strings.TrimPrefix(server.URL, "http")
	public := dial(t, ctx, base+"/public", origin)
	write(t, ctx, public, map[string]string{"type": "connect"})
	if actual := read(t, ctx, public); actual.Type != "ready" {
		t.Fatalf("public ready: %v", actual)
	}
	refused, reply, err := transport.Dial(ctx, base+"/public", &transport.DialOptions{
		HTTPHeader: http.Header{"Origin": {origin}},
	})
	if refused != nil {
		_ = refused.CloseNow()
	}
	if err == nil || reply == nil || reply.StatusCode != http.StatusForbidden {
		t.Fatal("a public socket exceeded its reserved capacity")
	}
	defer reply.Body.Close()

	service := dial(t, ctx, base+"/worker", "")
	write(t, ctx, service, map[string]string{"type": "authenticate", "token": "synthetic-worker"})
	if actual := read(t, ctx, service); actual.Type != "ready" {
		t.Fatalf("service ready: %v", actual)
	}
	if actual := read(t, ctx, service); actual.Type != "message" || string(actual.Data) != "null" {
		t.Fatalf("expected a direct null JSON message: %v", actual)
	}
	serviceEnabled.Store(false)
	write(t, ctx, service, map[string]any{"type": "message", "data": map[string]int{"job": 1}})
	if _, _, err := service.Read(ctx); transport.CloseStatus(err) != 4401 {
		t.Fatalf("revoked service principal remained connected: %v", err)
	}
	select {
	case closed := <-actions:
		if closed.PrincipalID != "worker-1" || closed.UserID != "" || closed.Code != 4401 {
			t.Fatalf("wrong service close context: %+v", closed)
		}
	case <-ctx.Done():
		t.Fatal("service cleanup did not run")
	}
	_ = public.CloseNow()
}

// TestWorkerPublisher relays committed invalidations and reapplies the recipient's access policy.
func TestWorkerPublisher(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const origin = "https://notes.example.test"
	const secret = "synthetic-worker-publish-credential"
	const path = "/_internal/realtime/publish"
	hub, err := websocket.New(websocket.Options{Origins: []string{origin}})
	if err != nil {
		t.Fatal(err)
	}
	var allowed atomic.Bool
	allowed.Store(true)
	channel, err := websocket.DefineChannel("note:{id}", func(_ context.Context, access websocket.ChannelAccess) bool {
		return access.UserID == "owner" && access.Params["id"] == "draft" && allowed.Load()
	})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := hub.Handler("/ws", websocket.Endpoint{
		Verify: func(_ context.Context, credential string) (string, error) {
			if credential == "synthetic-browser" {
				return "owner", nil
			}
			return "", nil
		},
		Channels: []websocket.Channel{channel},
	})
	if err != nil {
		t.Fatal(err)
	}
	receiver, err := hub.PublishReceiver(path, secret)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/ws", handler)
	mux.Handle(path, receiver)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	t.Cleanup(func() {
		drain, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		if err := hub.Close(drain); err != nil {
			t.Error(err)
		}
	})
	browser := dial(t, ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/ws", origin)
	write(t, ctx, browser, map[string]string{"type": "authenticate", "token": "synthetic-browser"})
	if ready := read(t, ctx, browser); ready.Type != "ready" {
		t.Fatalf("subscription was never ready: %+v", ready)
	}
	const name = "note:draft"
	write(t, ctx, browser, map[string]any{"type": "message", "data": map[string]string{"type": "channel.subscribe", "channel": name}})
	assertChannel(t, read(t, ctx, browser), "channel.subscribed", name)

	for _, credentials := range []http.Header{
		{"Cookie": {"db3_session=synthetic-browser"}},
		{"Origin": {origin}, "Authorization": {"Bearer " + secret}},
	} {
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+path, strings.NewReader("invalid JSON"))
		if err != nil {
			t.Fatal(err)
		}
		request.Header = credentials
		reply, err := server.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_ = reply.Body.Close()
		if reply.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected authorization to reject before decoding: %d", reply.StatusCode)
		}
	}
	worker, err := websocket.NewPublisher(server.URL+path, secret)
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.Publish(ctx, name, "changed", map[string]bool{"saved": true}); err != nil {
		t.Fatal(err)
	}
	assertChannel(t, read(t, ctx, browser), "channel.event", name)
	allowed.Store(false)
	if err := worker.Publish(ctx, name, "changed", nil); err != nil {
		t.Fatal(err)
	}
	assertChannel(t, read(t, ctx, browser), "channel.denied", name)
}

// TestLegacyWorkerAcknowledgement keeps workers compatible with older successful receiver responses.
func TestLegacyWorkerAcknowledgement(t *testing.T) {
	const path = "/_internal/realtime/publish"
	const token = "synthetic-legacy-worker-credential"
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"accepted":1}`))
	}))
	t.Cleanup(host.Close)
	publisher, err := websocket.NewPublisher(host.URL+path, token)
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.Publish(t.Context(), "note:draft", "changed", nil); err != nil {
		t.Fatalf("legacy acknowledgement: %v", err)
	}
	if _, err := websocket.NewPublisher(host.URL+path+"?custom=1", token); err == nil {
		t.Fatal("expected to reject a publisher URL with a query")
	}
}

// assertChannel checks the message envelope and its private subscription operation.
func assertChannel(t *testing.T, wire wireFrame, kind, name string) {
	t.Helper()
	var payload struct {
		Type    string `json:"type"`
		Channel string `json:"channel"`
	}
	if err := json.Unmarshal(wire.Data, &payload); err != nil {
		t.Fatal(err)
	}
	if wire.Type != "message" || payload.Type != kind || payload.Channel != name {
		t.Fatalf("unexpected channel message: %s %s", wire.Type, wire.Data)
	}
}

// dial opens a real local connection and schedules cleanup even on a fatal assertion.
func dial(t *testing.T, ctx context.Context, url, origin string) *transport.Conn {
	t.Helper()
	headers := make(http.Header)
	if origin != "" {
		headers.Set("Origin", origin)
	}
	socket, _, err := transport.Dial(ctx, url, &transport.DialOptions{HTTPHeader: headers})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = socket.CloseNow() })
	return socket
}

// write sends a complete JSON action as one WebSocket message.
func write(t *testing.T, ctx context.Context, socket *transport.Conn, action any) {
	t.Helper()
	if err := wsjson.Write(ctx, socket, action); err != nil {
		t.Fatal(err)
	}
}

type wireFrame struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

// read decodes frame metadata while preserving a possible explicit null payload.
func read(t *testing.T, ctx context.Context, socket *transport.Conn) wireFrame {
	t.Helper()
	var wire wireFrame
	if err := wsjson.Read(ctx, socket, &wire); err != nil {
		t.Fatal(err)
	}
	return wire
}
