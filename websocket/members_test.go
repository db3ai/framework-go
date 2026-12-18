package websocket_test

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/websocket"
)

// TestTrustedMembershipIsIndependent proves a shared name does not share ownership or cleanup.
func TestTrustedMembershipIsIndependent(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const origin, path, group = "https://notes.example.test", "/ws", "note:draft"
	hub, err := websocket.New(websocket.Options{Origins: []string{origin}})
	if err != nil {
		t.Fatal(err)
	}
	channel, err := websocket.DefineChannel(group, func(_ context.Context, access websocket.ChannelAccess) bool {
		return access.UserID == "owner"
	})
	if err != nil {
		t.Fatal(err)
	}
	opened := make(chan websocket.Socket, 1)
	handler, err := hub.Handler(path, websocket.Endpoint{
		Channels: []websocket.Channel{channel},
		Verify: func(_ context.Context, token string) (string, error) {
			if token == "synthetic-session" {
				return "owner", nil
			}
			return "", nil
		},
		Open: func(_ context.Context, socket websocket.Socket) error {
			opened <- socket
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	t.Cleanup(func() {
		drain, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		if err := hub.Close(drain); err != nil {
			t.Error(err)
		}
	})
	browser := dial(t, ctx, "ws"+strings.TrimPrefix(server.URL, "http")+path, origin)
	write(t, ctx, browser, map[string]string{"type": "authenticate", "token": "synthetic-session"})
	if frame := read(t, ctx, browser); frame.Type != "ready" {
		t.Fatalf("expected ready, got %+v", frame)
	}
	var socket websocket.Socket
	select {
	case socket = <-opened:
	case <-ctx.Done():
		t.Fatal("open action did not run")
	}
	leave, err := socket.Join(group)
	if err != nil {
		t.Fatal(err)
	}
	// Run client subscription commands through the ordinary message protocol.
	subscription := func(kind, name string) {
		t.Helper()
		write(t, ctx, browser, map[string]any{"type": "message", "data": map[string]string{"type": kind, "channel": name}})
	}
	subscription("channel.subscribe", group)
	assertChannel(t, read(t, ctx, browser), "channel.subscribed", group)

	leave()
	if count, err := hub.Publish(ctx, group, "changed", nil); err != nil || count != 1 {
		t.Fatalf("trusted leave removed the browser subscription: count %d, error %v", count, err)
	}
	assertChannel(t, read(t, ctx, browser), "channel.event", group)
	if count, err := hub.PublishMembers(ctx, group, "old"); err != nil || count != 0 {
		t.Fatalf("trusted leave did not remove membership: count %d, error %v", count, err)
	}

	if _, err := socket.Join(group); err != nil {
		t.Fatal(err)
	}
	leave()
	subscription("channel.unsubscribe", group)
	subscription("channel.subscribe", "barrier")
	assertChannel(t, read(t, ctx, browser), "channel.denied", "barrier")
	if count, err := hub.PublishMembers(ctx, group, "current"); err != nil || count != 1 {
		t.Fatalf("trusted rejoin was removed: count %d, error %v", count, err)
	}
	if frame := read(t, ctx, browser); frame.Type != "message" || string(frame.Data) != `"current"` {
		t.Fatalf("expected one trusted JSON payload, got %+v", frame)
	}
	if count, err := hub.Publish(ctx, group, "changed", nil); err != nil || count != 0 {
		t.Fatalf("browser unsubscribe left a named subscription: count %d, error %v", count, err)
	}
}

// TestPresenceWatchersClose checks explicit cancellation and host shutdown without transport traffic.
func TestPresenceWatchersClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	hub, err := websocket.New(websocket.Options{Origins: []string{"https://notes.example.test"}})
	if err != nil {
		t.Fatal(err)
	}
	// Wait for watcher ownership to end without requiring a later presence event.
	checkClosed := func(updates <-chan struct{}) {
		t.Helper()
		select {
		case _, open := <-updates:
			if open {
				t.Fatal("expected a closed watcher")
			}
		case <-ctx.Done():
			t.Fatal("watcher did not close")
		}
	}
	watcher, stop := context.WithCancel(ctx)
	updates := hub.OnPresence(watcher, "/ws")
	stop()
	checkClosed(updates)
	updates = hub.OnPresence(ctx, "/ws")
	if err := hub.Close(ctx); err != nil {
		t.Fatal(err)
	}
	checkClosed(updates)
	checkClosed(hub.OnPresence(ctx, "/ws"))
}
