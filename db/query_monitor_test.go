package db

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestQueryMonitorRetention exercises the timing and ownership contract independent of driver timing.
func TestQueryMonitorRetention(t *testing.T) {
	ctx := WithQueryMonitorCategory(context.Background(), "notes")
	values := []any{"fixture value"}
	monitor := NewQueryMonitor(QueryMonitorOptions{Source: "notes-test", MaxEntries: 2, SlowMS: 100, IncludeBindings: true})
	notified := 0
	remove := monitor.Subscribe(func(event QueryEvent) {
		notified++
		event.Bindings[0] = "listener edit"
	})
	monitor.complete(ctx, time.Now(), "SELECT 0", "connection", "", values, nil)
	monitor.complete(ctx, time.Now().Add(-time.Second), "SELECT 1", "connection", "", values, nil)
	monitor.complete(ctx, time.Now().Add(-time.Second), "SELECT 2", "connection", "", values, nil)
	remove()
	monitor.complete(ctx, time.Now().Add(-time.Second), "SELECT 3", "connection", "transaction", values, errors.New("driver secret"))

	events := monitor.Recent()
	if notified != 2 || len(events) != 2 || events[0].SQL != "SELECT 2" ||
		events[1].SQL != "SELECT 3" || events[1].Category != "notes" || events[1].Status != "error" ||
		events[1].TransactionID != "transaction" || events[1].ErrorMessage == "driver secret" ||
		events[0].Bindings[0] != "fixture value" {
		t.Fatalf("unexpected monitor observations or callbacks: %+v, %d", events, notified)
	}
	events[0].Bindings[0] = "caller edit"
	if monitor.Recent()[0].Bindings[0] != "fixture value" {
		t.Fatal("recent observations must be independent")
	}
	monitor.Clear()
	if len(monitor.Recent()) != 0 {
		t.Fatal("clear retained observations")
	}
}
