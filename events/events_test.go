package events_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/db3ai/framework-go/events"
)

type noteCreated struct{ id string }
type noteEdited struct{ id string }

// TestOrderedDispatch verifies exact types, stable snapshots and failure ordering.
func TestOrderedDispatch(t *testing.T) {
	bus := new(events.Events)
	late := errors.New("listener failed")
	var order []string
	unsubscribe := func() {}
	events.Listen(bus, func(_ context.Context, event noteCreated) error {
		order = append(order, "first:"+event.id)
		unsubscribe()
		return nil
	})
	unsubscribe = events.Listen(bus, func(_ context.Context, event noteCreated) error {
		order = append(order, "second:"+event.id)
		return late
	})
	events.Listen(bus, func(_ context.Context, event noteCreated) error {
		order = append(order, "third:"+event.id)
		return nil
	})
	if err := bus.Dispatch(t.Context(), noteEdited{"ignored"}); err != nil {
		t.Fatal(err)
	}
	if err := bus.Dispatch(t.Context(), noteCreated{"one"}); !errors.Is(err, late) {
		t.Fatalf("dispatch error = %v, want %v", err, late)
	}
	if err := bus.Dispatch(t.Context(), noteCreated{"two"}); err != nil {
		t.Fatal(err)
	}
	want := []string{"first:one", "second:one", "first:two", "third:two"}
	if !slices.Equal(order, want) {
		t.Fatalf("trace = %v, want %v", order, want)
	}
	events.Forget[noteCreated](bus)
	events.Listen(bus, func(context.Context, noteCreated) error { return nil })
	unsubscribe()
	if !events.HasListeners[noteCreated](bus) {
		t.Fatal("the stale unsubscribe removed a replacement registration")
	}
	bus.Clear()
	if events.HasListeners[noteCreated](bus) {
		t.Fatal("clear left a listener behind")
	}
}

// TestOnceWithOverlappingDispatches makes both dispatches capture the same
// one-shot callback before either can reach it.
func TestOnceWithOverlappingDispatches(t *testing.T) {
	bus := new(events.Events)
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	removeGate := events.Listen(bus, func(context.Context, noteCreated) error {
		entered <- struct{}{}
		<-release
		return nil
	})
	var calls atomic.Int32
	events.Once(bus, func(context.Context, noteCreated) error {
		calls.Add(1)
		return nil
	})
	var dispatches sync.WaitGroup
	for range 2 {
		dispatches.Go(func() {
			if err := bus.Dispatch(t.Context(), noteCreated{"overlap"}); err != nil {
				t.Error(err)
			}
		})
	}
	<-entered
	<-entered
	close(release)
	dispatches.Wait()
	removeGate()
	if calls.Load() != 1 || events.HasListeners[noteCreated](bus) {
		t.Fatalf("once calls = %d, still registered = %v", calls.Load(), events.HasListeners[noteCreated](bus))
	}
}
