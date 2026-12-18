// Package events dispatches typed, process-local application events.
package events

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
)

// Events owns an application's listener registrations. Its zero value is ready to use.
type Events struct {
	mu        sync.RWMutex
	listeners map[reflect.Type][]*subscription
}

// subscription keeps a stable listener identity across overlapping dispatches.
type subscription struct {
	call func(context.Context, any) error
}

// Listen registers a listener for the exact concrete event type E and returns an
// idempotent unsubscribe function. Pointer and value event types are distinct.
func Listen[E any](bus *Events, listener func(context.Context, E) error) func() {
	return register(bus, listener, false)
}

// Once registers a listener that is removed before its first invocation, even
// when concurrent or nested dispatches have already captured the registration.
func Once[E any](bus *Events, listener func(context.Context, E) error) func() {
	return register(bus, listener, true)
}

// register stores a typed adapter and returns a function that removes precisely
// this registration, including when other listeners share the same event type.
func register[E any](bus *Events, listener func(context.Context, E) error, once bool) func() {
	key := reflect.TypeFor[E]()
	var claimed atomic.Bool
	entry := new(subscription)
	unsubscribe := func() {
		bus.mu.Lock()
		defer bus.mu.Unlock()
		current := bus.listeners[key]
		index := slices.Index(current, entry)
		if index < 0 {
			return
		}
		if len(current) == 1 {
			delete(bus.listeners, key)
			return
		}
		bus.listeners[key] = slices.Delete(current, index, index+1)
	}
	entry.call = func(ctx context.Context, event any) error {
		if once {
			if !claimed.CompareAndSwap(false, true) {
				return nil
			}
			unsubscribe()
		}
		return listener(ctx, event.(E))
	}
	bus.mu.Lock()
	defer bus.mu.Unlock()
	if bus.listeners == nil {
		bus.listeners = make(map[reflect.Type][]*subscription)
	}
	bus.listeners[key] = append(bus.listeners[key], entry)
	return unsubscribe
}

// Dispatch awaits a snapshot of the event's current listeners in registration
// order and returns the first failure. Callers can reuse or wrap that error.
func (bus *Events) Dispatch(ctx context.Context, event any) error {
	key := reflect.TypeOf(event)
	if key == nil {
		return errors.New("event must have a concrete type")
	}
	for _, entry := range bus.snapshot(key) {
		if err := entry.call(ctx, event); err != nil {
			return err
		}
	}
	return nil
}

// snapshot copies the listener list before invoking application code, which may
// change registrations or dispatch another event.
func (bus *Events) snapshot(key reflect.Type) []*subscription {
	bus.mu.RLock()
	defer bus.mu.RUnlock()
	return slices.Clone(bus.listeners[key])
}

// HasListeners reports whether the exact event type has any current listeners.
func HasListeners[E any](bus *Events) bool {
	bus.mu.RLock()
	defer bus.mu.RUnlock()
	return len(bus.listeners[reflect.TypeFor[E]()]) > 0
}

// Forget removes registrations for one event type. In-flight dispatches retain
// their snapshots.
func Forget[E any](bus *Events) {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	delete(bus.listeners, reflect.TypeFor[E]())
}

// Clear removes every registration owned by the dispatcher.
func (bus *Events) Clear() {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	clear(bus.listeners)
}
