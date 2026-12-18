// Package requestcontext stores values for one explicitly scoped request.
package requestcontext

import (
	"context"
	"errors"
	"sync"
)

// ErrInactive means a write was attempted outside a request scope.
var ErrInactive = errors.New("no active request context")

// ErrValueType identifies a lookup whose requested type differs from the stored type.
var ErrValueType = errors.New("request context value has a different type")

// ErrInterrupted means the caller executing a shared factory left without a result.
var ErrInterrupted = errors.New("request context lookup was interrupted")

type scopeKey struct{}

// Scope owns one request's values and in-progress lookups.
type Scope struct {
	mu     sync.Mutex
	values map[string]*entry
}

// entry retains the result for existing waiters even after its key is replaced.
type entry struct {
	done  chan struct{}
	value any
	err   error
}

// New copies initial values into a fresh scope.
func New(initial map[string]any) *Scope {
	scope := &Scope{}
	if len(initial) != 0 {
		scope.values = make(map[string]*entry, len(initial))
		for key, value := range initial {
			scope.values[key] = &entry{value: value}
		}
	}
	return scope
}

// Bind associates an existing scope with the context's cancellation and deadlines.
func Bind(ctx context.Context, scope *Scope) context.Context {
	return context.WithValue(ctx, scopeKey{}, scope)
}

// WithScope starts a fresh scope and leaves the parent's values intact.
func WithScope(ctx context.Context, initial map[string]any) context.Context {
	return Bind(ctx, New(initial))
}

// Current returns the request scope, or nil outside a scoped operation.
func Current(ctx context.Context) *Scope {
	scope, _ := ctx.Value(scopeKey{}).(*Scope)
	return scope
}

// Get reads a ready value, including a stored nil. Use Remember to await a pending value.
func (scope *Scope) Get(key string) (any, bool) {
	if scope == nil {
		return nil, false
	}
	scope.mu.Lock()
	defer scope.mu.Unlock()
	item := scope.values[key]
	if item == nil || item.done != nil {
		return nil, false
	}
	return item.value, true
}

// Has reports a present key, including a lookup still in progress.
func (scope *Scope) Has(key string) bool {
	if scope == nil {
		return false
	}
	scope.mu.Lock()
	defer scope.mu.Unlock()
	return scope.values[key] != nil
}

// Set replaces the value for future lookups without retargeting existing waiters.
func (scope *Scope) Set(key string, value any) error {
	if scope == nil {
		return ErrInactive
	}
	scope.mu.Lock()
	defer scope.mu.Unlock()
	scope.insert(key, &entry{value: value})
	return nil
}

// Delete retires one key without disturbing other values or existing waiters.
func (scope *Scope) Delete(key string) bool {
	if scope == nil {
		return false
	}
	scope.mu.Lock()
	defer scope.mu.Unlock()
	_, found := scope.values[key]
	delete(scope.values, key)
	return found
}

// Clear retires all values owned by this scope.
func (scope *Scope) Clear() {
	if scope != nil {
		scope.mu.Lock()
		defer scope.mu.Unlock()
		scope.values = nil
	}
}

// Remember shares a successful value or an in-progress lookup within the request.
// A failed factory leaves its key available for retry. Outside a scope, the call
// executes the factory directly. Factories must not recursively await their own key.
func Remember[T any](ctx context.Context, key string, load func(context.Context) (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	scope := Current(ctx)
	if scope == nil {
		return load(ctx)
	}
	scope.mu.Lock()
	if previous := scope.values[key]; previous != nil {
		done := previous.done
		scope.mu.Unlock()
		if done != nil {
			select {
			case <-done:
			case <-ctx.Done():
				return zero, ctx.Err()
			}
		}
		if previous.err != nil {
			return zero, previous.err
		}
		if previous.value == nil {
			return zero, nil
		}
		value, ok := previous.value.(T)
		if !ok {
			return zero, ErrValueType
		}
		return value, nil
	}
	item := &entry{done: make(chan struct{})}
	scope.insert(key, item)
	scope.mu.Unlock()

	completed := false
	defer func() {
		if !completed {
			scope.complete(key, item, nil, ErrInterrupted)
		}
	}()
	value, err := load(ctx)
	scope.complete(key, item, value, err)
	completed = true
	return value, err
}

// insert assigns a key while the caller holds the scope lock.
func (scope *Scope) insert(key string, item *entry) {
	if scope.values == nil {
		scope.values = make(map[string]*entry)
	}
	scope.values[key] = item
}

// complete publishes the result to waiters and evicts only its own failed entry.
func (scope *Scope) complete(key string, item *entry, value any, err error) {
	scope.mu.Lock()
	defer scope.mu.Unlock()
	item.value, item.err = value, err
	if err != nil && scope.values[key] == item {
		delete(scope.values, key)
	}
	close(item.done)
	item.done = nil
}
