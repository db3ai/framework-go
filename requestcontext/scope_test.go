package requestcontext_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/db3ai/framework-go/requestcontext"
)

type contract struct {
	Key, Missing, Nullable, Seed, Nested, Loaded, Replacement, Failure string
}

// requestContract loads the edition-neutral values provided by the source or installed test runner.
func requestContract(t *testing.T) contract {
	t.Helper()
	dir := os.Getenv("DB3_CONTRACTS_DIR")
	if dir == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the request context contract")
	}
	data, err := os.ReadFile(filepath.Join(dir, "fixtures", "request-context-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var values contract
	if err := json.Unmarshal(data, &values); err != nil {
		t.Fatal(err)
	}
	return values
}

// TestSharedRequestValues keeps seed copies, nullable values and nested requests isolated.
func TestSharedRequestValues(t *testing.T) {
	values := requestContract(t)
	outside := t.Context()
	initial := map[string]any{values.Key: values.Seed, values.Nullable: nil}
	ctx := requestcontext.WithScope(outside, initial)
	scope := requestcontext.Current(ctx)
	if requestcontext.Current(outside) != nil || scope.Has(values.Missing) || scope.Delete(values.Missing) {
		t.Fatal("an absent value must not be visible in a request")
	}
	if err := requestcontext.Current(outside).Set(values.Key, values.Seed); !errors.Is(err, requestcontext.ErrInactive) {
		t.Fatalf("outside write returned %v", err)
	}
	for calls := 1; calls <= 2; calls++ {
		number, err := requestcontext.Remember(outside, values.Key, func(context.Context) (int, error) { return calls, nil })
		if err != nil || number != calls {
			t.Fatalf("unscoped factory returned %v, %v", number, err)
		}
	}
	if value, found := scope.Get(values.Nullable); !found || value != nil || !scope.Has(values.Nullable) {
		t.Fatalf("explicit nil was not retained: %v, %v", value, found)
	}
	if value, err := requestcontext.Remember(ctx, values.Nullable, func(context.Context) (any, error) {
		return "duplicate", nil
	}); err != nil || value != nil {
		t.Fatalf("explicit nil triggered a lookup: %v, %v", value, err)
	}
	checkValue(t, scope, values.Key, values.Seed)
	nested := requestcontext.Current(requestcontext.WithScope(ctx, nil))
	if nested.Has(values.Key) {
		t.Fatal("a nested request inherited its parent's memo")
	}
	if err := nested.Set(values.Key, values.Nested); err != nil {
		t.Fatal(err)
	}
	checkValue(t, nested, values.Key, values.Nested)
	checkValue(t, scope, values.Key, values.Seed)
	if !scope.Delete(values.Key) || initial[values.Key] != values.Seed {
		t.Fatal("scope mutation changed its initial values")
	}
}

type result struct {
	value string
	err   error
}

type waitingContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

// Done signals that the joining caller reached the wait on the existing factory.
func (ctx *waitingContext) Done() <-chan struct{} {
	ctx.once.Do(func() { close(ctx.waiting) })
	return ctx.Context.Done()
}

// TestSharedRequestLookup replays success, failed lookup retry and mid-flight invalidation.
func TestSharedRequestLookup(t *testing.T) {
	values := requestContract(t)
	failure := errors.New(values.Failure)
	for _, scenario := range []string{"success", "retry", "replace", "delete"} {
		t.Run(scenario, func(t *testing.T) {
			bounded, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ctx := requestcontext.WithScope(bounded, nil)
			scope := requestcontext.Current(ctx)
			first := make(chan result, 1)
			shared := make(chan result, 1)
			started := make(chan struct{})
			release := make(chan struct{})
			waiter := &waitingContext{Context: ctx, waiting: make(chan struct{})}
			go func() {
				value, err := requestcontext.Remember(ctx, values.Key, func(ctx context.Context) (string, error) {
					close(started)
					select {
					case <-release:
					case <-ctx.Done():
						return "", ctx.Err()
					}
					if scenario == "success" || scenario == "delete" {
						return values.Loaded, nil
					}
					return "", failure
				})
				first <- result{value, err}
			}()
			select {
			case <-started:
			case <-bounded.Done():
				t.Fatal("factory did not start")
			}
			if !scope.Has(values.Key) {
				t.Fatal("pending key must be present")
			}
			go func() {
				value, err := requestcontext.Remember(waiter, values.Key, func(context.Context) (string, error) {
					return "", errors.New("duplicate loader ran")
				})
				shared <- result{value, err}
			}()
			select {
			case <-waiter.waiting:
			case duplicate := <-shared:
				t.Fatalf("did not join the pending lookup: %+v", duplicate)
			case <-bounded.Done():
				t.Fatal("joiner did not wait")
			}
			switch scenario {
			case "replace":
				if err := scope.Set(values.Key, values.Replacement); err != nil {
					t.Fatal(err)
				}
			case "delete":
				if !scope.Delete(values.Key) || scope.Has(values.Key) {
					t.Fatal("pending value was not retired")
				}
			}
			close(release)
			for _, output := range []chan result{first, shared} {
				select {
				case got := <-output:
					succeeded := scenario == "success" || scenario == "delete"
					if succeeded && (got.err != nil || got.value != values.Loaded) || !succeeded && got.err != failure {
						t.Fatalf("lookup returned %+v", got)
					}
				case <-bounded.Done():
					t.Fatal("lookup did not complete")
				}
			}
			switch scenario {
			case "success":
				checkValue(t, scope, values.Key, values.Loaded)
			case "replace":
				checkValue(t, scope, values.Key, values.Replacement)
			case "retry", "delete":
				if scope.Has(values.Key) {
					t.Fatal("failed factory was cached")
				}
				got, err := requestcontext.Remember(ctx, values.Key, func(context.Context) (string, error) { return values.Loaded, nil })
				if got != values.Loaded || err != nil {
					t.Fatalf("retry returned %q, %v", got, err)
				}
			}
		})
	}
}

// checkValue verifies an already completed value without starting another lookup.
func checkValue(t *testing.T, scope *requestcontext.Scope, key, expected string) {
	t.Helper()
	if value, found := scope.Get(key); !found || value != expected {
		t.Fatalf("got %v, %v for %q, want %q", value, found, key, expected)
	}
}
