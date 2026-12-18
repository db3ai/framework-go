package cache_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/db3ai/framework-go/cache"
)

type projection struct {
	Statistics struct {
		Count int `json:"count"`
	} `json:"statistics"`
}

type ownershipFixture struct {
	MaxEntries                          int
	Key, FactoryKey, ThirdKey           string
	Initial, Loaded, Replacement, Third projection
	WriterEdit, ReaderEdit, LoaderEdit  int
	Modes                               []struct {
		Shared                           bool
		AfterWrite, AfterRead, AfterLoad int
	}
}

type cachedProjection struct {
	data   json.RawMessage
	shared *cache.SharedValue
}

// count checks the current projection from either a detached read or a retained handle.
func (value cachedProjection) count(t *testing.T) int {
	t.Helper()
	data := value.data
	if value.shared != nil {
		data = value.shared.Snapshot()
	}
	var count projection
	if err := json.Unmarshal(data, &count); err != nil {
		t.Fatal(err)
	}
	return count.Statistics.Count
}

// edit updates a retained handle or changes only the caller's bytes in snapshot mode.
func (value cachedProjection) edit(t *testing.T, count int) {
	t.Helper()
	edit := func(data json.RawMessage) (json.RawMessage, error) {
		var current projection
		if err := json.Unmarshal(data, &current); err != nil {
			return nil, err
		}
		current.Statistics.Count = count
		return json.Marshal(current)
	}
	if value.shared != nil {
		if err := value.shared.Update(edit); err != nil {
			t.Fatal(err)
		}
		return
	}
	edited, err := edit(value.data)
	if err != nil || len(edited) != len(value.data) {
		t.Fatalf("fixture must allow an in-place edit: %s, %v", edited, err)
	}
	copy(value.data, edited)
}

// TestSharedMemoryValueOwnership checks the same copy and lifetime cases as the other editions.
func TestSharedMemoryValueOwnership(t *testing.T) {
	directory := os.Getenv("DB3_CONTRACTS_DIR")
	if directory == "" {
		t.Skip("Run the shared edition checker to supply DB3_CONTRACTS_DIR.")
	}
	source, err := os.ReadFile(filepath.Join(directory, "fixtures", "cache-value-ownership-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture ownershipFixture
	if err := json.Unmarshal(source, &fixture); err != nil {
		t.Fatal(err)
	}
	for _, mode := range fixture.Modes {
		name := "snapshots"
		if mode.Shared {
			name = "shared handles"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			store, err := cache.Open(ctx, cache.Config{Default: "notes", Stores: map[string]cache.StoreConfig{
				"notes":  {Memory: &cache.MemoryOptions{MaxEntries: fixture.MaxEntries, ShareValues: mode.Shared}},
				"unused": {Redis: &cache.RedisOptions{}},
			}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			memory := store.(*cache.Memory)
			defer closeStore(t, store)
			input := writeProjection(t, memory, fixture.Key, fixture.Initial, mode.Shared)
			input.edit(t, fixture.WriterEdit)
			read := readProjection(t, memory, fixture.Key, mode.Shared)
			if got := read.count(t); got != mode.AfterWrite {
				t.Fatalf("after writing: got %d, want %d", got, mode.AfterWrite)
			}
			read.edit(t, fixture.ReaderEdit)
			if got := readProjection(t, memory, fixture.Key, mode.Shared).count(t); got != mode.AfterRead {
				t.Fatalf("after reading: got %d, want %d", got, mode.AfterRead)
			}

			first := loadProjection(t, memory, fixture.FactoryKey, fixture.Loaded, mode.Shared)
			second := readProjection(t, memory, fixture.FactoryKey, mode.Shared)
			first.edit(t, fixture.LoaderEdit)
			if got := second.count(t); got != mode.AfterLoad {
				t.Fatalf("after loading: got %d, want %d", got, mode.AfterLoad)
			}
			if got := readProjection(t, memory, fixture.FactoryKey, mode.Shared).count(t); got != mode.AfterLoad {
				t.Fatalf("stored factory result: got %d, want %d", got, mode.AfterLoad)
			}

			writeProjection(t, memory, fixture.Key, fixture.Replacement, mode.Shared)
			read.edit(t, fixture.ReaderEdit)
			if got := readProjection(t, memory, fixture.Key, mode.Shared).count(t); got != fixture.Replacement.Statistics.Count {
				t.Fatalf("an older reader changed the replacement: %d", got)
			}
			writeProjection(t, memory, fixture.ThirdKey, fixture.Third, mode.Shared)
			if _, hit, err := memory.Get(fixture.FactoryKey); err != nil || hit {
				t.Fatalf("expected LRU eviction: hit=%t, err=%v", hit, err)
			}
			if err := memory.Forget(fixture.Key); err != nil {
				t.Fatal(err)
			}
			if _, hit, err := memory.Get(fixture.Key); err != nil || hit {
				t.Fatalf("expected invalidation: hit=%t, err=%v", hit, err)
			}
			if err := memory.Set(fixture.Key, json.RawMessage(`null`), nil); err != nil {
				t.Fatal(err)
			}
			if value, hit, err := memory.Get(fixture.Key); err != nil || !hit || string(value) != "null" {
				t.Fatalf("expected a JSON null hit: %s, %t, %v", value, hit, err)
			}
		})
	}
}

// writeProjection creates the native equivalent of the fixture's writable input.
func writeProjection(t *testing.T, store *cache.Memory, key string, input projection, shared bool) cachedProjection {
	t.Helper()
	data := encodeProjection(t, input)
	if shared {
		value, err := store.NewSharedValue(data)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.SetShared(key, value, nil); err != nil {
			t.Fatal(err)
		}
		return cachedProjection{shared: value}
	}
	if err := store.Set(key, data, nil); err != nil {
		t.Fatal(err)
	}
	return cachedProjection{data: data}
}

// readProjection uses the normal read for the test's selected ownership mode.
func readProjection(t *testing.T, store *cache.Memory, key string, shared bool) cachedProjection {
	t.Helper()
	if shared {
		value, hit, err := store.GetShared(key)
		if err != nil || !hit {
			t.Fatalf("get handle %s: %t, %v", key, hit, err)
		}
		return cachedProjection{shared: value}
	}
	data, hit, err := store.Get(key)
	if err != nil || !hit {
		t.Fatalf("get snapshot %s: %t, %v", key, hit, err)
	}
	return cachedProjection{data: data}
}

// loadProjection fills the selected store through its public factory entry point.
func loadProjection(t *testing.T, store *cache.Memory, key string, input projection, shared bool) cachedProjection {
	t.Helper()
	data := encodeProjection(t, input)
	if shared {
		value, err := store.GetOrSetShared(t.Context(), key, func(context.Context) (*cache.SharedValue, error) {
			return store.NewSharedValue(data)
		}, cache.LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return cachedProjection{shared: value}
	}
	value, err := store.GetOrSet(t.Context(), key, func(context.Context) (json.RawMessage, error) {
		return data, nil
	}, cache.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return cachedProjection{data: value}
}

// encodeProjection builds the fixture payload before giving it to a factory.
func encodeProjection(t *testing.T, input projection) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// closeStore bounds cleanup after the contract's test context ends.
func closeStore(t *testing.T, store cache.Store) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := store.Close(ctx); err != nil {
		t.Error(err)
	}
}

// TestSharedValueEditFailure checks the byte bound and atomicity of shared edits.
func TestSharedValueEditFailure(t *testing.T) {
	store, err := cache.NewMemory(cache.MemoryOptions{ShareValues: true, MaxValueBytes: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer closeStore(t, store)
	value, err := store.NewSharedValue(json.RawMessage(`[1]`))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetShared("numbers", value, nil); err != nil {
		t.Fatal(err)
	}
	rejected := errors.New("edit declined")
	if err := value.Update(func(data json.RawMessage) (json.RawMessage, error) {
		data[1] = '2'
		return data, rejected
	}); !errors.Is(err, rejected) {
		t.Fatalf("expected the callback error, got %v", err)
	}
	if err := value.Update(func(json.RawMessage) (json.RawMessage, error) {
		return json.RawMessage(`[1,2,3,4,5]`), nil
	}); err == nil {
		t.Fatal("an oversized edit was accepted")
	}
	if data, hit, err := store.Get("numbers"); err != nil || !hit || !bytes.Equal(data, []byte(`[1]`)) {
		t.Fatalf("failed edits changed the retained value: %s, %t, %v", data, hit, err)
	}
}
