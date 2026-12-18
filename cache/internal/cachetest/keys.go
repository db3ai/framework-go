package cachetest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/cache"
)

// KeyCases describes the shared portable key spellings and earlier Redis entries.
type KeyCases struct {
	Version   int
	Space     string
	Preserved []string
	Key       string
	LongKeys  []struct {
		Unit  string
		Count int
	}
	Legacy struct {
		Key, Alias, Separate, Blank   string
		Value, AliasValue, BlankValue json.RawMessage
	}
}

// ReadKeyCases loads the same fixture bytes for the source and packaged suites.
func ReadKeyCases(t *testing.T) KeyCases {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR to the shared contracts")
	}
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "cache-keys-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture KeyCases
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Version != 1 {
		t.Fatalf("unsupported cache key fixture version %d", fixture.Version)
	}
	return fixture
}

// PortableKeys checks the shared key rules through an edition's public store.
func PortableKeys(t *testing.T, store cache.Store, fixture KeyCases) {
	t.Helper()
	ctx := t.Context()
	set := func(key string, value json.RawMessage) {
		t.Helper()
		if err := store.Set(key, value, nil); err != nil {
			t.Fatal(err)
		}
	}
	forget := func(key string) {
		t.Helper()
		if accepted, err := cache.Forget(store, key); !accepted || err != nil {
			t.Fatalf("forget %q: %t, %v", key, accepted, err)
		}
	}
	load := func(key string, loader cache.Loader, expected json.RawMessage) {
		t.Helper()
		if value, err := store.GetOrSet(ctx, key, loader, cache.LoadOptions{}); err != nil || !bytes.Equal(value, expected) {
			t.Fatalf("cache through %q: %s, %v, want %s", key, value, err, expected)
		}
	}
	unexpected := func(context.Context) (json.RawMessage, error) {
		return nil, errors.New("a key alias caused another cache load")
	}
	rejected := func(context.Context) (json.RawMessage, error) {
		return json.RawMessage(`"rejected"`), nil
	}
	for _, blank := range append(strings.Split(fixture.Space, ""), fixture.Space, "") {
		if _, hit, err := store.Get(blank); hit || err == nil {
			t.Fatalf("read accepted blank key %q", blank)
		}
		if err := store.Set(blank, json.RawMessage(`"rejected"`), nil); err == nil {
			t.Fatalf("write accepted blank key %q", blank)
		}
		if _, err := store.GetOrSet(ctx, blank, rejected, cache.LoadOptions{}); err == nil {
			t.Fatalf("cache through accepted blank key %q", blank)
		}
		if accepted, err := cache.Forget(store, blank); accepted || err == nil {
			t.Fatalf("forget accepted blank key %q", blank)
		}
	}
	key := fixture.Key
	wrapped := fixture.Space + key + fixture.Space
	canonical := json.RawMessage(`"canonical"`)
	set(wrapped, canonical)
	expectValue(t, store, key, canonical)
	load(wrapped, unexpected, canonical)
	forget(wrapped)
	expectValue(t, store, key, nil)
	loaded := json.RawMessage(`"loaded"`)
	load(wrapped, func(context.Context) (json.RawMessage, error) { return loaded, nil }, loaded)
	separate := json.RawMessage(`"separate"`)
	for _, character := range fixture.Preserved {
		distinct := character + key + character
		load(distinct, func(context.Context) (json.RawMessage, error) { return separate, nil }, separate)
		expectValue(t, store, key, loaded)
		forget(distinct)
		expectValue(t, store, distinct, nil)
		expectValue(t, store, key, loaded)
		single := json.RawMessage(`"significant character"`)
		set(character, single)
		expectValue(t, store, character, single)
	}
	for _, size := range fixture.LongKeys {
		key := strings.Repeat(size.Unit, size.Count)
		value := json.RawMessage(`"long"`)
		set(key, value)
		load(fixture.Space+key, unexpected, value)
		forget(key + fixture.Space)
		expectValue(t, store, key, nil)
	}
}
