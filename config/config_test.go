package config

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// configFixture defines the shared repository and environment observations.
type configFixture struct {
	Version  int    `json:"version"`
	Settings Values `json:"settings"`
	Lookup   []struct {
		Path  string          `json:"path"`
		Value json.RawMessage `json:"value"`
		Error bool            `json:"error"`
	} `json:"lookup"`
	Environment []struct {
		Reader string          `json:"reader"`
		Raw    *string         `json:"raw"`
		Value  json.RawMessage `json:"value"`
		Error  bool            `json:"error"`
	} `json:"environment"`
}

// loadConfigFixture opens the same inputs used by the other edition suites.
func loadConfigFixture(t *testing.T) configFixture {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("Set DB3_CONTRACTS_DIR to run the shared configuration cases")
	}
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "config-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture configFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Version != 1 {
		t.Fatalf("configuration fixture version = %d", fixture.Version)
	}
	return fixture
}

// assertConfigValue compares decoded shared output and presence, including explicit null.
func assertConfigValue(t *testing.T, value any, found bool, expected json.RawMessage) {
	t.Helper()
	wantFound := expected != nil
	if found != wantFound {
		t.Fatalf("presence = %t, want %t", found, wantFound)
	}
	if wantFound {
		var want any
		if err := json.Unmarshal(expected, &want); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(value, want) {
			t.Fatalf("value = %#v, want %#v", value, want)
		}
	}
}

// TestSharedConfigContract checks fallback, own-object navigation and environment parsing.
func TestSharedConfigContract(t *testing.T) {
	fixture := loadConfigFixture(t)
	configuration := New(fixture.Settings)
	for _, entry := range fixture.Lookup {
		t.Run("path/"+entry.Path, func(t *testing.T) {
			value, found, err := configuration.Lookup(entry.Path)
			contains, containsErr := configuration.Has(entry.Path)
			withFallback, fallbackErr := configuration.Get(entry.Path, "fallback")
			if entry.Error {
				if err == nil || containsErr == nil || fallbackErr == nil {
					t.Fatal("an invalid path was accepted")
				}
				return
			}
			if err != nil || containsErr != nil || fallbackErr != nil {
				t.Fatalf("path lookup failed: %v, %v, %v", err, containsErr, fallbackErr)
			}
			assertConfigValue(t, value, found, entry.Value)
			if contains != found || found && !reflect.DeepEqual(value, withFallback) || !found && withFallback != "fallback" {
				t.Fatalf("contains = %t, fallback lookup = %#v", contains, withFallback)
			}
		})
	}
	for _, entry := range fixture.Environment {
		t.Run("environment/"+entry.Reader, func(t *testing.T) {
			values := map[string]string{}
			if entry.Raw != nil {
				values["SETTING"] = *entry.Raw
			}
			value, found, err := readFixtureEnv(t, NewEnv(values), entry.Reader)
			if entry.Error {
				if err == nil || !strings.Contains(err.Error(), "SETTING") || strings.Contains(err.Error(), "secret-config") {
					t.Fatalf("invalid setting diagnostic = %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			assertConfigValue(t, value, found, entry.Value)
		})
	}
}

// readFixtureEnv dispatches one shared observation through the actual Go reader.
func readFixtureEnv(t *testing.T, env Env, reader string) (any, bool, error) {
	t.Helper()
	switch reader {
	case "string":
		value, found := env.String("SETTING")
		return value, found, nil
	case "required":
		value, err := env.Required("SETTING")
		return value, err == nil, err
	case "boolean":
		return env.Boolean("SETTING")
	case "number":
		return env.Number("SETTING")
	case "integer":
		return env.IntegerNumber("SETTING")
	case "array":
		value, found := env.Array("SETTING")
		if !found {
			return nil, false, nil
		}
		items := make([]any, len(value))
		for index, item := range value {
			items[index] = item
		}
		return items, true, nil
	case "json":
		return env.JSON("SETTING")
	default:
		t.Fatalf("unknown environment reader %q", reader)
		return nil, false, nil
	}
}

// TestEnvironmentSnapshot verifies live readers preserve the setting snapshot already passed to a service.
func TestEnvironmentSnapshot(t *testing.T) {
	values := map[string]string{"LIMIT": "43"}
	env := NewEnv(values)
	limit, _, err := env.Integer("LIMIT")
	if err != nil {
		t.Fatal(err)
	}
	settings := New(Values{"limit": limit})
	values["LIMIT"] = "9223372036854775807"
	reloaded, _, err := env.Integer("LIMIT")
	if err != nil || reloaded != math.MaxInt64 {
		t.Fatalf("new value = %d, %v", reloaded, err)
	}
	saved, err := settings.Get("limit", nil)
	if err != nil || saved != int64(43) {
		t.Fatalf("saved snapshot = %v, %v", saved, err)
	}
	values["LIMIT"] = "9223372036854775808"
	if _, _, err := env.Integer("LIMIT"); err == nil {
		t.Fatal("signed integer overflow was accepted")
	}
	if _, found, err := env.IntegerNumber("LIMIT"); err != nil || !found {
		t.Fatalf("the finite integer number should be readable: %t, %v", found, err)
	}
}

// TestEnvironmentSourcePresence preserves absence reported by an injected lookup.
func TestEnvironmentSourcePresence(t *testing.T) {
	env := EnvFromSource(func(string) (string, bool) { return "7", false })
	if _, err := env.Required("SETTING"); err == nil {
		t.Fatal("required read ignored reported absence")
	}
	if _, present, err := env.Integer("SETTING"); present || err != nil {
		t.Fatalf("typed read treated absent input as present: %t, %v", present, err)
	}
}
