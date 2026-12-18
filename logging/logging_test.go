package logging_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/logging"
)

// failingDestination records lifecycle calls while simulating a provider rejection.
type failingDestination struct {
	lines   []string
	flushes int
	closes  int
}

// Write captures exactly what the logger delivered before returning an error.
func (sink *failingDestination) Write(line string) error {
	sink.lines = append(sink.lines, line)
	return errors.New("provider failure")
}

// Flush counts drain attempts for repeated shutdown requests.
func (sink *failingDestination) Flush(context.Context) error {
	sink.flushes++
	return nil
}

// Close records resource release after the flush barrier.
func (sink *failingDestination) Close(context.Context) error {
	sink.closes++
	return nil
}

// TestCustomTransportIsolation checks independent delivery, redaction and one-time ownership.
func TestCustomTransportIsolation(t *testing.T) {
	var console bytes.Buffer
	sink := new(failingDestination)
	log, err := logging.Open(logging.Options{
		Level: "info", Format: "json", Console: &console,
		Transports: []logging.TransportOptions{
			{Kind: logging.CustomTransport, Level: "silent", Create: func() (logging.Transport, error) {
				t.Fatal("a disabled factory was initialized")
				return nil, nil
			}},
			{Kind: logging.CustomTransport, Level: "error", Create: func() (logging.Transport, error) {
				return sink, nil
			}},
			{Kind: logging.ConsoleTransport},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	child := log.Logger().With("release", "preview")
	child.Info("ready")
	child.Error("failure", "password", "private-value")
	for range 2 {
		if err := log.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if len(sink.lines) != 1 || sink.flushes != 1 || sink.closes != 1 {
		t.Fatal("expected a single write, flush and close")
	}
	if strings.Contains(sink.lines[0], "private-value") || !strings.Contains(sink.lines[0], "preview") {
		t.Fatal("custom destination did not receive the redacted child record")
	}
	if bytes.Count(console.Bytes(), []byte("\n")) != 2 || !strings.Contains(console.String(), sink.lines[0]) {
		t.Fatal("custom failure interrupted console delivery")
	}
}

// TestConfiguredLogKeepsChildBindingsAndRoutesRedactedJSON verifies global level
// changes, source precedence and the same structured record in both local destinations.
func TestConfiguredLogKeepsChildBindingsAndRoutesRedactedJSON(t *testing.T) {
	file := filepath.Join(t.TempDir(), "application", "events.jsonl")
	t.Setenv("NODE_ENV", "production")
	t.Setenv("PLATFORM_LOG_SOURCE", "environment-source")
	t.Setenv("PLATFORM_LOG_LEVEL", "warn")
	t.Setenv("PLATFORM_LOG_FORMAT", "json")
	t.Setenv("PLATFORM_LOG_FILE", file)
	t.Setenv("PLATFORM_LOG_DEVTOOLS", "0")

	var stdout bytes.Buffer
	log, err := logging.Open(logging.Options{
		Source: "override", Console: &stdout, Redact: []string{"items[*].private"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := log.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	child := log.Logger().With("scope", "notes")
	child.Info("filtered by the environment")
	child.Warn("receipt", "items", []map[string]any{{"private": "secret-field", "state": "saved"}},
		"nested", map[string]string{"Token": "secret-token", "state": "visible"})
	if err := log.SetLevel("error"); err != nil {
		t.Fatal(err)
	}
	child.Warn("filtered by the updated level")
	if err := log.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	disk, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(disk, stdout.Bytes()) || bytes.Count(disk, []byte("\n")) != 1 {
		t.Fatalf("expected one shared record, got file %q and console %q", disk, stdout.String())
	}
	var wire struct {
		Level  int                 `json:"level"`
		Time   int64               `json:"time"`
		Source string              `json:"source"`
		Scope  string              `json:"scope"`
		Items  []map[string]string `json:"items"`
		Nested map[string]string   `json:"nested"`
	}
	if err := json.Unmarshal(disk, &wire); err != nil {
		t.Fatal(err)
	}
	if wire.Level != 40 || wire.Time == 0 || wire.Source != "override" || wire.Scope != "notes" ||
		len(wire.Items) != 1 || wire.Items[0]["state"] != "saved" || wire.Nested["state"] != "visible" {
		t.Fatalf("unexpected log envelope: %+v", wire)
	}
	if strings.Contains(string(disk), "secret-") {
		t.Fatal("a destination retained a credential")
	}
}
