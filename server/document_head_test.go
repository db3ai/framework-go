package server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestSharedDocumentHead verifies the same metadata and JSON-LD contract as the other editions.
func TestSharedDocumentHead(t *testing.T) {
	contract := os.Getenv("DB3_CONTRACTS_DIR")
	if contract == "" {
		t.Skip("set DB3_CONTRACTS_DIR to the shared editions contract directory")
	}
	data, err := os.ReadFile(filepath.Join(contract, "fixtures", "document-head-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Head           DocumentHead
		Contains       []string
		Excludes       []string
		StructuredData struct{ Headline string }
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	result := string(RenderDocumentHead(fixture.Head))
	for _, value := range fixture.Contains {
		if !strings.Contains(result, value) {
			t.Errorf("head does not contain %q", value)
		}
	}
	for _, value := range fixture.Excludes {
		if strings.Contains(result, value) {
			t.Errorf("head contains excluded text %q", value)
		}
	}
	_, script, found := strings.Cut(result, `<script type="application/ld+json">`)
	if !found {
		t.Fatal("structured data script missing")
	}
	body, _, _ := strings.Cut(script, "</script>")
	var parsed struct{ Headline string }
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed != fixture.StructuredData {
		t.Errorf("wrong JSON-LD text %q", parsed.Headline)
	}
}
