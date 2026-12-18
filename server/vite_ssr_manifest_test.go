package server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
)

// TestSharedViteSSRManifest verifies renderer order, deduplication and disabled JavaScript preloads.
func TestSharedViteSSRManifest(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR to the shared editions contract directory")
	}
	bytes, err := os.ReadFile(filepath.Join(root, "fixtures", "vite-ssr-assets-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Manifest  ViteSSRManifest
		Modules   []string
		HeadLinks []HeadAttributes
		Expected  []HeadAttributes
	}
	if err := json.Unmarshal(bytes, &fixture); err != nil {
		t.Fatal(err)
	}
	for _, disable := range []bool{false, true} {
		head := DocumentHead{Link: slices.Clone(fixture.HeadLinks)}
		ApplyViteSSRManifest(&head, fixture.Manifest, fixture.Modules, ViteSSRManifestOptions{DisableJavaScriptPreload: disable})
		expected := make([]HeadAttributes, 0, len(fixture.Expected))
		for _, link := range fixture.Expected {
			if !disable || link["rel"] != "modulepreload" {
				expected = append(expected, link)
			}
		}
		if !reflect.DeepEqual(head.Link, expected) {
			t.Errorf("JavaScript disabled %v: got %#v, want %#v", disable, head.Link, expected)
		}
	}
}
