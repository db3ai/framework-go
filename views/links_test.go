package views_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/views"
)

// TestSharedViewLinks runs the portable link format and rejection cases.
func TestSharedViewLinks(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR for portable view links")
	}
	var cases []struct {
		Href string
		views.Ref
	}
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "view-links-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	for _, fixture := range cases {
		actual, ok := views.Parse(fixture.Href)
		if want := fixture.Kind != ""; ok != want || (ok && actual != fixture.Ref) {
			t.Errorf("Parse(%q) = %+v, %v; want %+v, %v", fixture.Href, actual, ok, fixture.Ref, want)
		}
		if ok {
			if link, err := views.Link(actual); err != nil || link != strings.TrimSpace(fixture.Href) {
				t.Errorf("Link(%+v) = %q, %v", actual, link, err)
			}
		}
	}
}
