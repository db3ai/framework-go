package media_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/db3ai/framework-go/media"
)

// TestSharedUploadCatalogue checks both public extension presets against the versioned fixture.
func TestSharedUploadCatalogue(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the portable upload catalogue")
	}
	raw, err := os.ReadFile(filepath.Join(root, "fixtures", "media-upload-types-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var expected struct {
		Version           int
		Images, Documents string
	}
	if err := json.Unmarshal(raw, &expected); err != nil {
		t.Fatal(err)
	}
	if expected.Version != 1 {
		t.Fatalf("unexpected upload catalogue version %d", expected.Version)
	}
	for _, preset := range []struct {
		kinds  []media.UploadKind
		accept string
	}{
		{media.ImageUploadKinds(), expected.Images},
		{media.DocumentUploadKinds(), expected.Documents},
	} {
		actual, err := media.UploadAccept(preset.kinds)
		if err != nil || actual != preset.accept {
			t.Fatalf("accept = %q (%v), want %q", actual, err, preset.accept)
		}
	}
}
