package db_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/db3ai/framework-go/db"
)

// TestFieldContract exercises the shared email and nullable media ID cases.
func TestFieldContract(t *testing.T) {
	dir := os.Getenv("DB3_CONTRACTS_DIR")
	if dir == "" {
		t.Skip("set DB3_CONTRACTS_DIR to run the shared conformance suite")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "fixtures", "field-values-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Version       int
		Email, Avatar struct{ Input, Stored, Invalid string }
	}
	if err := json.Unmarshal(raw, &fixture); err != nil || fixture.Version != 1 {
		t.Fatalf("invalid field fixture version %d: %v", fixture.Version, err)
	}
	var email db.EmailField
	if err := email.Set(fixture.Email.Input); err != nil || email.Value() != fixture.Email.Stored {
		t.Fatalf("unexpected normalized email: %v", err)
	}
	if err := email.Set(fixture.Email.Invalid); err == nil {
		t.Fatal("invalid email accepted")
	}
	var avatar db.AvatarField
	if err := avatar.Set(&fixture.Avatar.Input); err != nil {
		t.Fatal(err)
	}
	if id := avatar.StorageValue(); id == nil || *id != fixture.Avatar.Stored {
		t.Fatal("unexpected normalized avatar identifier")
	}
	if err := avatar.Set(nil); err != nil || avatar.StorageValue() != nil {
		t.Fatal("explicit null did not clear avatar")
	}
	if err := avatar.Set(&fixture.Avatar.Invalid); err == nil {
		t.Fatal("invalid avatar identifier accepted")
	}
}
