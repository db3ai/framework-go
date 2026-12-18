package db_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/security"
)

// TestBoundFields checks normalization, avatar projection, and durable password state.
func TestBoundFields(t *testing.T) {
	var email db.EmailField
	if err := email.Set("  PERSON@example.test "); err != nil || email.Value() != "person@example.test" {
		t.Fatalf("unexpected normalized address: %v", err)
	}
	if err := email.Set("Person <person@example.test>"); err == nil {
		t.Fatal("accepted a display-name address")
	}
	var avatar db.AvatarField
	id := "01j3j20a2bcdefghjkmnpqrstv"
	if err := avatar.Set(&id); err != nil {
		t.Fatal(err)
	}
	url := avatar.URL(func(id string) string { return "/api/media/" + id })
	if url == nil || *url != "/api/media/"+strings.ToUpper(id) {
		t.Fatalf("unexpected media projection: %v", url)
	}
	if err := avatar.Set(nil); err != nil || avatar.StorageValue() != nil {
		t.Fatal("explicit null did not clear the media identifier")
	}

	hash := security.ScryptPasswordHash{}
	original := "original fixture password"
	replacement := "replacement fixture password"
	committed, err := hash.Hash(t.Context(), original)
	if err != nil {
		t.Fatal(err)
	}
	field := db.NewPasswordField(hash, committed)
	if err := field.Set(replacement); err != nil {
		t.Fatal(err)
	}
	prepared, err := field.Prepare(t.Context())
	if err != nil || prepared == committed {
		t.Fatalf("replacement did not prepare a unique hash: %v", err)
	}
	if stillValid, _ := field.Verify(t.Context(), original); !stillValid {
		t.Fatal("preparation activated an uncommitted replacement")
	}
	if retry, err := field.Prepare(t.Context()); err != nil || retry != prepared {
		t.Fatal("failed write could not retry with the same hash")
	}
	encoded, err := json.Marshal(field)
	if err != nil || string(encoded) != "null" {
		t.Fatal("private credential was serialized")
	}
	field.Commit()
	if actual, _ := field.Verify(t.Context(), replacement); !actual {
		t.Fatal("successful write did not activate the replacement")
	}
}
