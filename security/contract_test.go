package security_test

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/db3ai/framework-go/security"
)

// TestSecurityContract loads the same fixture used by TypeScript and Rust.
func TestSecurityContract(t *testing.T) {
	dir := os.Getenv("DB3_CONTRACTS_DIR")
	if dir == "" {
		t.Skip("set DB3_CONTRACTS_DIR to run the shared conformance suite")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "fixtures", "security-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Version    int
		Password   struct{ Valid, Invalid, Encoded string }
		Encryption struct {
			KeyHex, Context, WrongContext, Encoded, DerivationPurpose, DerivedKeyHex string
			Expected                                                                 map[string]any
		}
	}
	if err := json.Unmarshal(raw, &fixture); err != nil || fixture.Version != 1 {
		t.Fatalf("invalid security fixture version %d: %v", fixture.Version, err)
	}
	password := fixture.Password
	hash := security.ScryptPasswordHash{}
	if ok, err := hash.Verify(t.Context(), password.Valid, password.Encoded); err != nil || !ok {
		t.Fatalf("valid fixture password rejected: %v", err)
	}
	if ok, err := hash.Verify(t.Context(), password.Invalid, password.Encoded); err != nil || ok {
		t.Fatalf("invalid fixture password accepted: %v", err)
	}
	data := fixture.Encryption
	key, err := hex.DecodeString(data.KeyHex)
	if err != nil {
		t.Fatal(err)
	}
	crypto, err := security.NewEncryption(key)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := crypto.DecryptJSON(data.Encoded, []byte(data.Context), &decoded); err != nil || !reflect.DeepEqual(decoded, data.Expected) {
		t.Fatalf("unexpected encryption fixture result: %v", err)
	}
	if err := crypto.DecryptJSON(data.Encoded, []byte(data.WrongContext), &decoded); err == nil {
		t.Fatal("accepted different ownership context")
	}
	if derived, err := crypto.Derive(data.DerivationPurpose, 32); err != nil || hex.EncodeToString(derived) != data.DerivedKeyHex {
		t.Fatalf("unexpected key derivation result: %v", err)
	}
}
