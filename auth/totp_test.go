package auth_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/db3ai/framework-go/auth"
)

// TestTOTPContract checks the shared RFC authenticator vectors against the reusable Go API.
func TestTOTPContract(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("shared contract directory is unavailable")
	}
	var fixture struct {
		Authenticator struct {
			Secret      string
			StepSeconds int64
			Vectors     []struct {
				Seconds int64
				Code    string
			}
		}
	}
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "two-factor-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	for _, vector := range fixture.Authenticator.Vectors {
		actual, err := auth.TOTPCode(fixture.Authenticator.Secret, vector.Seconds/fixture.Authenticator.StepSeconds)
		if err != nil || actual != vector.Code {
			t.Fatalf("authenticator code at %d seconds differed from the RFC vector: %v", vector.Seconds, err)
		}
	}
}
