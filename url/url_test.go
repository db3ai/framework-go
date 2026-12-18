package url

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/db3ai/framework-go/config"
)

// TestSharedApplicationURL checks the same canonical settings and references as TypeScript and Rust.
func TestSharedApplicationURL(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("Set DB3_CONTRACTS_DIR to run the shared application URL cases")
	}
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "application-url-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Version int
		Cases   []struct {
			Name        string
			Options     Options
			Environment map[string]string
			Base        string
			Error       string
			Links       []struct {
				Reference string
				Value     string
				Invalid   bool
			}
		}
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Version != 1 {
		t.Fatalf("fixture version = %d", fixture.Version)
	}
	errorKinds := map[string]error{"missing": ErrMissingBase, "base": ErrInvalidBase, "scheme": ErrInvalidScheme, "port": ErrInvalidPort}
	for _, entry := range fixture.Cases {
		t.Run(entry.Name, func(t *testing.T) {
			links, err := FromEnv(entry.Options, config.NewEnv(entry.Environment))
			if entry.Error != "" {
				if err == nil || !errors.Is(err, errorKinds[entry.Error]) {
					t.Fatalf("construction returned %v, want %s", err, entry.Error)
				}
				return
			}
			if err != nil || links.BaseURL() != entry.Base {
				t.Fatalf("base = %q, %v, want %q", links.BaseURL(), err, entry.Base)
			}
			for _, link := range entry.Links {
				value, err := links.To(link.Reference)
				if link.Invalid {
					if !errors.Is(err, ErrInvalidReference) {
						t.Fatalf("resolution returned %v for an invalid reference", err)
					}
				} else if err != nil || value != link.Value {
					t.Fatalf("reference %q = %q, %v, want %q", link.Reference, value, err, link.Value)
				}
			}
		})
	}
}

// TestGeneratorRetainsBase checks that a running service keeps its configured public origin.
func TestGeneratorRetainsBase(t *testing.T) {
	values := map[string]string{"APP_URL": "https://notes.example.test/app"}
	links, err := FromEnv(Options{}, config.NewEnv(values))
	if err != nil {
		t.Fatal(err)
	}
	values["APP_URL"] = "https://changed.example.test"
	result, err := links.To("queue")
	if err != nil || result != "https://notes.example.test/app/queue" {
		t.Fatalf("worker URL = %q, %v", result, err)
	}
}

// TestGeneratorHonorsEnvironmentPresence checks that the source controls whether a value is set.
func TestGeneratorHonorsEnvironmentPresence(t *testing.T) {
	env := config.EnvFromSource(func(name string) (string, bool) {
		if name == "APP_URL" {
			return "https://absent.example.test", false
		}
		return "https://public.example.test", true
	})
	links, err := FromEnv(Options{}, env)
	if err != nil || links.BaseURL() != "https://public.example.test" {
		t.Fatalf("base = %q, %v", links.BaseURL(), err)
	}
}
