package mail_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/db3ai/framework-go/mail"
)

// TestMailEnvironmentContract exercises the configured service against real files and a loopback provider.
func TestMailEnvironmentContract(t *testing.T) {
	contracts := os.Getenv("DB3_CONTRACTS_DIR")
	if contracts == "" {
		t.Skip("set DB3_CONTRACTS_DIR to the shared contract directory")
	}
	data, err := os.ReadFile(filepath.Join(contracts, "fixtures", "mail-environment-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Recipient string
		Accepted  string
		Subject   string
		Text      string
		RetryKey  string
		Cases     []struct {
			Name             string
			Settings         map[string]string
			FallbackSender   string
			DefaultDirectory bool
			Transport        string
			Sender           string
			RequestPath      string
			Reject           bool
		}
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	for _, scenario := range fixture.Cases {
		t.Run(scenario.Name, func(t *testing.T) {
			var requests atomic.Int32
			simulator := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
				requests.Add(1)
				if request.Method != http.MethodPost || request.URL.Path != scenario.RequestPath {
					t.Errorf("unexpected provider request %s %s", request.Method, request.URL.Path)
				}
				switch scenario.Transport {
				case "resend":
					var payload mail.Message
					if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
						t.Error(err)
					}
					if payload.From != scenario.Sender || !reflect.DeepEqual(payload.To, []string{fixture.Recipient}) ||
						request.Header.Get("Authorization") != "Bearer "+scenario.Settings["RESEND_API_KEY"] ||
						request.Header.Get("Idempotency-Key") != fixture.RetryKey {
						t.Error("incorrect Resend message or credentials")
					}
				case "mailgun":
					if err := request.ParseMultipartForm(64 << 10); err != nil {
						t.Error(err)
					} else {
						defer request.MultipartForm.RemoveAll()
					}
					user, password, ok := request.BasicAuth()
					if !ok || user != "api" || password != scenario.Settings["MAILGUN_API_KEY"] ||
						request.FormValue("from") != scenario.Sender || request.FormValue("to") != fixture.Recipient {
						t.Error("incorrect Mailgun message or credentials")
					}
				}
				response.Header().Set("Content-Type", "application/json")
				_, _ = response.Write([]byte(`{"id":"mail-fixture"}`))
			}))
			defer simulator.Close()

			t.Chdir(t.TempDir())
			root, err := os.Getwd()
			if err != nil {
				t.Fatal(err)
			}
			directory := filepath.Join(root, "previews")
			if scenario.DefaultDirectory {
				directory = filepath.Join(root, "storage", "mail")
			} else {
				scenario.Settings["MAIL_FILE_DIRECTORY"] = directory
			}
			scenario.Settings["RESEND_BASE_URL"] = simulator.URL + "/resend"
			scenario.Settings["MAILGUN_BASE_URL"] = simulator.URL + "/mailgun/v3"
			sender, err := mail.NewFromEnv(func(name string) string { return scenario.Settings[name] }, scenario.FallbackSender)
			if _, statErr := os.Stat(directory); !errors.Is(statErr, os.ErrNotExist) || requests.Load() != 0 {
				t.Fatal("configuring mail performed delivery work")
			}
			if scenario.Reject {
				if !errors.Is(err, mail.ErrInvalid) {
					t.Fatalf("invalid configuration returned %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			delivery, err := sender.Send(t.Context(), mail.Message{
				To: []string{fixture.Recipient}, Subject: fixture.Subject, Text: fixture.Text, IdempotencyKey: fixture.RetryKey,
			})
			if err != nil || delivery.Transport != scenario.Transport || !reflect.DeepEqual(delivery.Accepted, []string{fixture.Accepted}) {
				t.Fatalf("unexpected delivery: %+v, %v", delivery, err)
			}
			if scenario.Transport != "file" {
				if requests.Load() != 1 || delivery.ID != "mail-fixture" {
					t.Fatal("the configured provider did not return its receipt")
				}
				return
			}
			if filepath.Dir(delivery.Path) != directory {
				t.Fatalf("unexpected preview location: %q", delivery.Path)
			}
			preview, err := os.ReadFile(delivery.Path)
			if err != nil {
				t.Fatal(err)
			}
			var message mail.Message
			if err := json.Unmarshal(preview, &message); err != nil {
				t.Fatal(err)
			}
			if requests.Load() != 0 || message.From != scenario.Sender || message.Subject != fixture.Subject || message.Text != fixture.Text ||
				!reflect.DeepEqual(message.To, []string{fixture.Recipient}) {
				t.Fatal("the local preview did not match the configured message")
			}
		})
	}
}
