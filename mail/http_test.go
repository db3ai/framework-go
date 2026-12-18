package mail_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/db3ai/framework-go/mail"
)

// TestMailgunProvider verifies repeated documented multipart recipient fields and the provider's receipt.
func TestMailgunProvider(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		name, key, authorized := request.BasicAuth()
		if request.Method != http.MethodPost || request.URL.Path != "/v3/mg.example.test/messages" ||
			!authorized || name != "api" || key != "fixture-mailgun-key" || request.Header.Get("Idempotency-Key") != "" {
			t.Error("unexpected Mailgun request")
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		if err := request.ParseMultipartForm(64 << 10); err != nil {
			t.Error(err)
			http.Error(w, "invalid form", http.StatusBadRequest)
			return
		}
		defer request.MultipartForm.RemoveAll()
		expected := map[string][]string{
			"from": {"Notes <notes@example.test>"}, "to": {"Ada <ada@example.test>", "owner@example.test"},
			"subject": {"Two recipients"}, "text": {"Review"}, "html": {"<p>Review</p>"},
		}
		if !reflect.DeepEqual(request.MultipartForm.Value, expected) {
			t.Errorf("unexpected fields: %v", request.MultipartForm.Value)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"id":"mailgun-fixture"}`)
	}))
	defer server.Close()
	provider, err := mail.NewMailgunTransport("fixture-mailgun-key", "mg.example.test", server.URL+"/v3/")
	if err != nil {
		t.Fatal(err)
	}
	service, err := mail.New("Notes <notes@example.test>", provider)
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.Send(t.Context(), mail.Message{
		To: []string{"Ada <ada@example.test>", "owner@example.test"}, Subject: "Two recipients",
		Text: "Review", HTML: "<p>Review</p>", Headers: map[string]string{"X-Test": "unused"}, IdempotencyKey: "fixture",
	})
	if err != nil || result.ID != "mailgun-fixture" || result.Transport != "mailgun" ||
		!reflect.DeepEqual(result.Accepted, []string{"ada@example.test", "owner@example.test"}) || len(result.Rejected) != 0 {
		t.Fatalf("unexpected provider receipt: %+v, %v", result, err)
	}
}

// TestResendRefusal keeps structured Retry-After metadata and sends each provider attempt once.
func TestResendRefusal(t *testing.T) {
	for _, scenario := range []struct {
		name, retry, code string
		wantDeadline      bool
	}{
		{"seconds", "180", "daily_quota_exceeded", true},
		{"http date", time.Now().UTC().Add(3 * time.Minute).Format(http.TimeFormat), "daily_quota_exceeded", true},
		{"invalid values", "999999999999999999999999", "<ignored>", false},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				requests.Add(1)
				if request.Method != http.MethodPost || request.URL.Path != "/emails" ||
					request.Header.Get("Authorization") != "Bearer fixture-key" ||
					request.Header.Get("Idempotency-Key") != "report:ready" {
					t.Error("unexpected Resend request")
				}
				var body map[string]any
				if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				if _, exists := body["idempotencyKey"]; exists {
					t.Error("provider retry identity leaked into the message")
				}
				if !reflect.DeepEqual(body["headers"], map[string]any{"X-Example": "fixture"}) {
					t.Error("custom message headers were lost")
				}
				w.Header().Set("Retry-After", scenario.retry)
				w.WriteHeader(http.StatusTooManyRequests)
				_ = json.NewEncoder(w).Encode(map[string]string{"name": scenario.code, "message": "private provider diagnostic"})
			}))
			defer server.Close()
			provider, err := mail.NewResendTransport("fixture-key", server.URL)
			if err != nil {
				t.Fatal(err)
			}
			service, err := mail.New("", provider)
			if err != nil {
				t.Fatal(err)
			}
			_, err = service.Send(t.Context(), mail.Message{
				To: []string{"owner@example.test"}, Subject: "Report", Text: "Review",
				Headers: map[string]string{"X-Example": "fixture"}, IdempotencyKey: "report:ready",
			})
			var refused *mail.ProviderError
			if !errors.As(err, &refused) || refused.Status != 429 || refused.Provider != "resend" ||
				requests.Load() != 1 || strings.Contains(refused.Error(), "private provider diagnostic") {
				t.Fatalf("unexpected refusal: %v, %d requests", err, requests.Load())
			}
			if scenario.wantDeadline {
				if refused.RetryAt == nil || !refused.RetryAt.After(time.Now().Add(160*time.Second)) ||
					refused.Code != scenario.code {
					t.Fatalf("missing valid retry metadata: %+v", refused)
				}
			} else if refused.RetryAt != nil || refused.Code != "" {
				t.Fatalf("retained invalid retry metadata: %+v", refused)
			}
		})
	}
}

// TestProviderResponseLimit rejects a successful status with a response the client cannot accept.
func TestProviderResponseLimit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, strings.Repeat("x", (1<<20)+1))
	}))
	defer server.Close()
	provider, err := mail.NewResendTransport("fixture-key", server.URL)
	if err != nil {
		t.Fatal(err)
	}
	service, err := mail.New("", provider)
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.Send(t.Context(), mail.Message{
		To: []string{"owner@example.test"}, Subject: "Review", Text: "Open the application.",
	})
	if !errors.Is(err, mail.ErrTransport) || len(result.Accepted) != 0 {
		t.Fatalf("oversized response accepted: %+v, %v", result, err)
	}
}
