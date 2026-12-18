package health_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/health"
)

// TestPublicHealthHTTP exercises optional degradation and safe required failures.
func TestPublicHealthHTTP(t *testing.T) {
	checks, err := health.New(health.Options{Service: " notes "})
	if err != nil {
		t.Fatal(err)
	}
	if err := checks.Register(" optional ", func(context.Context) (health.CheckResult, error) {
		return health.CheckResult{Status: health.Degraded, Message: "Optional service paused."}, nil
	}); err != nil {
		t.Fatal(err)
	}
	report := probe(t, checks, 200)
	if report.Service != "notes" || report.Status != health.Degraded ||
		report.Checks["optional"].Message != "Optional service paused." || report.Checks["application"].Status != health.OK {
		t.Fatalf("unexpected degraded report %+v", report)
	}
	if checks.Remove(" application ") || !checks.Remove(" optional ") {
		t.Fatal("only optional checks can be removed")
	}
	if err := checks.Register("database", func(context.Context) (health.CheckResult, error) {
		return health.CheckResult{}, errors.New("private DB credential")
	}); err != nil {
		t.Fatal(err)
	}
	report = probe(t, checks, 503)
	if report.Status != health.Unhealthy || report.Checks["database"].Message != "Health check failed." {
		t.Fatalf("unexpected failure report %+v", report)
	}
}

// TestHealthBoundsChecks verifies concurrent execution, cancellation and panic containment.
func TestHealthBoundsChecks(t *testing.T) {
	checks, err := health.New(health.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := checks.Register("slow", func(ctx context.Context) (health.CheckResult, error) {
		<-ctx.Done()
		return health.CheckResult{}, ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	first, second := make(chan struct{}), make(chan struct{})
	for _, peer := range []struct {
		name          string
		entered, wait chan struct{}
	}{
		{"first", first, second},
		{"second", second, first},
	} {
		if err := checks.Register(peer.name, func(ctx context.Context) (health.CheckResult, error) {
			close(peer.entered)
			select {
			case <-peer.wait:
				return health.CheckResult{}, nil
			case <-ctx.Done():
				return health.CheckResult{}, ctx.Err()
			}
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := checks.Register("panic", func(context.Context) (health.CheckResult, error) {
		panic("private diagnostic")
	}); err != nil {
		t.Fatal(err)
	}
	report := probe(t, checks, 503)
	if report.Checks["first"].Status != health.OK || report.Checks["second"].Status != health.OK ||
		report.Checks["slow"].Status != health.Unhealthy ||
		report.Checks["panic"].Message != "Health check failed." || report.Checks["slow"].Message != "Health check failed." {
		t.Fatalf("unexpected bounded report %+v", report)
	}
}

// probe reads a health response as a client and checks its shared wire metadata.
func probe(t *testing.T, checks *health.Health, status int) health.Report {
	t.Helper()
	request := httptest.NewRequestWithContext(t.Context(), "GET", "/health", nil)
	response := httptest.NewRecorder()
	checks.ServeHTTP(response, request)
	if response.Code != status || response.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("probe = %d %v, want %d and no-store", response.Code, response.Header(), status)
	}
	if strings.Contains(response.Body.String(), "private") {
		t.Fatalf("probe exposed diagnostics: %s", response.Body)
	}
	var report health.Report
	if err := json.Unmarshal(response.Body.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if _, err := time.Parse(time.RFC3339, report.Timestamp); err != nil {
		t.Fatal(err)
	}
	return report
}
