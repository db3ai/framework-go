// Package health reports bounded, public-safe application readiness.
package health

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"strings"
	"sync"
	"time"
)

// Status describes whether a component can serve requests.
type Status string

const (
	OK        Status = "ok"
	Degraded  Status = "degraded"
	Unhealthy Status = "unhealthy"
)

const defaultTimeout = 3 * time.Second
const failureMessage = "Health check failed."

// CheckResult contains a component status and an optional public message.
type CheckResult struct {
	Status  Status `json:"status"`
	Message string `json:"message,omitempty"`
}

// ComponentReport adds the elapsed wall time to a component result.
type ComponentReport struct {
	CheckResult
	DurationMS int64 `json:"durationMs"`
}

// Report is the public readiness snapshot shared by all HTTP adapters.
type Report struct {
	Status    Status                     `json:"status"`
	Service   string                     `json:"service"`
	Timestamp string                     `json:"timestamp"`
	Checks    map[string]ComponentReport `json:"checks"`
}

// Check observes a component within the supplied deadline. The zero result is
// healthy. Explicit messages are public. Returned errors are kept private.
type Check func(context.Context) (CheckResult, error)

// DatabaseCheck verifies that an existing SQL pool can execute a read-only query.
func DatabaseCheck(pool *sql.DB) Check {
	return func(ctx context.Context) (CheckResult, error) {
		var value int
		err := pool.QueryRowContext(ctx, "SELECT 1").Scan(&value)
		return CheckResult{}, err
	}
}

// Options overrides the service name or per-check deadline.
type Options struct {
	Service string
	Timeout time.Duration
}

// Health owns an application's readiness checks and safe report policy.
type Health struct {
	service string
	timeout time.Duration
	mu      sync.RWMutex
	checks  map[string]Check
}

// New creates a health registry with the default application check.
func New(options Options) (*Health, error) {
	service := strings.TrimSpace(options.Service)
	if service == "" {
		service = "application"
	}
	timeout := options.Timeout
	if timeout < 0 {
		return nil, errors.New("health timeout must be positive")
	}
	if timeout == 0 {
		timeout = defaultTimeout
	}
	return &Health{
		service: service,
		timeout: timeout,
		checks: map[string]Check{
			"application": func(context.Context) (CheckResult, error) { return CheckResult{}, nil },
		},
	}, nil
}

// Register installs or replaces the check under a stable public component name.
func (health *Health) Register(name string, check Check) error {
	name = strings.TrimSpace(name)
	if name == "" || check == nil {
		return errors.New("health check requires a name and a function")
	}
	health.mu.Lock()
	defer health.mu.Unlock()
	health.checks[name] = check
	return nil
}

// Remove releases an optional check, preserving the application component.
func (health *Health) Remove(name string) bool {
	name = strings.TrimSpace(name)
	if name == "application" {
		return false
	}
	health.mu.Lock()
	defer health.mu.Unlock()
	_, exists := health.checks[name]
	delete(health.checks, name)
	return exists
}

// Report evaluates a snapshot concurrently and publishes the most severe state.
func (health *Health) Report(ctx context.Context) Report {
	checks := health.snapshot()
	type entry struct {
		name   string
		result ComponentReport
	}
	completed := make(chan entry, len(checks))
	for name, check := range checks {
		go func() {
			completed <- entry{name, observe(ctx, health.timeout, check)}
		}()
	}
	report := Report{Status: OK, Service: health.service, Checks: make(map[string]ComponentReport, len(checks))}
	for range checks {
		entry := <-completed
		report.Checks[entry.name] = entry.result
		status := entry.result.Status
		if status == Unhealthy || (status == Degraded && report.Status == OK) {
			report.Status = status
		}
	}
	report.Timestamp = time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	return report
}

// snapshot keeps registry changes independent of a report already in progress.
func (health *Health) snapshot() map[string]Check {
	health.mu.RLock()
	defer health.mu.RUnlock()
	return maps.Clone(health.checks)
}

// observe bounds the public report even if a check fails to return promptly.
// Checks should honor cancellation so their underlying work ends at the deadline.
func observe(ctx context.Context, timeout time.Duration, check Check) ComponentReport {
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	result := CheckResult{Status: Unhealthy, Message: failureMessage}
	done := make(chan CheckResult, 1)
	go func() { done <- safeResult(ctx, check) }()
	select {
	case observed := <-done:
		if ctx.Err() == nil {
			result = observed
		}
	case <-ctx.Done():
	}
	return ComponentReport{CheckResult: result, DurationMS: time.Since(start).Round(time.Millisecond).Milliseconds()}
}

// safeResult converts failures, panics and unsupported statuses to the generic
// public response. It preserves explicit application-owned messages.
func safeResult(ctx context.Context, check Check) (result CheckResult) {
	failed := CheckResult{Status: Unhealthy, Message: failureMessage}
	defer func() {
		if recover() != nil {
			result = failed
		}
	}()
	if ctx.Err() != nil {
		return failed
	}
	result, err := check(ctx)
	if err != nil {
		return failed
	}
	if result == (CheckResult{}) {
		return CheckResult{Status: OK}
	}
	switch result.Status {
	case OK, Degraded, Unhealthy:
		return result
	default:
		return failed
	}
}
