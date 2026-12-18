package ai

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Match compound reset durations using the provider wire format.
var providerResetPart = regexp.MustCompile(`(\d+(?:\.\d+)?)(ms|s|m|h)`)

var providerQuotaDimensions = [...]struct{ header, field, reset string }{
	{"requests", "Requests", "requests"},
	{"tokens", "Tokens", "tokens"},
	{"project-tokens", "ProjectTokens", "projectTokens"},
}

// providerQuotaObservation holds the reported values for one quota dimension.
type providerQuotaObservation struct {
	limit     *uint64
	remaining *uint64
	reset     *uint64
}

// providerRateLimitObservation describes one response with at least one allowed header.
type providerRateLimitObservation struct {
	at         time.Time
	headers    map[string]string
	dimensions [3]providerQuotaObservation
}

// readProviderRateLimits selects only the provider quota headers used by the shared contract.
func readProviderRateLimits(headers http.Header, at time.Time) *providerRateLimitObservation {
	var observation *providerRateLimitObservation
	for index, dimension := range providerQuotaDimensions {
		for _, prefix := range [...]string{"limit", "remaining", "reset"} {
			name := "x-ratelimit-" + prefix + "-" + dimension.header
			value := strings.TrimSpace(strings.Join(headers.Values(name), ", "))
			if value == "" {
				continue
			}
			if observation == nil {
				observation = &providerRateLimitObservation{at: at.UTC().Truncate(time.Millisecond), headers: make(map[string]string)}
			}
			quota := &observation.dimensions[index]
			observation.headers[name] = value
			switch prefix {
			case "limit":
				quota.limit = capacityCount(value)
			case "remaining":
				quota.remaining = capacityCount(value)
			case "reset":
				quota.reset = providerResetMillis(value, observation.at.UnixMilli())
			}
		}
	}
	return observation
}

// providerResetMillis rounds compound durations up and keeps reset times representable as ISO dates.
func providerResetMillis(value string, observedMS int64) *uint64 {
	parts := providerResetPart.FindAllStringSubmatch(strings.ToLower(value), -1)
	if len(parts) == 0 {
		return nil
	}
	var total float64
	for _, part := range parts {
		amount, err := strconv.ParseFloat(part[1], 64)
		if err != nil {
			return nil
		}
		switch part[2] {
		case "s":
			amount *= 1_000
		case "m":
			amount *= 60_000
		case "h":
			amount *= 3_600_000
		}
		total += amount
	}
	total = math.Ceil(total)
	if total > float64(253_402_300_799_999-observedMS) {
		return nil
	}
	delay := uint64(total)
	return &delay
}

// providerRateLimitAuditKey confines response evidence to the attempt's context.
type providerRateLimitAuditKey struct{}

// providerRateLimitAudit is a private observation owned by one tracked attempt.
type providerRateLimitAudit = atomic.Pointer[providerRateLimitObservation]

// withProviderRateLimitAudit attaches the sink for one existing request or attempt row.
func withProviderRateLimitAudit(ctx context.Context) (context.Context, *providerRateLimitAudit) {
	audit := new(providerRateLimitAudit)
	return context.WithValue(ctx, providerRateLimitAuditKey{}, audit), audit
}

// captureProviderRateLimits records only this HTTP call's response, including failed HTTP statuses.
func captureProviderRateLimits(ctx context.Context, observation *providerRateLimitObservation) {
	if audit, ok := ctx.Value(providerRateLimitAuditKey{}).(*providerRateLimitAudit); ok {
		audit.Store(observation)
	}
}

// providerRateLimitJSON produces the shared flat snapshot or SQL NULL when headers were absent.
func providerRateLimitJSON(audit *providerRateLimitAudit) ([]byte, error) {
	if audit == nil {
		return nil, nil
	}
	observation := audit.Load()
	if observation == nil {
		return nil, nil
	}
	const iso = "2006-01-02T15:04:05.000Z"
	snapshot := map[string]any{"observedAt": observation.at.Format(iso), "headers": observation.headers}
	for index, dimension := range providerQuotaDimensions {
		quota := observation.dimensions[index]
		snapshot["limit"+dimension.field] = quota.limit
		snapshot["remaining"+dimension.field] = quota.remaining
		snapshot[dimension.reset+"ResetAfterMs"] = quota.reset
		var resetAt *string
		if quota.reset != nil {
			isoTime := time.UnixMilli(observation.at.UnixMilli() + int64(*quota.reset)).UTC().Format(iso)
			resetAt = &isoTime
		}
		snapshot[dimension.reset+"ResetAt"] = resetAt
	}
	return json.Marshal(snapshot)
}
