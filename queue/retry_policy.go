package queue

import (
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"time"
)

// BackoffStrategy controls how a retry delay grows with the number of attempts.
type BackoffStrategy string

const (
	BackoffLinear      BackoffStrategy = "linear"
	BackoffExponential BackoffStrategy = "exponential"
)

// RetryBackoff is the durable policy for ordinary failed attempts. Jitter samples
// the upper half of each capped delay before rounding up to a whole second.
type RetryBackoff struct {
	Strategy       BackoffStrategy `json:"strategy"`
	InitialSeconds float64         `json:"initialSeconds"`
	MaxSeconds     float64         `json:"maxSeconds"`
	Jitter         bool            `json:"jitter"`
}

// DefaultRetryBackoff resolves the portable queue defaults and their process settings.
func DefaultRetryBackoff() RetryBackoff {
	strategy := BackoffExponential
	if os.Getenv("QUEUE_RETRY_BACKOFF") == string(BackoffLinear) {
		strategy = BackoffLinear
	}
	initial := retrySecondsFromEnv("QUEUE_RETRY_DELAY_SECONDS", 15)
	jitter := strings.ToLower(strings.TrimSpace(os.Getenv("QUEUE_RETRY_JITTER")))
	return RetryBackoff{
		Strategy: strategy, InitialSeconds: initial,
		MaxSeconds: max(initial, retrySecondsFromEnv("QUEUE_RETRY_MAX_DELAY_SECONDS", 3600)),
		Jitter:     jitter == "true" || jitter == "1",
	}
}

// maxRetrySeconds is the existing native queue timing range shared with Redis.
const maxRetrySeconds = float64(365 * 24 * 60 * 60)

// retrySecondsFromEnv keeps the numeric default when the process value is absent or invalid.
func retrySecondsFromEnv(key string, fallback float64) float64 {
	value, err := strconv.ParseFloat(strings.TrimSpace(os.Getenv(key)), 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value > maxRetrySeconds {
		return fallback
	}
	return max(0, value)
}

// valid checks that a persisted policy can be scheduled by this runtime.
func (policy RetryBackoff) valid() bool {
	return (policy.Strategy == BackoffLinear || policy.Strategy == BackoffExponential) &&
		policy.InitialSeconds >= 0 && policy.InitialSeconds <= maxRetrySeconds &&
		policy.MaxSeconds >= 0 && policy.MaxSeconds <= maxRetrySeconds
}

// delay applies the durable policy once to the consumed attempt count.
func (policy RetryBackoff) delay(attempt int) time.Duration {
	if policy.InitialSeconds == 0 {
		return 0
	}
	multiplier := float64(max(attempt, 1))
	if policy.Strategy == BackoffExponential {
		multiplier = math.Exp2(multiplier - 1)
	}
	seconds := min(policy.MaxSeconds, policy.InitialSeconds*multiplier)
	if policy.Jitter {
		seconds = seconds / 2 * (1 + rand.Float64())
	}
	return time.Duration(math.Ceil(seconds)) * time.Second
}

// storedRetryPolicy resolves an opted-in acceptance policy before it reaches SQL.
// A legacy request without policy settings keeps its handler's fixed delay.
func storedRetryPolicy(options Options) (sql.NullString, int64, error) {
	if options.RetryFor < 0 {
		return sql.NullString{}, 0, errors.New("invalid queue retry window")
	}
	seconds := int64(options.RetryFor / time.Second)
	if options.RetryFor%time.Second != 0 {
		seconds++
	}
	policy := options.Backoff
	if policy == nil && (seconds > 0 || retryEnvironmentConfigured()) {
		defaultPolicy := DefaultRetryBackoff()
		policy = &defaultPolicy
	}
	if policy == nil {
		return sql.NullString{}, seconds, nil
	}
	normalized := *policy
	if !normalized.valid() {
		return sql.NullString{}, 0, errors.New("invalid queue retry backoff")
	}
	normalized.MaxSeconds = max(normalized.InitialSeconds, normalized.MaxSeconds)
	encoded, err := json.Marshal(normalized)
	return sql.NullString{String: string(encoded), Valid: err == nil}, seconds, err
}

// retryEnvironmentConfigured recognizes the same process settings as the queue console.
func retryEnvironmentConfigured() bool {
	for _, key := range []string{"QUEUE_RETRY_BACKOFF", "QUEUE_RETRY_DELAY_SECONDS", "QUEUE_RETRY_MAX_DELAY_SECONDS", "QUEUE_RETRY_JITTER"} {
		if strings.TrimSpace(os.Getenv(key)) != "" {
			return true
		}
	}
	return false
}
