package redis

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"
)

// ErrFailedJobNotFound means the requested ID has no terminal record in the queue's prefix.
var ErrFailedJobNotFound = errors.New("failed Redis queue job was not found")

// RetryOptions controls a replacement delivery. Empty overrides inherit the recorded
// queue, attempt limit, backoff and origin. A positive RetryFor sets a fresh retry window.
type RetryOptions struct {
	Queue    string
	MaxTries int
	Delay    time.Duration
	Backoff  json.RawMessage
	Origin   json.RawMessage
	RetryFor time.Duration
}

// RetryReference links a Redis delivery to the immediately preceding terminal failure.
type RetryReference struct {
	FailedJobID string `json:"failedJobId"`
	JobUUID     string `json:"jobUuid"`
}

// RetryFailed publishes a fresh delivery from a retained terminal failure.
// The caller authorizes access to the driver's prefix before invoking this operator action.
func (driver *Driver) RetryFailed(ctx context.Context, id string, options RetryOptions) (string, error) {
	if !validLabel(id) {
		return "", ErrFailedJobNotFound
	}
	if options.MaxTries < 0 || options.RetryFor < 0 || options.Delay < 0 || options.Delay > 365*24*time.Hour ||
		options.Queue != "" && !validLabel(options.Queue) {
		return "", errors.New("invalid Redis queue replay options")
	}
	failure, err := driver.FailedJob(ctx, id)
	if err != nil {
		return "", err
	}
	if failure == nil {
		return "", ErrFailedJobNotFound
	}
	payload := failure.Payload
	if !validLabel(payload.UUID) || !validLabel(payload.Job) || payload.MaxTries < 1 || payload.Data == nil {
		return "", errors.New("stored Redis queue failure is invalid")
	}
	lineage, err := json.Marshal(RetryReference{FailedJobID: failure.ID, JobUUID: payload.UUID})
	if err != nil {
		return "", err
	}
	payload.UUID = "" // Push assigns a new identity.
	payload.RetryOf = lineage
	payload.RetryUntil = nil
	now := time.Now()
	if options.RetryFor > 0 {
		deadline := float64(now.Unix()) + math.Ceil(options.RetryFor.Seconds())
		payload.RetryUntil = &deadline
	}
	if options.MaxTries != 0 {
		payload.MaxTries = options.MaxTries
	}
	if options.Backoff != nil {
		payload.Backoff = options.Backoff
	}
	if options.Origin != nil {
		payload.Origin = options.Origin
	}
	destination := options.Queue
	if destination == "" {
		destination = failure.Queue
	}
	return driver.Push(ctx, destination, payload, options.Delay, now)
}
