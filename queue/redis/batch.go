package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/db3ai/framework-go/queue"
)

// BatchRequest supplies one envelope, its destination and any delay.
type BatchRequest struct {
	Queue     string
	Envelope  Envelope
	Delay     time.Duration
	CreatedAt time.Time
	// PayloadVersion selects the exact factory when using a retained run store.
	// Ordinary Redis envelopes can omit it.
	PayloadVersion uint32
}

// Batch publishes independent Redis jobs in request order and returns the
// accepted prefix on an error. A supplied run store applies named retention.
func (driver *Driver) Batch(ctx context.Context, requests []BatchRequest, runs *queue.Queue) ([]string, error) {
	accepted := make([]string, 0, len(requests))
	for index, request := range requests {
		id, err := driver.dispatchBatchItem(ctx, request, runs)
		if err != nil {
			return accepted, fmt.Errorf("dispatch batch item %d: %w", index+1, err)
		}
		accepted = append(accepted, id)
	}
	return accepted, nil
}

// dispatchBatchItem uses the same envelope and retained-run checks as a single publish.
func (driver *Driver) dispatchBatchItem(ctx context.Context, request BatchRequest, runs *queue.Queue) (string, error) {
	envelope := request.Envelope
	if runs == nil {
		return driver.Push(ctx, request.Queue, envelope, request.Delay, request.CreatedAt)
	}
	job := queue.JobType{Name: envelope.Job, Version: request.PayloadVersion}
	return runs.DispatchTo(ctx, job, envelope.Data, func(ctx context.Context, name string, data json.RawMessage) (string, error) {
		envelope.Job, envelope.Data = name, data
		return driver.Push(ctx, request.Queue, envelope, request.Delay, request.CreatedAt)
	})
}
