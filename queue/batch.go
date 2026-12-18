package queue

import (
	"context"
	"encoding/json"
	"fmt"
)

// DispatchRequest supplies one versioned submission and its own routing and acceptance options.
type DispatchRequest struct {
	Queue   string
	Job     JobType
	Data    json.RawMessage
	Options Options
}

// Batch submits independent jobs in request order. If dispatch fails, the
// returned receipts identify the accepted prefix. The remaining jobs are not attempted.
func (queue *Queue) Batch(ctx context.Context, requests []DispatchRequest) ([]string, error) {
	accepted := make([]string, 0, len(requests))
	for index, request := range requests {
		id, err := queue.Dispatch(ctx, request.Queue, request.Job.Name, request.Job.Version, request.Data, request.Options)
		if err != nil {
			return accepted, fmt.Errorf("dispatch batch item %d: %w", index+1, err)
		}
		accepted = append(accepted, id)
	}
	return accepted, nil
}
