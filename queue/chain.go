package queue

import (
	"context"
	"encoding/json"
	"errors"
)

// ChainStep identifies one versioned job to release after its predecessor succeeds.
type ChainStep struct {
	Job            string          `json:"job"`
	PayloadVersion uint32          `json:"payloadVersion"`
	Data           json.RawMessage `json:"data"`
}

// Chain accepts the first step and saves the rest under its receipt. Later steps
// inherit the queue, attempt limit and backoff. The delay and retry window apply to the first step.
func (queue *Queue) Chain(ctx context.Context, lane string, steps []ChainStep, options Options) (string, error) {
	if len(steps) == 0 {
		return "", errors.New("a queue chain requires at least one job")
	}
	first := steps[0]
	options.Chained = steps[1:]
	return queue.Dispatch(ctx, lane, first.Job, first.PayloadVersion, first.Data, options)
}

// encodeChain checks each identity and bounds the combined data before acceptance.
func encodeChain(payload json.RawMessage, steps []ChainStep) (string, error) {
	if len(steps) == 0 {
		return "", nil
	}
	for _, step := range steps {
		if !(JobType{Name: step.Job, Version: step.PayloadVersion}).Valid() || !json.Valid(step.Data) {
			return "", errors.New("invalid queue chain step")
		}
	}
	encoded, err := json.Marshal(steps)
	if err != nil {
		return "", err
	}
	if len(payload)+len(encoded) > 256<<10 {
		return "", errors.New("queue chain payload exceeds 256 KiB")
	}
	return string(encoded), nil
}

// decodeChain reads the durable continuation without exposing storage to handlers.
func decodeChain(encoded string) ([]ChainStep, error) {
	if encoded == "" {
		return nil, nil
	}
	var steps []ChainStep
	if err := json.Unmarshal([]byte(encoded), &steps); err != nil {
		return nil, err
	}
	return steps, nil
}

// advanceChain enqueues exactly one successor on the same transaction as the fenced settlement.
func (transaction *Transaction) advanceChain(ctx context.Context, lease Lease) error {
	steps, err := decodeChain(lease.chained)
	if err != nil || len(steps) == 0 {
		return err
	}
	next := steps[0]
	_, err = transaction.Dispatch(ctx, lease.Queue, next.Job, next.PayloadVersion, next.Data, Options{
		MaxAttempts: lease.MaxAttempts, Backoff: lease.Backoff,
		FailOnExpiredFinalAttempt: lease.FailOnExpiredFinalAttempt, Chained: steps[1:],
	})
	return err
}
