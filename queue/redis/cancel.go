package redis

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
	"github.com/gomodule/redigo/redis"
)

// cancellationReceipt identifies the saved run without retaining application data in Redis.
type cancellationReceipt struct {
	JobType     string `json:"jobType"`
	RunID       string `json:"runId"`
	DeliveryKey string `json:"deliveryKey"`
}

// Cancel removes an unreserved ordinary delivery using its authorized receipt.
func (driver *Driver) Cancel(ctx context.Context, id string) (bool, error) {
	return driver.cancelDelivery(ctx, id, nil)
}

// CancelWithRunStore removes an unreserved delivery and settles any saved run.
// Retry with the same receipt if SQL is unavailable after Redis accepts cancellation.
func (driver *Driver) CancelWithRunStore(ctx context.Context, id string, store *queue.Queue) (bool, error) {
	if store == nil {
		return false, errors.New("a job run store is required")
	}
	return driver.cancelDelivery(ctx, id, store)
}

// cancelDelivery chooses between ordinary deletion and durable recorded cancellation.
func (driver *Driver) cancelDelivery(ctx context.Context, id string, store *queue.Queue) (bool, error) {
	if !validLabel(id) {
		return false, errors.New("invalid Redis queue job ID")
	}
	raw, err := redis.Bytes(driver.command(ctx, "HGET", driver.key("jobs"), id))
	if errors.Is(err, redis.ErrNil) {
		if store == nil {
			return false, nil
		}
		receipt, err := redis.Bytes(driver.command(ctx, "HGET", driver.key("cancelled-runs"), id))
		return driver.completeCancellation(ctx, id, store, receipt, err)
	}
	if err != nil {
		return false, err
	}
	var stored record
	if json.Unmarshal(raw, &stored) != nil || !validLabel(stored.Queue) {
		return false, errors.New("stored Redis queue job is invalid")
	}
	if store != nil {
		if reference, valid := recordedCancellation(stored.Payload); valid {
			encoded, err := json.Marshal(reference)
			if err != nil {
				return false, err
			}
			receipt, err := redis.Bytes(driver.script(ctx, cancelRecordedOperation,
				driver.key("jobs"), driver.queueKey(stored.Queue, "reserved"),
				driver.queueKey(stored.Queue, "delayed"), driver.queueKey(stored.Queue, "ready"),
				driver.key("claims"), driver.key("cancelled-runs"), id, raw, encoded))
			return driver.completeCancellation(ctx, id, store, receipt, err)
		}
	}
	return redis.Bool(driver.script(ctx, cancelOperation, driver.key("jobs"), driver.queueKey(stored.Queue, "reserved"),
		driver.queueKey(stored.Queue, "delayed"), driver.queueKey(stored.Queue, "ready"), driver.key("claims"), id))
}

// recordedCancellation checks the portable reference while leaving ordinary envelope data untouched.
func recordedCancellation(payload json.RawMessage) (cancellationReceipt, bool) {
	var envelope Envelope
	var receipt cancellationReceipt
	valid := json.Unmarshal(payload, &envelope) == nil && envelope.Job != "" &&
		json.Unmarshal(envelope.Data, &receipt) == nil && db.ValidID(receipt.RunID) &&
		(len(receipt.DeliveryKey) == 26 || len(receipt.DeliveryKey) == 36)
	receipt.JobType = envelope.Job
	return receipt, valid
}

// completeCancellation discards the Redis receipt only after the saved history commits.
func (driver *Driver) completeCancellation(ctx context.Context, id string, store *queue.Queue, encoded []byte, err error) (bool, error) {
	if errors.Is(err, redis.ErrNil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var receipt cancellationReceipt
	if json.Unmarshal(encoded, &receipt) != nil {
		return false, errors.New("invalid Redis queue cancellation receipt")
	}
	if err := store.CancelBrokerJobRun(ctx, receipt.JobType, receipt.RunID, receipt.DeliveryKey); err != nil {
		return false, err
	}
	_, err = driver.command(ctx, "HDEL", driver.key("cancelled-runs"), id)
	return err == nil, err
}
