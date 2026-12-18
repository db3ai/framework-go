package redis

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"github.com/db3ai/framework-go/queue"
	"github.com/gomodule/redigo/redis"
)

const scanBatch = 100

// Snapshot exposes an active job or its successful receipt without reservation credentials.
type Snapshot struct {
	Status  string
	Payload Envelope
	Result  json.RawMessage
}

// Inspect reads a job and its receipt atomically. The caller authorizes access to the envelope.
func (driver *Driver) Inspect(ctx context.Context, id string) (*Snapshot, error) {
	if !validLabel(id) {
		return nil, errors.New("invalid Redis queue job ID")
	}
	values, err := redis.Values(driver.script(ctx, inspectOperation, driver.key("result:"+id), driver.key("jobs"), id))
	if errors.Is(err, redis.ErrNil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var snapshot Snapshot
	var raw []byte
	if _, err := redis.Scan(values, &snapshot.Status, &raw); err != nil {
		return nil, ErrUnavailable
	}
	if snapshot.Status == "succeeded" {
		var receipt []json.RawMessage
		if json.Unmarshal(raw, &receipt) != nil || len(receipt) != 2 {
			return nil, errors.New("stored Redis queue receipt is invalid")
		}
		raw, snapshot.Result = receipt[0], receipt[1]
	} else if snapshot.Status != "queued" {
		return nil, errors.New("stored Redis queue status is invalid")
	}
	var job record
	if json.Unmarshal(raw, &job) != nil || json.Unmarshal(job.Payload, &snapshot.Payload) != nil || snapshot.Payload.Job == "" {
		return nil, errors.New("stored Redis queue job is invalid")
	}
	return &snapshot, nil
}

// QueueNames discovers active ready, delayed and reserved queues inside this namespace.
func (driver *Driver) QueueNames(ctx context.Context) ([]string, error) {
	prefix := driver.key("queues:")
	pattern := strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`, `]`, `\]`).Replace(prefix) + "*"
	names := make(map[string]bool)
	cursor := "0"
	for {
		values, err := redis.Values(driver.command(ctx, "SCAN", cursor, "MATCH", pattern, "COUNT", scanBatch))
		if err != nil {
			return nil, err
		}
		var keys []string
		if _, err := redis.Scan(values, &cursor, &keys); err != nil {
			return nil, ErrUnavailable
		}
		for _, key := range keys {
			suffix, owned := strings.CutPrefix(key, prefix)
			boundary := strings.LastIndexByte(suffix, ':')
			if !owned || boundary <= 0 {
				continue
			}
			switch suffix[boundary+1:] {
			case "ready", "delayed", "reserved":
				names[suffix[:boundary]] = true
			}
		}
		if cursor == "0" {
			result := make([]string, 0, len(names))
			for name := range names {
				result = append(result, name)
			}
			slices.Sort(result)
			return result, nil
		}
	}
}

// HasPendingJobs checks top-level job names and chained jobs during maintenance.
// Pause producers before using its result to decide whether to remove a handler.
func (driver *Driver) HasPendingJobs(ctx context.Context, prefix string, except []string) (bool, error) {
	cursor := "0"
	for {
		values, err := redis.Values(driver.command(ctx, "HSCAN", driver.key("jobs"), cursor, "COUNT", scanBatch))
		if err != nil {
			return false, err
		}
		var entries [][]byte
		if _, err := redis.Scan(values, &cursor, &entries); err != nil {
			return false, ErrUnavailable
		}
		for index := 1; index < len(entries); index += 2 {
			var stored record
			var envelope ChainedJob
			if json.Unmarshal(entries[index], &stored) != nil || json.Unmarshal(stored.Payload, &envelope) != nil {
				return false, errors.New("stored Redis queue job is invalid")
			}
			if includesJob(envelope, prefix, except) {
				return true, nil
			}
		}
		if cursor == "0" {
			return false, nil
		}
	}
}

// FailedJobs returns recent terminal failures, newest first and bounded to 500.
func (driver *Driver) FailedJobs(ctx context.Context, limit int) ([]Failure, error) {
	if limit <= 0 {
		limit = 100
	}
	return driver.failureBatch(ctx, 0, min(limit, 500))
}

// FailureSummaries projects recent Redis failures for an authorized operator.
func (driver *Driver) FailureSummaries(ctx context.Context, limit int) ([]queue.FailureSummary, error) {
	failures, err := driver.FailedJobs(ctx, limit)
	if err != nil {
		return nil, err
	}
	summaries := make([]queue.FailureSummary, 0, len(failures))
	for _, failure := range failures {
		summaries = append(summaries, queue.SummarizeFailure(failure.ID, failure.Connection, failure.Queue,
			failure.Payload.Job, failure.Exception, failure.Payload.MaxTries, &failure.FailedAt))
	}
	return summaries, nil
}

// FailedJob inspects a specific terminal job in bounded batches for operator replay.
func (driver *Driver) FailedJob(ctx context.Context, id string) (*Failure, error) {
	for offset := 0; ; offset += scanBatch {
		failures, err := driver.failureBatch(ctx, offset, scanBatch)
		if err != nil {
			return nil, err
		}
		for _, failed := range failures {
			if failed.ID == id {
				return &failed, nil
			}
		}
		if len(failures) < scanBatch {
			return nil, nil
		}
	}
}

// failureBatch decodes one page without retaining the entire failure list in memory.
func (driver *Driver) failureBatch(ctx context.Context, offset, limit int) ([]Failure, error) {
	values, err := redis.ByteSlices(driver.command(ctx, "LRANGE", driver.key("failed"), offset, offset+limit-1))
	if err != nil {
		return nil, err
	}
	result := make([]Failure, len(values))
	for index, raw := range values {
		if json.Unmarshal(raw, &result[index]) != nil || result[index].ID == "" {
			return nil, errors.New("stored Redis queue failure is invalid")
		}
	}
	return result, nil
}

// includesJob checks handler names in the envelope while leaving payload data opaque.
func includesJob(job ChainedJob, prefix string, except []string) bool {
	if strings.HasPrefix(job.Job, prefix) && !slices.Contains(except, job.Job) {
		return true
	}
	return slices.ContainsFunc(job.Chained, func(child ChainedJob) bool { return includesJob(child, prefix, except) })
}
