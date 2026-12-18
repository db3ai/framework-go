package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/queue"
)

// summaryChainBroker submits the operator's versioned steps through the optional Redis module.
type summaryChainBroker interface {
	DispatchChain(context.Context, string, []queue.ChainStep, int) (string, error)
}

// summaryBatchBroker submits independent steps through the optional Redis module.
type summaryBatchBroker interface {
	DispatchBatch(context.Context, []queue.DispatchRequest, *queue.Queue) ([]string, error)
}

// runSummarySubmission admits the installed Notes definition before accepting work.
func runSummarySubmission(command string, args []string, redis RedisPreviewFactory) error {
	batched := command == "queue:batch-summary"
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		description := "Check the note count before publishing a workspace summary."
		if batched {
			description = "Submit a count check and a workspace summary independently."
		}
		_, err := fmt.Fprintf(os.Stdout, "%s EXPECTED_COUNT  %s\n", command, description)
		return err
	}
	if len(args) != 1 {
		return errors.New("supply a valid expected note count")
	}
	expected, err := strconv.ParseUint(args[0], 10, 53)
	if err != nil {
		return errors.New("supply a valid expected note count")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return withNotesQueue(ctx, false, func(work *queue.Queue, runtime *apps.Runtime) error {
		if notes.RunningWorkspaceSummary(runtime) == nil {
			return fmt.Errorf("%w: enable the workspace-summary app", apps.ErrNotEnabled)
		}
		steps := notes.SummarySubmissions(expected)
		if batched {
			ids, err := dispatchSummaryBatch(ctx, work, redis, steps)
			if err != nil && len(ids) == 0 {
				return err
			}
			return errors.Join(err, json.NewEncoder(os.Stdout).Encode(map[string][]string{"deliveryIds": ids}))
		}
		delivery, err := dispatchSummaryChain(ctx, work, redis, steps)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(map[string]string{"deliveryId": delivery})
	})
}

// dispatchSummaryBatch accepts each summary submission under its own receipt.
func dispatchSummaryBatch(ctx context.Context, work *queue.Queue, factory RedisPreviewFactory, steps []queue.ChainStep) (ids []string, err error) {
	requests := make([]queue.DispatchRequest, 0, len(steps))
	for _, step := range steps {
		requests = append(requests, queue.DispatchRequest{
			Queue: notes.SummaryBatchQueue, Job: queue.JobType{Name: step.Job, Version: step.PayloadVersion},
			Data: step.Data, Options: queue.Options{MaxAttempts: 1},
		})
	}
	switch queueDriver() {
	case "database":
		ids, err := work.Batch(ctx, requests)
		if len(ids) != 0 {
			wakeNotesQueueWorkers(ctx, queue.ProducerReceipt{ID: ids[0], Queue: notes.SummaryBatchQueue, Job: notes.SummaryJob()})
		}
		return ids, err
	case "redis":
		transport, openErr := openOperatorRedis(ctx, factory)
		if openErr != nil {
			return nil, openErr
		}
		defer func() { err = errors.Join(err, transport.Close()) }()
		broker, supported := transport.(summaryBatchBroker)
		if !supported {
			return nil, errors.New("the Redis adapter does not support summary batches")
		}
		return broker.DispatchBatch(ctx, requests, work)
	default:
		return nil, fmt.Errorf("unsupported queue driver %q", queueDriver())
	}
}

// dispatchSummaryChain uses the same attempt policy for MariaDB and Redis.
func dispatchSummaryChain(ctx context.Context, work *queue.Queue, factory RedisPreviewFactory, steps []queue.ChainStep) (delivery string, err error) {
	const attempts = 1
	switch queueDriver() {
	case "database":
		id, err := work.Chain(ctx, notes.SummaryChainQueue, steps, queue.Options{MaxAttempts: attempts})
		if err == nil {
			wakeNotesQueueWorkers(ctx, queue.ProducerReceipt{ID: id, Queue: notes.SummaryChainQueue, Job: notes.SummaryJob()})
		}
		return id, err
	case "redis":
		transport, openErr := openOperatorRedis(ctx, factory)
		if openErr != nil {
			return "", openErr
		}
		defer func() { err = errors.Join(err, transport.Close()) }()
		broker, supported := transport.(summaryChainBroker)
		if !supported {
			return "", errors.New("the Redis adapter does not support summary chains")
		}
		return broker.DispatchChain(ctx, notes.SummaryChainQueue, steps, attempts)
	default:
		return "", fmt.Errorf("unsupported queue driver %q", queueDriver())
	}
}
