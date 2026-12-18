package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/queue"
)

const failedQueueHelp = "queue:failed [--limit=COUNT]  List recent terminal queue failures as JSON."

// runQueueFailures reads from the selected transport without waking a worker.
func runQueueFailures(args []string, factory RedisPreviewFactory) error {
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		_, err := fmt.Fprintln(os.Stdout, failedQueueHelp)
		return err
	}
	limit, err := queueFailureLimit(args)
	if err != nil {
		return err
	}
	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, 15*time.Second)
	defer cancel()
	var summaries []queue.FailureSummary
	switch backend := queueDriver(); backend {
	case "database":
		err = withNotesQueue(ctx, false, func(work *queue.Queue, _ *apps.Runtime) (readErr error) {
			summaries, readErr = work.FailureSummaries(ctx, limit)
			return readErr
		})
	case "redis":
		summaries, err = redisQueueFailures(ctx, factory, limit)
	default:
		return fmt.Errorf("unsupported queue driver %q", backend)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(summaries)
}

// queueFailureLimit accepts the shared limit option before connecting to a store.
func queueFailureLimit(args []string) (int, error) {
	var raw string
	switch {
	case len(args) == 0:
		return 100, nil
	case len(args) == 1 && strings.HasPrefix(args[0], "--limit="):
		raw = strings.TrimPrefix(args[0], "--limit=")
	case len(args) == 2 && args[0] == "--limit":
		raw = args[1]
	default:
		return 0, errors.New("queue:failed accepts only --limit with an integer from 1 through 500")
	}
	limit, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || limit < 1 || limit > 500 {
		return 0, errors.New("--limit must be an integer from 1 through 500")
	}
	return limit, nil
}

// redisQueueFailures keeps Redis-only operator commands independent of the Notes database.
func redisQueueFailures(ctx context.Context, factory RedisPreviewFactory, limit int) (summaries []queue.FailureSummary, runErr error) {
	transport, err := openOperatorRedis(ctx, factory)
	if err != nil {
		return nil, err
	}
	defer func() { runErr = errors.Join(runErr, transport.Close()) }()
	reader, supported := transport.(interface {
		FailureSummaries(context.Context, int) ([]queue.FailureSummary, error)
	})
	if !supported {
		return nil, errors.New("the Redis queue adapter does not expose failure summaries")
	}
	return reader.FailureSummaries(ctx, limit)
}
