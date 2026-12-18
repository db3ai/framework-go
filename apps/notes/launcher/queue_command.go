package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/flows"
	"github.com/db3ai/framework-go/queue"
)

// runQueueCommand executes a Notes queue operation without opening an HTTP listener or provider.
func runQueueCommand(args []string, redis RedisPreviewFactory) (runErr error) {
	if len(args) > 0 && args[0] == "queue:make-job" {
		return queue.MakeJobCommand(".", args[1:], os.Stdout)
	}
	if len(args) > 0 && args[0] == "queue:failed" {
		return runQueueFailures(args[1:], redis)
	}
	if len(args) > 0 && args[0] == "queue:prune-runs" {
		return pruneNotesJobRuns(args[1:])
	}
	if len(args) > 0 && args[0] == "queue:cancel-delivery" {
		return cancelNotesDelivery(args[1:], redis)
	}
	if len(args) > 0 && (args[0] == "queue:chain-summary" || args[0] == "queue:batch-summary") {
		return runSummarySubmission(args[0], args[1:], redis)
	}
	if len(args) > 0 && args[0] == "queue:record-summary" {
		if len(args) == 2 && (args[1] == "--help" || args[1] == "-h") {
			_, err := fmt.Fprintln(os.Stdout, "queue:record-summary  Queue a Notes summary with retained progress and diagnostics.")
			return err
		}
		if len(args) != 1 {
			return errors.New("queue:record-summary takes no arguments")
		}
		return runSchedulerCommand(args, redis)
	}
	command, err := queue.ParseProducerCommand(args)
	if err != nil {
		return err
	}
	if command.ShowsHelp() {
		_, err := fmt.Fprintln(os.Stdout, queue.ProducerHelp)
		return err
	}
	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, 15*time.Second)
	defer cancel()
	backend := queueDriver()
	switch backend {
	case "redis":
		return runRedisQueueCommand(ctx, command, redis)
	case "database":
		return runDatabaseQueueCommand(ctx, command)
	default:
		return fmt.Errorf("unsupported queue driver %q", backend)
	}
}

// cancelNotesDelivery settles an authorized waiting receipt on the selected transport.
func cancelNotesDelivery(args []string, factory RedisPreviewFactory) error {
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		_, err := fmt.Fprintln(os.Stdout, "queue:cancel-delivery DELIVERY_ID  Cancel a waiting delivery and retain its recorded outcome.")
		return err
	}
	if len(args) != 1 || strings.TrimSpace(args[0]) == "" || strings.HasPrefix(args[0], "-") {
		return errors.New("queue:cancel-delivery requires a delivery ID")
	}
	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, 15*time.Second)
	defer cancel()
	return withNotesQueue(ctx, true, func(work *queue.Queue, _ *apps.Runtime) (runErr error) {
		var cancelled bool
		var err error
		switch backend := queueDriver(); backend {
		case "database":
			cancelled, err = work.Cancel(ctx, "", args[0])
		case "redis":
			driver, openErr := openOperatorRedis(ctx, factory)
			if openErr != nil {
				return openErr
			}
			defer func() { runErr = errors.Join(runErr, driver.Close()) }()
			canceller, supported := driver.(interface {
				CancelDelivery(context.Context, string, *queue.Queue) (bool, error)
			})
			if !supported {
				return errors.New("the Redis queue adapter does not expose delivery cancellation")
			}
			cancelled, err = canceller.CancelDelivery(ctx, args[0], work)
		default:
			return fmt.Errorf("unsupported queue driver %q", backend)
		}
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(map[string]bool{"cancelled": cancelled})
	})
}

// pruneNotesJobRuns uses the Notes database for one retention pass under the default windows.
func pruneNotesJobRuns(args []string) error {
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		_, err := fmt.Fprintln(os.Stdout, "queue:prune-runs  Remove expired job runs and their diagnostic history.")
		return err
	}
	if len(args) != 0 {
		return errors.New("queue:prune-runs takes no arguments")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	pool, closeDatabase, err := openDatabase()
	if err != nil {
		return err
	}
	defer closeDatabase()
	if err := migrations.Check(ctx, pool, queue.JobRunHistoryMigrations()); err != nil {
		return err
	}
	deleted, err := queue.PruneJobRuns(ctx, pool, queue.DefaultJobRunRetention(), time.Now())
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]int64{"deleted": deleted})
}

// runDatabaseQueueCommand records work under the installed SQL catalogue's normal admission fence.
func runDatabaseQueueCommand(ctx context.Context, command queue.ProducerCommand) error {
	return withNotesQueue(ctx, command.DispatchName() == notes.RecordedSummaryJob().Name,
		func(work *queue.Queue, runtime *apps.Runtime) error {
			jobs := notes.DurableQueueJobs(runtime)
			if command.IsRetry() && os.Getenv("DB3_NOTES_WORKFLOW_WEBHOOKS") == "1" {
				jobs = append(jobs, flows.ScheduledStartJob())
			}
			receipt, err := command.Execute(ctx, work, jobs, os.Getenv("QUEUE_NAME"))
			if err != nil {
				return err
			}
			wakeNotesQueueWorkers(ctx, receipt)
			_, err = fmt.Fprintln(os.Stdout, receipt)
			return err
		})
}

// wakeNotesQueueWorkers signals the configured relay after the queue receipt has committed.
func wakeNotesQueueWorkers(ctx context.Context, receipt queue.ProducerReceipt) {
	if err := notes.WakeQueueWorkers(ctx, receipt, strings.TrimSpace(os.Getenv("DB3_NOTES_REALTIME_URL")), strings.TrimSpace(os.Getenv("DB3_NOTES_REALTIME_TOKEN"))); err != nil {
		log.Print("Notes work is queued. Worker relay notification was unavailable.")
	}
}

// withNotesQueue admits the installed producer catalogue with its required schema.
func withNotesQueue(ctx context.Context, recorded bool, use func(*queue.Queue, *apps.Runtime) error) (runErr error) {
	pool, closeDatabase, err := openDatabase()
	if err != nil {
		return err
	}
	defer closeDatabase()
	manager, err := apps.New(pool, notes.AppCatalogue()...)
	if err != nil {
		return err
	}
	runtime, err := manager.StartRuntime(ctx)
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, closeRuntime(runtime)) }()
	sets := []migrations.Set{queue.Migrations()}
	if recorded {
		sets = append(sets, queue.JobRunHistoryMigrations())
	}
	if err := migrations.Check(ctx, pool, sets...); err != nil {
		return err
	}
	work, err := runtime.Queue()
	if err != nil {
		return err
	}
	return use(work, runtime)
}

// queueDriver resolves the operator's default transport for producer and worker commands.
func queueDriver() string {
	return defaultEnvironment("QUEUE_DRIVER", defaultEnvironment("QUEUE_CONNECTION", "database"))
}

// openOperatorRedis shares the same Redis namespace selection for producers and workers.
func openOperatorRedis(ctx context.Context, factory RedisPreviewFactory) (notes.PreviewQueue, error) {
	if factory == nil {
		return nil, errors.New("this Notes executable was built without the Redis queue adapter")
	}
	endpoint := defaultEnvironment("QUEUE_REDIS_URL", defaultEnvironment("REDIS_URL", defaultEnvironment("DB3_NOTES_QUEUE_URL", "redis://127.0.0.1:6379")))
	prefix := defaultEnvironment("QUEUE_REDIS_PREFIX", defaultEnvironment("DB3_NOTES_QUEUE_PREFIX", "platform:queue"))
	return factory(ctx, endpoint, prefix)
}

// runRedisQueueCommand uses the separately linked Redis adapter and the configured queue namespace.
func runRedisQueueCommand(ctx context.Context, command queue.ProducerCommand, factory RedisPreviewFactory) (runErr error) {
	work, err := openOperatorRedis(ctx, factory)
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, work.Close()) }()
	backend, supported := work.(queue.ProducerBackend)
	if !supported {
		return errors.New("the Redis queue adapter does not expose producer commands")
	}
	job := notes.RecordedSummaryJob()
	if command.DispatchName() == job.Name {
		return withNotesQueue(ctx, true, func(runs *queue.Queue, _ *apps.Runtime) error {
			if !runs.Records(job) {
				return errors.New("the recorded summary job is not declared by an active app")
			}
			return submitRedisQueueCommand(ctx, command, retainedProducer{ProducerBackend: backend, runs: runs, job: job})
		})
	}
	return submitRedisQueueCommand(ctx, command, backend)
}

// submitRedisQueueCommand prints the receipt using the chosen Redis producer.
func submitRedisQueueCommand(ctx context.Context, command queue.ProducerCommand, backend queue.ProducerBackend) error {
	receipt, err := command.ExecuteWithBackend(ctx, backend, os.Getenv("QUEUE_NAME"))
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(os.Stdout, receipt)
	return err
}

// retainedProducer binds the admitted history store to the optional broker's console API.
type retainedProducer struct {
	queue.ProducerBackend
	runs *queue.Queue
	job  queue.JobType
}

// DispatchFromConsole publishes the same versioned job after saving its trusted input.
func (producer retainedProducer) DispatchFromConsole(ctx context.Context, lane, _ string, data json.RawMessage, options queue.RetryOptions) (string, error) {
	return producer.runs.DispatchTo(ctx, producer.job, data, func(ctx context.Context, job string, payload json.RawMessage) (string, error) {
		return producer.ProducerBackend.DispatchFromConsole(ctx, lane, job, payload, options)
	})
}
