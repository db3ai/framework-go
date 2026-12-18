package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/flows"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

// runSchedulerCommand uses the Notes catalogue without starting the web or worker roles.
func runSchedulerCommand(args []string, redis RedisPreviewFactory) (runErr error) {
	if args[0] == "scheduler:keep" && len(args) != 1 {
		return errors.New("scheduler:keep takes no arguments")
	}
	pool, closeDatabase, err := openDatabase()
	if err != nil {
		return err
	}
	defer closeDatabase()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	manager, err := apps.New(pool, notes.AppCatalogue()...)
	if err != nil {
		return err
	}
	runtime, err := manager.StartRuntime(ctx)
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, closeRuntime(runtime)) }()
	if args[0] != "queue:record-summary" {
		if err := migrations.Check(ctx, pool, queue.Migrations(), scheduler.Migrations()); err != nil {
			return err
		}
		background, err := runtime.BackgroundWork()
		if err != nil {
			return err
		}
		service := background.Scheduler.WithManualWake(func(ctx context.Context, occurrence scheduler.Occurrence) {
			job := queue.JobType{Name: occurrence.JobName}
			if job.Name == notes.SummaryJob().Name {
				job = notes.SummaryJob()
			}
			wakeNotesQueueWorkers(ctx, queue.ProducerReceipt{ID: occurrence.JobID, Job: job, Queue: occurrence.Queue})
		})
		var path string
		if os.Getenv("DB3_NOTES_WORKFLOW_WEBHOOKS") == "1" {
			path = os.Getenv("DB3_NOTES_FLOW_FILE")
			if path == "" {
				return errors.New("durable workflow triggers require DB3_NOTES_FLOW_FILE")
			}
			if err := migrations.Check(ctx, pool, flows.Migrations()); err != nil {
				return err
			}
		}
		workflows, err := notes.WorkflowScheduler(ctx, pool, path)
		if err != nil {
			return err
		}
		workflows = workflows.WithWorkSignal(func(ctx context.Context) {
			wakeNotesQueueWorkers(ctx, queue.ProducerReceipt{Job: flows.ScheduledStartJob()})
		})
		if args[0] == "scheduler:keep" {
			if _, err := service.Keep(ctx); err != nil {
				return err
			}
			if _, err := workflows.KeepSchedules(ctx); err != nil {
				return err
			}
			_, err := fmt.Fprintln(os.Stdout, "[scheduler] Reconciled scheduled work.")
			return err
		}
		return scheduler.RunCommand(ctx, args, os.Stdout, service, workflows)
	}

	summary := notes.RunningWorkspaceSummary(runtime)
	if summary == nil {
		return fmt.Errorf("%w: install or enable the workspace-summary app", apps.ErrNotEnabled)
	}
	if err := migrations.Check(ctx, pool, queue.Migrations(), scheduler.Migrations()); err != nil {
		return err
	}
	broker := queueDriver() == "redis"
	if target := strings.TrimSpace(os.Getenv("DB3_NOTES_REALTIME_URL")); !broker && target != "" {
		summary, err = summary.WithWorkerRelay(target, strings.TrimSpace(os.Getenv("DB3_NOTES_REALTIME_TOKEN")))
		if err != nil {
			return err
		}
	}
	if err := migrations.Check(ctx, pool, queue.JobRunHistoryMigrations()); err != nil {
		return err
	}
	var publish notes.RecordedSummaryPublisher
	if broker {
		previews, err := openOperatorRedis(ctx, redis)
		if err != nil {
			return err
		}
		defer func() { runErr = errors.Join(runErr, previews.Close()) }()
		transport, supported := previews.(recordedSummaryTransport)
		if !supported {
			return errors.New("the Redis queue adapter does not support recorded summaries")
		}
		publish = transport.PublishRecordedSummary
	}
	receipt, err := summary.EnqueueRecordedSummary(ctx, publish)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(receipt)
}

// recordedSummaryTransport is provided by the optional Redis Notes launcher.
type recordedSummaryTransport interface {
	PublishRecordedSummary(context.Context, *queue.Queue, string, string, string) (string, error)
}
