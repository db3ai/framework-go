package notes

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"time"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/flows"
	"github.com/db3ai/framework-go/notifications"
	"github.com/db3ai/framework-go/queue"
)

// WorkSQL runs selected Notes pools over the installed MariaDB handlers.
func (app *HTTP) WorkSQL(ctx context.Context, command queue.WorkerCommand, env map[string]string, output io.Writer) error {
	background, err := app.backgroundWork()
	if err != nil {
		return err
	}
	return app.workSQL(ctx, command, background, env, output)
}

// FeatureWorker prepares the default MariaDB pool when an installed feature contributes a job.
// The host starts it with the same process admission and relay as its other workers.
func (app *HTTP) FeatureWorker(env map[string]string, output io.Writer) (func(context.Context) error, error) {
	background, err := app.backgroundWork()
	if err != nil || len(background.Handlers) == 0 {
		return nil, err
	}
	command := queue.WorkerCommand{
		Pools: []queue.WorkerPool{{Queues: []string{"default"}}},
		Name:  "notes-features",
	}
	return func(ctx context.Context) error {
		return app.workSQL(ctx, command, background, env, output)
	}, nil
}

// backgroundWork uses the installed app generation when Notes serves a configured runtime.
func (app *HTTP) backgroundWork() (apps.BackgroundWork, error) {
	if app.runtime != nil {
		return app.runtime.BackgroundWork()
	}
	work, err := queue.New(app.pool)
	return apps.BackgroundWork{Queue: work}, err
}

// workSQL combines the admitted feature bindings with the host's existing services.
func (app *HTTP) workSQL(ctx context.Context, command queue.WorkerCommand, background apps.BackgroundWork, env map[string]string, output io.Writer) error {
	if len(command.Pools) == 0 || command.Once && len(command.Pools) != 1 {
		return errors.New("a one-shot worker requires one selected pool")
	}
	handlers, recoveries := app.sqlHandlers(env, output)
	handlers[databaseBackupJob] = databaseBackupWorker(background.Queue, env)
	for job, handler := range background.Handlers {
		if _, exists := handlers[job]; exists {
			return fmt.Errorf("app handler for %q version %d conflicts with a Notes worker", job.Name, job.Version)
		}
		handlers[job] = handler
	}
	logger := log.New(output, "", 0)
	workers := make([]*queue.PoolWorker, 0, len(command.Pools))
	for _, pool := range command.Pools {
		worker, err := queue.NewPoolWorker(background.Queue, pool, handlers, recoveries)
		if err != nil {
			return err
		}
		worker = worker.WithName(command.Name)
		if command.Verbose {
			worker = worker.WithTickObserver(func(count int) {
				logger.Printf("[queue] Worker reached the per-tick limit of %d deliveries.", count)
			})
		}
		workers = append(workers, worker)
	}
	// Reports the persisted state without serializing any job data to the console.
	observe := func(job queue.Job) {
		if job.State == "succeeded" {
			logger.Printf("[queue] Processed %s#%s on %q.", job.Name, job.ID, job.Queue)
		} else {
			logger.Printf("[queue] %s#%s on %q: %s.", job.Name, job.ID, job.Queue, job.State)
		}
	}
	if command.Once {
		job, err := workers[0].WorkOnce(ctx)
		if err != nil || ctx.Err() != nil {
			return err
		}
		if job == nil {
			logger.Printf("[queue] No jobs available on %q.", command.Pools[0].Label())
		} else {
			observe(*job)
		}
		return nil
	}
	if err := app.keepSQLSchedules(ctx, background, handlers); err != nil {
		return err
	}
	if !command.Verbose {
		observe = nil
	}
	wake := &queue.WorkSignal{}
	return withWorkerControl(ctx, app.workerControl, app.observeSQLWork(wake, logger), func(ctx context.Context) error {
		stop, cancel := context.WithCancel(ctx)
		defer cancel()
		results := make(chan error, len(workers))
		for index, worker := range workers {
			pool := command.Pools[index]
			logger.Printf("[queue] Worker started for %q (worker %q, interval %dms, max %d jobs/tick).", pool.Label(), command.Name, pool.Interval.Milliseconds(), pool.MaxJobsPerTick)
			go func() { results <- worker.Run(stop, wake, observe) }()
		}
		var result error
		for range workers {
			result = errors.Join(result, <-results)
			cancel()
		}
		return result
	})
}

// sqlHandlers binds installed Notes services to their original lease and recovery paths.
func (app *HTTP) sqlHandlers(env map[string]string, output io.Writer) (map[queue.JobType]queue.LeaseHandler, map[string]queue.QueueRecovery) {
	handlers := make(map[queue.JobType]queue.LeaseHandler)
	recoveries := make(map[string]queue.QueueRecovery)
	if app.agent != nil {
		handlers[ai.QueuedTurnJob()] = app.queuedAI.LeaseHandler()
		recoveries[noteAssistantQueue] = app.queuedAI.ExpiredRecovery()
	}
	if app.webhooks != nil {
		worker := app.webhooks.LeaseHandler(env)
		handlers[flows.DurableStepJob()] = worker
		handlers[flows.ScheduledStartJob()] = worker
		recoveries[notesWorkflowQueue] = app.webhooks.ExpiredRecovery(env)
	}
	if app.notifications != nil {
		handlers[notifications.FollowUpJob()] = app.notifications.LeaseHandler()
	}
	if app.recovery != nil {
		handlers[queue.JobType{Name: recoveryJob, Version: recoveryJobVersion}] = app.recoveryWorker().LeaseHandler()
	}
	if app.workspaceSummary != nil {
		handlers[summaryJob] = app.workspaceSummary.leaseHandler(output)
		handlers[recordedSummaryJob] = app.workspaceSummary.leaseHandler(output)
	}
	return handlers, recoveries
}

// keepSQLSchedules restores the next durable occurrences for the admitted features and host flows.
func (app *HTTP) keepSQLSchedules(ctx context.Context, background apps.BackgroundWork, handlers map[queue.JobType]queue.LeaseHandler) error {
	if background.Scheduler != nil && len(background.Scheduler.Definitions()) > 0 {
		_, err := background.Scheduler.KeepJobs(ctx, func(job queue.JobType) bool {
			_, installed := handlers[job]
			return installed
		})
		if err != nil {
			return err
		}
	} else if app.workspaceSummary != nil {
		if _, err := app.workspaceSummary.Keep(ctx); err != nil {
			return err
		}
	}
	if app.webhooks != nil {
		if _, err := app.webhooks.KeepSchedules(ctx); err != nil {
			return err
		}
	}
	return nil
}

// observeSQLWork reconciles missed work on connection and propagates committed notices.
func (app *HTTP) observeSQLWork(wake *queue.WorkSignal, logger *log.Logger) func(context.Context, string, bool) bool {
	return func(ctx context.Context, notice string, first bool) bool {
		switch notice {
		case notesStopChanged:
			if app.agent != nil {
				read, cancel := context.WithTimeout(ctx, 3*time.Second)
				defer cancel()
				if app.conversations.ReconcileStops(read) != nil {
					return false
				}
			}
		case notesQueueReady, notesSummaryReady, notesWorkReady:
		default:
			return false
		}
		wake.Notify()
		if first {
			logger.Print("Notes MariaDB queue relay ready.")
		}
		return true
	}
}
