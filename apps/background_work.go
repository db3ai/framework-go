package apps

import (
	"context"
	"database/sql"
	"time"

	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

// JobContext provides the host database and the owning app's admitted service.
type JobContext struct {
	Database *sql.DB
	Service  any
}

// JobHandler runs a declared payload version using the queue's ordinary or recorded settlement.
// Return an error to apply the stored retry policy. Effects should tolerate redelivery.
type JobHandler struct {
	Run         func(context.Context, JobContext, queue.Job) error
	RunRecorded func(context.Context, JobContext, *queue.JobRunExecution) error
}

// BackgroundWork is the queue, schedule catalogue and lease handlers of one admitted runtime.
// The caller holds runtime admission for the lifetime of its workers.
type BackgroundWork struct {
	Queue     *queue.Queue
	Scheduler *scheduler.Scheduler
	Handlers  map[queue.JobType]queue.LeaseHandler
}

// BackgroundWork binds the installed apps' compiled callbacks and immutable schedule definitions.
// It shares the runtime's configured producer and starts no background activity.
func (runtime *Runtime) BackgroundWork() (BackgroundWork, error) {
	work, err := runtime.Queue()
	if err != nil {
		return BackgroundWork{}, err
	}
	ordinary := make(map[queue.JobType]queue.Handler)
	recorded := make(map[queue.JobType]queue.RecordedHandler)
	var definitions []scheduler.Definition
	scheduled := make(map[queue.JobType]bool)
	for _, installation := range runtime.Installations() {
		feature := runtime.manager.definitions[installation.ID]
		service, _ := runtime.Service(installation.ID)
		application := JobContext{Database: work.Database(), Service: service}
		for job, handler := range feature.jobHandlers {
			if handler.Run != nil {
				ordinary[job] = func(ctx context.Context, delivery queue.Job) error {
					return handler.Run(ctx, application, delivery)
				}
			}
			if handler.RunRecorded != nil {
				recorded[job] = func(ctx context.Context, run *queue.JobRunExecution) error {
					return handler.RunRecorded(ctx, application, run)
				}
			}
		}
		definitions = append(definitions, feature.schedules...)
		for _, definition := range feature.schedules {
			scheduled[definition.Job] = true
		}
	}
	service, err := scheduler.NewWithQueue(work, definitions...)
	if err != nil {
		return BackgroundWork{}, err
	}
	worker := queue.Worker{
		Queue: work, Handlers: ordinary, RecordedHandlers: recorded,
		LeaseFor: time.Minute, RetryAfter: time.Second,
		BeforeHandle: func(ctx context.Context, delivery queue.Job) error {
			if scheduled[queue.JobType{Name: delivery.Name, Version: delivery.Version}] {
				return service.OnClaim(ctx, delivery)
			}
			return nil
		},
	}
	lease := worker.LeaseHandler()
	handlers := make(map[queue.JobType]queue.LeaseHandler, len(ordinary)+len(recorded))
	for job := range ordinary {
		handlers[job] = lease
	}
	for job := range recorded {
		handlers[job] = lease
	}
	return BackgroundWork{Queue: work, Scheduler: service, Handlers: handlers}, nil
}
