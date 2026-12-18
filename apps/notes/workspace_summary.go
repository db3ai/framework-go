package notes

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"sync"
	"time"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
	"github.com/db3ai/framework-go/websocket"
)

const summaryQueue = "notes-scheduled"

// SummaryChainQueue isolates the operator's chained summary from recurring deliveries.
const SummaryChainQueue = "notes-summary-chain"

// SummaryBatchQueue isolates independent summary submissions from scheduled work.
const SummaryBatchQueue = "notes-summary-batch"

// SummaryAppID identifies the optional installed Notes summary.
const SummaryAppID = "workspace-summary"

var summaryJob = queue.JobType{Name: "demo.refresh-workspace-summary", Version: 1}
var recordedSummaryJob = queue.JobType{Name: "demo.record-workspace-summary", Version: 1}

// SummaryJob returns the ordinary count's versioned contract shared by both transports.
func SummaryJob() queue.JobType { return summaryJob }

// SummarySubmissions describes a count check and a separate workspace summary.
func SummarySubmissions(expected uint64) []queue.ChainStep {
	return []queue.ChainStep{
		{Job: summaryJob.Name, PayloadVersion: summaryJob.Version, Data: json.RawMessage(fmt.Sprintf(`{"expectedCount":%d}`, expected))},
		{Job: summaryJob.Name, PayloadVersion: summaryJob.Version, Data: json.RawMessage(`{}`)},
	}
}

// RecordedSummaryJob returns the installed job identity for the retained operator summary.
func RecordedSummaryJob() queue.JobType { return recordedSummaryJob }

// WorkspaceSummaryApp declares the installed feature's schema and durable handler contract.
func WorkspaceSummaryApp() apps.Definition {
	return apps.Definition{
		Manifest:   apps.Manifest{ID: SummaryAppID, Name: "Notes workspace summary", Version: "1.1.1", APIVersion: 1},
		Migrations: []migrations.Set{scheduler.Migrations()},
		Jobs:       []queue.JobType{summaryJob, recordedSummaryJob},
		RecordedJobs: map[queue.JobType]queue.RecordedJobFactory{
			recordedSummaryJob: prepareRecordedSummary,
		},
		Schedules: []scheduler.Definition{workspaceSummarySchedule()},
		Start: func(_ context.Context, startup *apps.StartContext) error {
			work, err := startup.Queue()
			if err != nil {
				return err
			}
			summary, err := workspaceSummaryWithQueue(work)
			if err != nil {
				return err
			}
			startup.Service = summary
			return nil
		},
	}
}

// prepareRecordedSummary limits this trusted operator command to its own workspace.
func prepareRecordedSummary(_ context.Context, data json.RawMessage) (queue.NewJobRun, error) {
	var args struct {
		TenantID string         `json:"tenantId"`
		Input    map[string]any `json:"input"`
	}
	if err := json.Unmarshal(data, &args); err != nil {
		return queue.NewJobRun{}, err
	}
	if args.TenantID != "notes-workspace" {
		return queue.NewJobRun{}, errors.New("a recorded Notes summary requires the Notes workspace")
	}
	return queue.NewJobRun{TenantID: args.TenantID, Input: args.Input}, nil
}

// RunningWorkspaceSummary returns the service published by the admitted Notes feature.
func RunningWorkspaceSummary(runtime *apps.Runtime) *WorkspaceSummary {
	service, _ := runtime.Service(SummaryAppID)
	summary, _ := service.(*WorkspaceSummary)
	return summary
}

// workspaceSummarySchedule defines both the compiled release contract and its actual runtime schedule.
func workspaceSummarySchedule() scheduler.Definition {
	return scheduler.Definition{
		Name: "demo.workspace-summary", Job: summaryJob, Cadence: scheduler.Hourly(), Queue: summaryQueue,
	}
}

// WorkspaceSummary counts saved notes for the operator's scheduled status log.
type WorkspaceSummary struct {
	*scheduler.Scheduler
	pool       *sql.DB
	wake       chan struct{}
	relayReady func()
	notify     func(context.Context)
}

// NewWorkspaceSummary shares one definition between the Notes console and worker.
func NewWorkspaceSummary(pool *sql.DB) (*WorkspaceSummary, error) {
	work, err := queue.New(pool)
	if err != nil {
		return nil, err
	}
	return workspaceSummaryWithQueue(work)
}

// workspaceSummaryWithQueue reuses the installed producer in the operator and worker roles.
func workspaceSummaryWithQueue(work *queue.Queue) (*WorkspaceSummary, error) {
	service, err := scheduler.NewWithQueue(work, workspaceSummarySchedule())
	if err != nil {
		return nil, err
	}
	summary := &WorkspaceSummary{
		pool: work.Database(), wake: make(chan struct{}, 1),
		relayReady: sync.OnceFunc(func() { log.Print("Notes workspace summary relay ready.") }),
	}
	summary.notify = func(context.Context) { summary.signal() }
	summary.Scheduler = service.WithManualWake(func(ctx context.Context, _ scheduler.Occurrence) { summary.notify(ctx) })
	return summary, nil
}

// WithWorkspaceSummary registers the local worker with the same app that owns relay delivery.
func (app *HTTP) WithWorkspaceSummary(summary *WorkspaceSummary) *HTTP {
	configured := *app
	configured.workspaceSummary = summary
	return &configured
}

// WithWorkerRelay additionally notifies workers in other processes after a manual run commits.
// Failure to contact the relay leaves the original queue receipt valid and available.
func (summary *WorkspaceSummary) WithWorkerRelay(target, token string) (*WorkspaceSummary, error) {
	control, err := summaryRelay(target, token)
	if err != nil {
		return nil, err
	}
	configured := *summary
	configured.notify = func(ctx context.Context) {
		configured.signal()
		if err := notifySummaryRelay(ctx, control); err != nil {
			log.Print("Notes workspace summary is queued. Worker relay notification was unavailable.")
		}
	}
	configured.Scheduler = summary.WithManualWake(func(ctx context.Context, _ scheduler.Occurrence) { configured.notify(ctx) })
	return &configured, nil
}

// RecordedSummaryReceipt identifies the durable history and its queue delivery.
type RecordedSummaryReceipt struct {
	RunID      string `json:"runId"`
	DeliveryID string `json:"deliveryId"`
}

// RecordedSummaryPublisher submits a saved run through an optional broker.
type RecordedSummaryPublisher func(context.Context, *queue.Queue, string, string, string) (string, error)

// EnqueueRecordedSummary records a workspace-wide count for the trusted operator.
func (summary *WorkspaceSummary) EnqueueRecordedSummary(ctx context.Context, publish RecordedSummaryPublisher) (RecordedSummaryReceipt, error) {
	const tenant = "notes-workspace"
	work := summary.Worker(nil, time.Minute, time.Second).Queue
	run, err := work.CreateJobRun(ctx, queue.NewJobRun{JobType: recordedSummaryJob.Name, TenantID: tenant})
	if err != nil {
		return RecordedSummaryReceipt{}, err
	}
	var delivery string
	if publish != nil {
		delivery, err = publish(ctx, work, tenant, run, summaryQueue)
	} else {
		delivery, err = work.EnqueueJobRun(ctx, tenant, run, summaryQueue, recordedSummaryJob.Version, queue.Options{})
		if err == nil {
			summary.notify(ctx)
		}
	}
	if err != nil {
		return RecordedSummaryReceipt{}, err
	}
	return RecordedSummaryReceipt{RunID: run, DeliveryID: delivery}, nil
}

// RecordedSummaryWorker exposes the installed summary for the optional broker worker.
func (summary *WorkspaceSummary) RecordedSummaryWorker() (*queue.Queue, string, queue.RecordedHandler) {
	work := summary.Worker(nil, time.Minute, time.Second).Queue
	return work, recordedSummaryJob.Name, func(ctx context.Context, run *queue.JobRunExecution) error {
		count, err := noteModel.Query(summary.pool).Count(ctx)
		if err != nil {
			return err
		}
		return recordSummaryCount(ctx, run, count)
	}
}

// CountForDispatch applies the operator's optional expectation to the current Notes model.
func (summary *WorkspaceSummary) CountForDispatch(ctx context.Context, data json.RawMessage) (int64, error) {
	var input struct {
		ExpectedCount *int64 `json:"expectedCount"`
	}
	if err := json.Unmarshal(data, &input); err != nil {
		return 0, &queue.TerminalError{Reason: "Invalid workspace summary input."}
	}
	count, err := noteModel.Query(summary.pool).Count(ctx)
	if err != nil {
		return 0, err
	}
	if input.ExpectedCount != nil && count != *input.ExpectedCount {
		return 0, &queue.TerminalError{Reason: fmt.Sprintf("Expected %d saved notes. Found %d.", *input.ExpectedCount, count)}
	}
	return count, nil
}

// recordSummaryCount stores the same evidence for both workspace-summary workers.
func recordSummaryCount(ctx context.Context, run *queue.JobRunExecution, count int64) error {
	if err := run.Checkpoint(ctx, func(progress *queue.JobRunProgress) {
		total := 1
		progress.Completed, progress.Total = 1, &total
		progress.Result = map[string]any{"noteCount": count}
	}); err != nil {
		return err
	}
	return run.Log(ctx, queue.JobRunInfo, "Counted saved notes", map[string]any{"noteCount": count})
}

// WakeSummaryWorkers signals the configured Notes relay after a console summary commits.
// The receipt is durable independently of the wakeup acknowledgement.
func WakeSummaryWorkers(ctx context.Context, receipt queue.ProducerReceipt, target, token string) error {
	if receipt.Job != summaryJob || receipt.Queue != summaryQueue || target == "" {
		return nil
	}
	control, err := summaryRelay(target, token)
	if err != nil {
		return err
	}
	return notifySummaryRelay(ctx, control)
}

// WakeQueueWorkers broadcasts a committed operator delivery to idle Notes pools.
func WakeQueueWorkers(ctx context.Context, receipt queue.ProducerReceipt, target, token string) error {
	if target == "" {
		return nil
	}
	if receipt.Job == summaryJob && receipt.Queue == summaryQueue {
		return WakeSummaryWorkers(ctx, receipt, target, token)
	}
	control, err := summaryRelay(target, token)
	if err != nil {
		return err
	}
	deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	return control.notify(deadline, notesWorkReady, notesWorkSignalled)
}

// summaryRelay validates the configured worker relay before opening its private control socket.
func summaryRelay(target, token string) (*conversationControl, error) {
	if _, err := websocket.NewPublisher(target, token); err != nil {
		return nil, err
	}
	return newConversationControl(target, token)
}

// notifySummaryRelay bounds post-commit notification even after the producer's caller disconnects.
func notifySummaryRelay(ctx context.Context, control *conversationControl) error {
	deadline, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	return control.notifySummary(deadline)
}

// RunWorkspaceSummary attaches the Notes worker to the configured relay and its committed work.
func (app *HTTP) RunWorkspaceSummary(ctx context.Context, summary *WorkspaceSummary, output io.Writer) error {
	return withWorkerControl(ctx, app.workerControl, func(_ context.Context, notice string, first bool) bool {
		return summary.observeWake(notice, first)
	}, func(ctx context.Context) error { return summary.Work(ctx, output) })
}

// observeWake reconciles once after each reconnect and reacts to summary-specific notices.
func (summary *WorkspaceSummary) observeWake(notice string, first bool) bool {
	switch notice {
	case notesStopChanged, notesQueueReady, notesSummaryReady, notesWorkReady:
		if first {
			summary.relayReady()
		}
		if first || notice == notesSummaryReady {
			summary.signal()
		}
		return true
	default:
		return false
	}
}

// signal coalesces wakeups while the worker is already checking its durable queue.
func (summary *WorkspaceSummary) signal() {
	select {
	case summary.wake <- struct{}{}:
	default:
	}
}

// Work keeps the next hourly summary scheduled and runs the same job for manual receipts.
// Writes go to the trusted worker output and contain only the aggregate.
func (summary *WorkspaceSummary) Work(ctx context.Context, output io.Writer) error {
	if _, err := summary.Keep(ctx); err != nil {
		return err
	}
	work, process := summary.worker(output)
	return work.WorkLocal(ctx, summaryQueue, summary.wake, func(ctx context.Context) (bool, error) {
		processed, err := process(ctx, nil)
		if processed {
			// Handler failures already have a durable outcome and retry deadline.
			return true, nil
		}
		return false, err
	})
}

// WorkOnce settles one due summary through the normal scheduler claim.
func (summary *WorkspaceSummary) WorkOnce(ctx context.Context, output io.Writer) error {
	_, process := summary.worker(output)
	_, err := process(ctx, nil)
	return err
}

// worker binds one sequential consumer to the Notes model and logs its count after completion commits.
func (summary *WorkspaceSummary) worker(output io.Writer) (*queue.Queue, func(context.Context, *queue.Lease) (bool, error)) {
	var count int64
	worker := summary.Worker(map[queue.JobType]queue.Handler{
		summaryJob: func(ctx context.Context, job queue.Job) error {
			var err error
			count, err = summary.CountForDispatch(ctx, job.Payload)
			return err
		},
	}, time.Minute, time.Second)
	worker.RecordedHandlers = map[queue.JobType]queue.RecordedHandler{
		recordedSummaryJob: func(ctx context.Context, run *queue.JobRunExecution) error {
			var err error
			count, err = noteModel.Query(summary.pool).Count(ctx)
			if err != nil {
				return err
			}
			return recordSummaryCount(ctx, run, count)
		},
	}
	return worker.Queue, func(ctx context.Context, lease *queue.Lease) (bool, error) {
		var processed bool
		var err error
		if lease == nil {
			processed, err = worker.ProcessOne(ctx, summaryQueue)
		} else {
			processed, err = worker.ProcessClaimed(ctx, *lease)
		}
		if processed && err == nil {
			_, err = fmt.Fprintf(output, "Notes workspace summary: %d saved notes\n", count)
		}
		return processed, err
	}
}

// leaseHandler retains the scheduling hook and allocates a separate count per delivery.
func (summary *WorkspaceSummary) leaseHandler(output io.Writer) queue.LeaseHandler {
	return queue.LeaseHandler{LeaseFor: time.Minute, Handle: func(ctx context.Context, lease queue.Lease) (bool, error) {
		_, process := summary.worker(output)
		return process(ctx, &lease)
	}}
}
