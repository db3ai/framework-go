# Durable queue

The MariaDB queue stores versioned job data and gives each worker a fenced
attempt. Use the same queue and handler names in producers and workers. Worker
effects are at least once. Use application idempotency keys when a handler
updates another service.

## Dispatch a job from the console

Call `queue.ParseProducerCommand(args)` to validate the command and arguments.
Then call `command.Execute(ctx, work, jobs, defaultQueue)` with the opened queue
and the app's compiled job declarations. Dispatch selects the newest declared
payload version. The embedded application's process owns operator access and
provides the job catalogue. Keep it aligned with the worker's registrations.

`queue:dispatch JOB [JSON_OBJECT]` defaults to an empty object and the host's
queue. `--queue` overrides the destination. `--delay` accepts seconds up to
seven days. `--tries` accepts an integer from 1 through 100.

## Configure job retries

Set `Options.Backoff` and `Options.RetryFor` when dispatching a job directly or
through `Transaction.Dispatch`. `DefaultRetryBackoff` resolves the four
`QUEUE_RETRY_*` process settings documented in the shared guide. Configuring
one of those settings selects adaptive backoff at acceptance. A job with a
retry window uses the configured default if its producer omits the policy.
Deliveries without an adaptive policy use the handler's fixed retry delay.

`Transaction.Retry` tries to schedule the next ordinary attempt against the
database clock. If the budget or deadline has ended, application code can
settle the final outcome in the same transaction. An explicit `RetryLater`
defers a delivery without consuming a try. `TerminalError` ends delivery
immediately. Apply `queue.Migrations()` before starting updated processes.

[Shared retry contract](../contracts/README.md#configure-job-retries)

## Replay a failed queue job

Use `Queue.FailureSummaries(ctx, limit)` for operator metadata or
`Queue.FailedJobs(ctx, limit)` for full authorized records. Use
`Queue.FailedJob(ctx, queueName, id)` for an exact queue-scoped lookup.
Apply the failure-history migration first. It preserves older failures
with an unknown terminal time.

`queue:retry FAILED_JOB_ID` looks up the terminal failure in the operator's
admitted job catalogue. It keeps the saved payload and its exact version,
with a fresh ID and a reference to the failure. The source queue and attempt
budget apply unless overridden. A replay inherits the saved backoff and accepts
a new retry window through `RetryOptions.RetryFor`. Each successful invocation creates a delivery.
For an application-scoped call, use `Queue.RetryFailed` with the authorized
source queue and ID.

[Notes guide](../README.md#replay-a-failed-queue-job) · [Shared replay contract](../contracts/README.md#replay-a-failed-queue-job)

## Chain queue jobs

Pass ordered `ChainStep` values to `Queue.Chain`. For a dispatch in an
application transaction, pass the later steps in `Options.Chained`. The
worker commits completion and the next delivery together. A terminal
failure preserves the held steps for `RetryFailed`. Apply the queue
migrations and upgrade workers before submitting chains.
[Shared chain contract](../contracts/README.md#chain-queue-jobs)

## Batch queue jobs

Pass independent `DispatchRequest` values to `Queue.Batch`. Each request
uses its own routing, retry policy and idempotency key. The returned IDs
follow input order. If an item fails, use the returned prefix to identify
work whose acceptance was acknowledged.
[Shared batch contract](../contracts/README.md#batch-queue-jobs)

## Record a job run

Apply `Migrations()` and `JobRunHistoryMigrations()`. Use `CreateJobRun` to
save immutable input and tenant scope, then `EnqueueJobRun` to publish its
reference. Register a `RecordedHandler` for that job name and version on
`Worker.RecordedHandlers`. The handler uses `Run`, `Checkpoint` and `Log`
to read saved state, merge progress and append diagnostics under the lease.
Return `BlockJobRun` for a condition that requires an explicit new run.

Add a factory to `apps.Definition.RecordedJobs` for an exact declared name
and version. Use `runtime.Queue()` for named dispatch or `WithRecordedJobs`
when composing a queue directly. The factory validates the caller's input
and supplies authorized ownership and saved state. A dispatch in a caller's
transaction saves the run and delivery together.

Authorize the tenant and subject before launch or history lookup. Call
`RequestJobRunCancellation` from trusted administration. Check
`AssertActive` between external effects and make each effect idempotent.
Use `FindJobRun`, `JobRunAttempts` and `JobRunEvents` to inspect history.

[Shared lifecycle contract](../contracts/README.md#record-a-job-run)

Use `Queue.Cancel` with an authorized waiting delivery ID. MariaDB removes
the delivery and saves its outcome together. A linked schedule can commit
its occurrence removal in the same transaction.

## Prune recorded job history

Apply `JobRunHistoryMigrations()` with your application migrations. Call
`PruneJobRuns` against the shared pool from scheduled maintenance. It uses
the run ID's creation time, prunes finished runs in batches and deletes their
attempts and events in the same transaction. Choose completed and failed
windows and optional completed or cancelled overrides in `JobRunRetention`.
Existing delivery and replay records have their own lifecycle.

```go
policy := queue.DefaultJobRunRetention()
policy.JobTypes = map[string]float64{"SummaryTick": 7}
deleted, err := queue.PruneJobRuns(ctx, pool, policy, time.Now())
```

[Notes guide](../README.md#prune-recorded-job-history) · [Shared retention contract](../contracts/README.md#prune-recorded-job-history)

## Run a MariaDB worker pool

Parse the host's worker options with `ParseWorkerCommand`. Build a
`PoolWorker` for each admitted `WorkerPool` and pass the installed
`JobType` to `LeaseHandler` registrations. Use `Worker.LeaseHandler`
to reuse the normal SQL handler and settlement path. A distinct
`QueueRecovery` can reconcile a terminal lease with application state.

`WorkOnce` completes at most one eligible delivery. For a continuous pool,
call `Run` with a shared `WorkSignal`. Signal after a producer commits and
when a remote notification subscription reconnects. Idle pools check work at
stored availability and lease deadlines as well as on these signals. Cancel
the admission context and wait for `Run` to return before the host closes
the queue or its handler services.

Set `WorkerPool.Interval` and `Stagger` to spread initial slot admission.
For the optional Redis module, pass the pool's `StartupDelays()` to
`redis.WorkerOptions.StartupDelays`. The same named-pool configuration can
then serve MariaDB or Redis. Pass `WorkerCommand.Name` to `PoolWorker.WithName`
to set the label in MariaDB observations.

Use `WorkerPool.MaxJobsPerTick` to bound sequential attempts in each slot.
After a full batch, MariaDB waits for that slot's interval. Idle pools keep
using commit notifications and stored deadlines. Pass the resolved limit to
`redis.WorkerOptions.MaxJobsPerTick` for the optional Redis adapter, which
rechecks backend readiness at the end of a batch.

`Queue.WorkLocal` applies the same shutdown rule to its single slot. Use
the callback context to claim and run a delivery. Cancelling the host bars
new claims, and a committed lease keeps its handler deadline through
settlement. Keep the database and provider services open until the worker
returns.

`PoolWorker.Run` and `Queue.WorkLocal` publish one observation for the pool
using the existing SQL connection pool. A 30-second heartbeat keeps long
deliveries visible. Lifecycle changes can publish early, and a stopped worker
flushes its final status and outcomes. `Queue.WorkerRecords` reads up to 500
records observed in the last day. Authorize access to process information and
use the ordinary scoped job lookup for details. Apply `queue.Migrations()`
at the host's explicit migration step.

[Notes worker console](../README.md#run-a-mariadb-worker-from-the-console) · [Shared MariaDB worker contract](../contracts/README.md#run-a-mariadb-worker-from-the-console)
