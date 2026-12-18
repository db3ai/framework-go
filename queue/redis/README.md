# Go Redis queue

Import `github.com/db3ai/framework-go/queue/redis` when an application stores
independent durable jobs in Redis or Valkey. Use an application-owned prefix
consistent across producers and workers. `Open` accepts Redis URLs with
authentication, a database selection and TLS. Supply the URL through the
host's secret configuration.

```go
driver, err := redis.Open(ctx, redis.Options{
	URL:    redisURL,
	Prefix: "notes:production:queue",
})
```

After checking `err`, call `Push` with the queue name, an `Envelope`, a delay
and an optional creation time. A zero creation time selects the current
time. The returned ID acknowledges Redis storage. A worker calls `Claim`,
passes `Job.Payload` to its registered handler, and then calls `Complete`,
`Release`, `Defer` or `Fail`. Keep the returned `Job` to renew or settle the
same reservation. A true result confirms that the worker applied the transition.
First claims read the stored attempt count while keeping application data
opaque to Redis. Protect external side effects with an application idempotency key.

`WaitForWork` uses an isolated blocking connection and wakes for pushes,
retry deadlines, expired leases or context cancellation. Use a zero wait
limit to wait on events and stored deadlines. Drain handlers before `Close`.

Use `NewWorker(driver, options, handlers)` for a worker pool. Set
`WorkerOptions.Selection` and `Concurrency`, then pass the host shutdown
context to `Run`. Handlers receive an attempt context that ends on timeout
or lost ownership. Cooperate with cancellation in I/O and application code.
A handler can return `Result{Value: data, TTL: 10 * time.Minute}` with JSON
up to 256 KiB. A successful current reservation stores the receipt.
Register `Worker.OnResultCommitted` before `Run` to send a bounded notification
once the current lease stores the receipt. The callback owns delivery errors.
Use `Inspect` to read the pending envelope or retained result and authorize
receipt access using the envelope. Use a domain record for outcomes that
need longer retention or must commit alongside a SQL write.

For a chain, the worker settles the parent, its result and the ready successor
under one reservation. A redelivery of the accepted recorded job can finish
the same transition after its MariaDB run has completed.

Call `Worker.RunOnce(ctx)` to check one eligible delivery with the same handler,
lease renewal and settlement. It returns a fenced attempt outcome or a nil
result when idle. `Worker.OnProcessed` can report the outcome to an operator
without reading the job data. A signal stops new admissions while an admitted
delivery settles. Use `queue.ParseWorkerCommand` from the main module for
console selection, and pass the resolved pools to the optional Redis driver.
[Notes worker console](../../contracts/README.md#run-a-queue-worker-from-the-console)

The main Go module provides the SQL queue for transactional dispatch.
The Redis adapter compiles Redigo, the same client used by the optional
Go Redis cache. For adoption on an existing Redis prefix, drain older workers
and upgrade queue operators before starting workers with the shared protocol.
[Mixed-edition queue contract](../../contracts/README.md#shared-redis-queue)

## Record a job run

Apply `queue.JobRunHistoryMigrations` to the application's MariaDB database.
Create the run with `queue.Queue.CreateJobRun`, then use `PushRecorded` to
publish its reference on Redis. Set `WorkerOptions.Recorded` with the
same run store and the corresponding `queue.RecordedHandler` for the job name.
The handler uses the same `Checkpoint`, `Log` and cancellation APIs as a
MariaDB worker. The Redis worker retains failed run diagnostics in MariaDB
and acknowledges terminal redeliveries using the saved history.

For named producers, call the configured queue's `DispatchTo` with a
publisher that uses `Driver.Push`. The publisher receives a run reference
for registered jobs and the submitted data for ordinary jobs.

[Shared recorded job contract](../../contracts/README.md#record-a-job-run)

For an authorized waiting delivery, `CancelWithRunStore` removes it and
saves the run outcome in MariaDB. Retry the same delivery ID after a
persistence error to settle its Redis receipt.

## Batch queue jobs

Pass `BatchRequest` entries to `Driver.Batch` to submit independent envelopes.
For recorded names, supply the admitted run store and each recorded job's
payload version. An error returns the receipts acknowledged before it.
[Shared batch contract](../../contracts/README.md#batch-queue-jobs)

## Replay a retained failure

Inspect the terminal record with `FailedJob` using the same queue prefix. Call
`RetryFailed(ctx, failedID, redis.RetryOptions{})` with trusted operator access
to that prefix. A successful call stores a replacement with a new ID and UUID,
the original data, and `retryOf` referencing the immediate failure. It wakes
eligible workers through the ordinary Redis producer operation. The original
failure stays available for inspection.

Override `Queue`, `MaxTries` or `Delay` for the replacement. `Backoff` and
`Origin` accept the same portable JSON as `Envelope`. Supply `RetryFor` for a
fresh ordinary retry window. It defaults to clearing the old deadline.

[Shared Redis replay contract](../../contracts/README.md#replay-a-redis-queue-failure)
