# Schedule queued jobs

Apply `queue.Migrations()` and `scheduler.Migrations()` with the normal
application migration runner. Register a `Definition` with a stable schedule
name, a versioned `queue.JobType`, a calendar and optional JSON payload,
queue name and attempt limit. Give each schedule name one meaning across
replicas using the same database.

`EveryMinutes` accepts intervals from 1 to 30 that divide 60. `Hourly` runs
on the UTC hour. `DailyAt` uses a local 24-hour minute and an IANA timezone.
Include zone data in the runtime image. The spring-forward gap skips that
minute. During the autumn fold both matching UTC instants are due.

## Resolve a submitted local time

Use `ResolveLocalDateTime(local, zone, RejectTimeChange)` to validate a proposed
one-off schedule. `EarlierTime`, `LaterTime` and `CompatibleTime` apply the
shared daylight-saving policies. `CalendarDateInTimeZone` projects the result
for a local calendar. Both helpers use the runtime's timezone data and need
no queue or database. Refresh `timezone_names.txt` from `lib/time/zoneinfo.zip`
in the selected Go toolchain when updating its IANA identifiers.
[Edition guide](../README.md#resolve-a-local-scheduled-time)

## Run and inspect

1. Construct the service with `scheduler.New(pool, definitions...)`.
2. Call `Keep(ctx)` at startup on processes that take scheduled jobs. It
	commits each next future run and its delayed job together.
3. Create the worker with `Scheduler.Worker(handlers, leaseFor, retryAfter)`
	and take jobs from the configured queues. Its claim prepares the next
	future run before invoking the handler. A failed preparation defers the
	job, preserves its attempt budget and returns the preparation error for
	host supervision.
4. Use `RunNow(ctx, name)` for an additional job. `Definitions()` shows the
	configured work, and `History(ctx, status, limit)` shows retained
	occurrences with their queue status and attempts.

`RunCommand` exposes the same `scheduler:list`, `scheduler:run` and
`scheduler:history` operations for a host console. History reads the
durable queue's attempt count and latest diagnostic with each receipt.
During quiescent maintenance, use `CancelWaiting` with a literal job
prefix and names to retain. It removes the occurrence and waiting queue
job together. Call `QueueNextRuns` to restore future slots after refusing
the change.

A late job can run once after worker downtime. Its claim skips other elapsed
slots. Competing workers share one job ID per recurring slot. Keep handler
effects idempotent so a retried or abandoned lease can deliver the job again.
The service owns no worker loop. Use `WithManualWake` to attach a bounded
notification callback after manual admission commits. The callback observes
the durable occurrence and handles its own transport errors. Notes sends a
data-free wakeup through its authenticated realtime control connection.
Its worker reconciles the database when the connection is established again.

[Edition guide](../README.md#schedule-a-queued-job) ·
[Shared calendar and delivery](../contracts/README.md#schedule-a-queued-job)
