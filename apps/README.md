# Install a feature app

Define a feature's public metadata, immutable migration owners and accepted
job payload versions, then pass it to `apps.New` with the host database pool.
Required apps specify an exact API generation. An optional dependency is
checked when enabled. Nested apps also require their parent.

```go
manager, err := apps.New(pool, apps.Definition{
	Manifest: apps.Manifest{
		ID: "reports", Name: "Reports", Version: "1.0.0", APIVersion: 1,
	},
	Migrations: []migrations.Set{reportsSchema},
	Jobs:       []queue.JobType{{Name: "reports.refresh", Version: 1}},
})
```

Run `manager.Initialize(ctx)` during explicit setup or include
`apps.Migrations()` in the host migration plan. When the host has drained,
install with `manager.Install(ctx, "reports", migrations.Policy{})`. The
operation validates dependencies and retained ownership, checks immutable
migration history and refuses work whose handler version would be removed.
The new release becomes enabled after its migration checks complete.

For a local feature with code-owned models, set `Definition.ModelMigrations`
with its baseline, authored assets and current model snapshot from
`db.ModelSnapshot`. Use `apps.MakeMigration` before opening the host. The
manager reads artifacts under `db3/app-migrations/<app-id>` from the project
root. For a packaged feature, pass an embedded filesystem rooted at its
reviewed JSON files in `ModelMigrations.Assets`, or provide a `Migrations` set.
[Feature migration contract](../contracts/README.md#generate-a-feature-app-migration)

## Declare jobs and schedules

Use stable `queue.JobType` keys in `Jobs` and `JobHandlers`. Supply `Run` for
ordinary delivery and `RunRecorded` for work dispatched by a `RecordedJobs`
factory. The callback receives the shared database and the owning app's
service published by `Start`. Keep effects safe to repeat after a lost lease.

```go
refresh := queue.JobType{Name: "reports.refresh", Version: 1}
reports.Jobs = []queue.JobType{refresh}
reports.JobHandlers = map[queue.JobType]apps.JobHandler{
	refresh: {Run: refreshReports},
}
reports.Schedules = []scheduler.Definition{{
	Name: "reports.hourly", Job: refresh, Queue: "default", Cadence: scheduler.Hourly(),
}}
```

In each worker process, call `runtime.BackgroundWork()` after admission.
Pass its `Queue` and `Handlers` to `queue.NewPoolWorker`. Hold runtime
admission until the worker finishes draining. Use the returned `Scheduler`
for future slots and operator commands. Both use the catalogue's normalized
schedule bindings and recorded factories. Job retries and completed receipts
use the existing lease settlement.
[Shared app job contract](../contracts/README.md#declare-jobs-in-a-feature-app)

## Package a feature app

Publish the feature as a Go module whose root package exports
`func Definition() apps.Definition`. Include `db3.feature.json` at the
module root. Use a top-level app ID and the module's stable release version
without the leading `v`.

```json
{ "id": "note_labels", "name": "Note Labels", "version": "1.0.0", "apiVersion": 1 }
```

`db3-apps` reads the marker from the selected direct modules and generates
ordinary imports. It checks for duplicate app IDs during generation. The
manager verifies each linked definition's ID, version and API generation
when it creates the catalogue. Use the generated `packagedApps()` result
in the same catalogue passed to maintenance, web and worker entry points.
[Go modules reference](https://go.dev/ref/mod#go-list-m) ·
[Notes installation guide](../README.md#install-a-packaged-feature-app)

### Ship browser assets

Include prebuilt browser files in the module. Add a `client` object to
`db3.feature.json` alongside the package identity.

```json
{
	"id": "note_labels",
	"name": "Note Labels",
	"version": "1.0.0",
	"apiVersion": 1,
	"client": {
		"entry": "dist/labels.mjs",
		"styles": ["dist/labels.css"],
		"files": ["dist/chunks/labels.mjs"],
		"navigation": [{ "id": "labels", "label": "Labels", "path": "" }]
	}
}
```

Use package-relative import and CSS resource URLs. Export a default mount
function that accepts `(container, { path, signal, refreshNavigation })`.
Return a cleanup callback for listeners or subscriptions. The compiler
reads the declared module files through the selected module's root and
serializes them in the generated catalogue.
[Go directory roots](https://pkg.go.dev/os#Root)

Use `runtime.BrowserClients()` to mount the manifests and exact asset routes
for globally admitted features. Use `runtime.ScopedBrowserClients(root)` for
scoped candidates. Authorize the viewer's scope and check effective plugin
activation before returning a scoped manifest or serving any of its files.
[Notes browser example](../README.md#open-a-packaged-feature-in-the-browser)

## Contribute viewer navigation

Use `Manifest.Navigation` for declared menu links and `Definition.Navigation`
for links or badges computed from app-owned data. A provider receives
`NavigationContext.ActorID`, the optional `Scope` and the runtime's database
and service. Return a `Navigation` value to replace its declared links, nil
with no error to use the declared links, or `ErrNavigationHidden` to omit it.
`runtime.Navigation(ctx, actorID)` collects global contributions.
`plugins.Navigation(ctx, actorID, scope)` includes active scoped features after
the host authorizes the scope.
[Shared viewer navigation](../contracts/README.md#show-app-navigation-for-the-current-viewer)

## Admit and drain a process

Call `manager.StartRuntime(ctx)` before mounting features or starting worker
registrations. Use `runtime.Active(id)` to select contributions and
`runtime.Installations()` to get enabled app metadata in dependency order.
Starting a runtime reads the desired state and validates a matching
compiled release and schema before starting app resources.

Wrap HTTP with `runtime.Handler(handler)`. Wrap each separately launched
worker or another schema-dependent operation with `runtime.Enter()` and
defer its returned release function. Stop accepting work, drain workers and
sockets, then call `runtime.Close(ctx)`. The shared connection pool needs
capacity for one reserved marker connection per admitted runtime, plus its
application queries. Each operation uses the ordinary host pool.

The marker remains durable across disconnected processes and cancelled
shutdowns. This prevents an interrupted runtime from authorizing offline
schema changes. Use `manager.Runtimes(ctx)` to inspect markers. After
independently confirming the corresponding process and its work have
stopped, use `manager.RecoverRuntime(ctx, id, apps.AllWorkStopped)`.
Recovery also verifies that MariaDB no longer reports the process lock.

## Inspect the app catalogue

Use `manager.Describe(ctx)` for the portable inventory without admitting work.
`runtime.Describe(ctx)` reports readiness for its admitted features. Both include
compiled declarations and retained installations. Add model and route descriptions
to `Definition.Models` and `Definition.Routes` for actual host bindings. The
catalogue derives jobs and schedules from their execution declarations.
The inventory projects public fields from the installation record.
`ManagedHost.ManageDescription` describes the replacement under the same
lifecycle transition. [Shared catalogue contract](../contracts/README.md#inspect-the-app-catalogue)

## Describe routes and offer them to agents

Keep one `RouteContract` per action. Use `RoutePath` to mount its handler
and register its `RoutePattern` in the feature catalogue. Pass the same
declarations to `RouteOpenAPI` and render that result with `RouteReference`.

Pair each part's JSON Schema with a parser using `RouteInput.WithParams`,
`WithQuery` or `WithBody`. Read HTTP input with `ReadRouteRequest`, then
use `RouteInput.Parse` in the admitted action shared with tools. Return a
`RouteInputIssue` to report the first invalid field. A `RouteValue` carries
the value and its presence, and the parser can return a different value.
Keep data authorization in the action and preserve the verified caller.

`RouteTools` selects actions by risk and builds their argument schemas.
Use `RouteMCP` with the host's bearer authorization and an invoker that
shares the HTTP action's admission, validation and persistence. Bind
fixed parameters from the verified caller. Return `RouteFailure` for
public refusals. `ai.AppAgentTools` binds the same selected routes inside
a normal agent turn and returns their tool results as text. Supply scope
and identity from the admitted run and recheck access in the invoker.

Set `RouteContract.Upload` with `NewRouteUpload` to derive the file extensions
from the same kinds that validate each byte stream. After runtime admission,
call `ReceiveRouteUpload` with a library resolver that checks the actor.
Return success after it publishes the new versioned item.

Set `RouteContract.Download` on a file action and give
`ServeRouteDownload` the authorized caller and a library resolver. The
adapter resolves `:file` inside that library and streams the selected
version or returns its metadata for `?about`.
[Notes workspace API](../apps/notes/workspace_api.go) ·
[Scoped tool contract](../contracts/README.md#give-an-agent-a-scoped-app-route)

## Run app lifecycle hooks

Declare `AfterInstall(ctx, tx)` for retry-safe setup after the app's migrations
and schema checks pass. `BeforeUninstall(ctx, tx)` can refuse withdrawal after
the framework checks outstanding work. Use the supplied transaction for data
writes. The result, schedule retirement and new app state commit together.
A failed install hook leaves the release unavailable, with verified migrations
available for a retry. A new release that declares an install hook uses offline
installation.

Declare `Start(ctx, startup)` for resources acquired after admission. Use
`startup.Dependency(id)` for a declared dependency's service and assign
`startup.Service` to share the app's own handle. Call `startup.Defer(cleanup)`
immediately after each acquisition. The manager starts dependencies first
and unwinds cleanup in reverse order. A failed cleanup leaves maintenance
guarded. A later `Close` retries the unresolved callbacks.
[Shared lifecycle contract](../contracts/README.md#run-app-lifecycle-hooks)

## Manage a feature app online

Create a `ManagedHost[T]` with an admitted `Generation[T]` and the same
startup function used to bind the replacement runtime to its service. The
control handler authorizes the operator before calling `Manage`. Route
handlers and background operations take a lease with `Acquire` and defer
its release through all schema-dependent work. Place the control handler
outside ordinary app admission so it can wait for admitted callers.

Supply `Generation.Quiesce` to stop long-lived work and `Generation.Dispose`
to release host resources after the runtime retires and maintenance runs.
Callbacks should allow retry. `Manage` rejects a second registered runtime
or a staged expansion before draining. A database lock fences expansion
during the drain. The host uses the existing maintenance action and starts
from durable state even when the action is refused. A client disconnect leaves the
authorized operation running within its configured budget. Use `Resume` to
recover an interrupted generation transition without repeating the mutation.

[Shared management contract](../contracts/README.md#manage-a-feature-app-online)

## Change an installation

`Disable` withdraws the feature on the next boot. `Enable` checks the same
release, schema and dependencies. `Uninstall` retains tables, data, version
and migration fingerprints. Install again to admit an uninstalled app.

Stop and drain the app's host runtimes before these changes. An upgrade can
keep work whose exact job name and payload version are still declared.
Ordinary queued work, running jobs, retries and unresolved schedule receipts
must be handled before removing their job contracts. An unstarted scheduled
job and its linked receipt retire in the same transaction as the installation
change. A refusal preserves the job ID. Completed receipts remain available.

Before migration DDL starts, installation state is recorded as failed.
If a statement may have partially run, inspect the immutable migration
ledger and use the migration service's explicit repair with the recorded
checksum. Install again after repair to revalidate the full release.

## Expand a schema before replacing the runtime

Keep the installed API generation, dependencies, job versions and schedule
bindings compatible. Give the new release its own version and mark each
reviewed additive migration `migrations.Expand`. Call
`manager.Expand(ctx, "reports")` from the new executable. The existing
web and worker can continue serving while it runs.

Expansion verifies the previous release's applied migrations, the release
identities registered by existing processes, and their durable queued work.
It keeps pending jobs and their schedule receipts. A code-only release can
use the same operation. The new executable and the admitted previous
executables can start after the expansion succeeds.

Binary rollback starts a previously admitted executable against the
expanded schema. Its runtime checks the exact new migration history and
its own required schema before serving. Offline installation after a
compatibility-breaking change starts a new set of eligible releases.

Install a baseline during maintenance before expanding from an older
binary that does not record release declarations. If an expansion is
interrupted, inspect the affected migration and repair its ledger with the
recorded checksum through `manager.RepairMigration` or `apps:repair APP OWNER
MIGRATION_ID CHECKSUM --applied`, then run the exact target release's
`apps:expand APP` again. The catalogue retains the serving release and
reports `expandingTo`. The existing runtimes remain available and fresh
runtimes wait for a verified release.

## Activate a workspace feature

Declare `Plugin: &apps.PluginSpec{Scope: "organization"}` on the feature manifest.
The scoped switch defaults off. Use `DefaultOn: true` when the feature should
start available within each authorized workspace. The app still needs a normal
installation and runtime admission.

Bind `apps.NewPlugins(runtime, options)` in the host. Resolve any enclosing
scope, such as a hosted app's organization, through `PluginOptions.Parents`.
Authorize the authenticated actor against the workspace before calling
`List` or `SetActive`. Use `Allows` with a captured scope parameter before
running the protected route. Use `IsActive` for the same availability check
in another entry point.

A switch checks required plugins including those at enclosing scopes.
Withdrawal refuses while a dependant inside the scope remains switched on.
App and host callbacks receive the pending change and its transaction.
Repeat requests for a committed state skip the callbacks. A failed callback
rolls back its data writes and the switch. Setup uses the app registry's
existing database and migration lock.
[Shared scoped activation](../contracts/README.md#activate-a-workspace-feature)

## Reverse an authored app migration

Call `manager.Rollback(ctx, "reports", migrations.Policy{AllowContract: true})`
using the exact installed source and complete immutable migration ledger.
Stop and drain registered runtimes, remove dependent registrations and
disable or uninstall the app first. Queued or unresolved scheduled work
blocks reversal. Across migration owners, the latest applied acknowledgement
selects the asset. An ambiguous order or a latest asset without down statements
blocks the operation.

The manager commits the failed app state and the exact `reverting` ledger row
together before SQL. It records `rolled_back` after success and retains the
fingerprint. Prior binary admission ends when reversal intent commits.
Inspect an interrupted reversal before invoking `manager.RepairMigration`
with the migration owner, ID and exact checksum. Select
`migrations.RolledBackAfterInspection` after a completed reversal or
`migrations.RestoredAfterInspection` after restoring the applied result.
Repair changes only the ledger. Install the release explicitly to validate
and re-enable it.
[Shared authored reversal](../contracts/README.md#reverse-an-authored-app-migration)

## Notes example

Run the normal Go Notes migration, then stop the Notes web and worker roles
before changing the optional workspace summary.

```sh
go run ./cmd/db3-notes apps:list
go run ./cmd/db3-notes apps:install workspace-summary
go run ./cmd/db3-notes apps:disable workspace-summary
go run ./cmd/db3-notes apps:enable workspace-summary
go run ./cmd/db3-notes apps:uninstall workspace-summary
```

For an older Notes deployment, stop the old processes and run `-migrate`
with `DB3_NOTES_WORKSPACE_SUMMARY=1` to adopt the previous opt-in on first setup.
Later migrations preserve the recorded app decision. The web, console and
worker all use the same stored installation.

For a reviewed expansion of the installed summary, run
`go run ./cmd/db3-notes apps:expand workspace-summary` from the new release
before replacing the roles. Notes 1.1.0 adds an index for locating retained
schedule jobs. The two-binary test keeps the 1.0.0 web and worker running
through that change and restarts the 1.0.0 web afterwards.
[Shared app contract](../contracts/README.md#install-a-feature-app)
