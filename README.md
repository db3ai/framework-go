# db3 Framework for Go

This source workspace contains native Go framework packages and a Notes app.
The [capability inventory](contracts/README.md) describes the
behaviours implemented and checked across editions.

## Getting Started

Use Go 1.26 or newer, Git and a fresh MariaDB database with VECTOR support.
For a first run, clone the tagged source. It includes the editable Notes app,
its browser assets and the framework.

```sh
git clone --depth 1 --branch v0.2.0 https://github.com/db3ai/framework-go.git
cd framework-go
go build -mod=readonly -o bin/db3-notes ./cmd/db3-notes
```

Create an empty database named `db3_go` and grant your local development
user access to it, including schema changes. Replace the example user,
password and port below. Keep these settings in the same terminal.

```sh
export DB_CONNECTION=mariadb
export DATABASE_URL='mysql://db3:password@127.0.0.1:3306/db3_go'
./bin/db3-notes security:ensure-key
./bin/db3-notes -migrate
./bin/db3-notes
```

Open [Notes](http://127.0.0.1:3000), create an account and save a note.
Press Ctrl+C to stop the server. Run `go test ./...` and `go vet ./...` to
check the checkout. Some integration tests need separate disposable databases.

**Using db3 in an existing Go module** — run the following in your own module
directory. Import the packages you use, such as `github.com/db3ai/framework-go/config`.

```sh
go get github.com/db3ai/framework-go@v0.2.0
```

The optional modules `github.com/db3ai/framework-go/cache/redis`,
`github.com/db3ai/framework-go/queue/redis` and
`github.com/db3ai/framework-go/storage/s3` use the same version.

### Create a project from a local release

To work on your own copy of Notes, unpack the
[Go v0.2.0 source archive](https://github.com/db3ai/framework-go/archive/refs/tags/v0.2.0.tar.gz)
and run the build and database steps above from the extracted directory.
Keep the module path when working in this source tree. To run the web and
worker roles separately, use `./bin/db3-notes -role=web` and
`./bin/db3-notes -role=worker` in terminals with the same settings.

### Read application configuration

Set `DB3_NOTES_ATTACHMENT_MAX_BYTES` at startup to cap uploads, page captures and
illustrations. The default is 1 MiB and the maximum is 64 MiB.
[Go configuration](config/README.md) ·
[Shared configuration contract](contracts/README.md#read-application-configuration)

### Install a feature app

After the Notes database migration, stop any running Notes roles.
Use the compiled catalogue to install the optional workspace summary.

```sh
go run ./cmd/db3-notes apps:list
go run ./cmd/db3-notes apps:install workspace-summary
```

Use `apps:disable`, `apps:enable` or `apps:uninstall` with the same app ID
during maintenance. The registry retains data and migration history.
Both web and worker admit the installed state when they start.
[Go app lifecycle](apps/README.md) · [Shared app contract](contracts/README.md#install-a-feature-app)

### Install a packaged feature app

From the Notes source tree, add the feature's module as a direct
requirement, generate the catalogue and build the candidate. Substitute the
module path and version provided by the feature author.

```sh
go mod edit -require=example.com/acme/note-labels@v1.0.0
go mod download example.com/acme/note-labels
go run github.com/db3ai/framework-go/cmd/db3-apps apps/notes/packaged_apps.go notes
go mod tidy
go build -mod=readonly -o bin/db3-notes ./cmd/db3-notes
./bin/db3-notes apps:install note_labels
```

Run the final command during maintenance after the host schema migration.
Commit `go.mod`, `go.sum` and the generated Go file. Pass `--check` before
the output path in CI. For an upgrade, repeat with the next version. For
removal, run `apps:uninstall note_labels` during maintenance, drop the
requirement with `go mod edit -droprequire`, then regenerate and rebuild.
[Go package authoring](apps/README.md#package-a-feature-app) ·
[Shared package lifecycle](contracts/README.md#install-a-packaged-feature-app)

### Open a packaged feature in the browser

After installing a package with browser assets, start Notes and sign in.
Open **Installed apps** from the notebook, then select a view. `db3-apps`
links its declared assets into the same Go binary used by the web role.
After changing or removing a package, regenerate the catalogue and rebuild.
[Go browser asset declaration](apps/README.md#ship-browser-assets) ·
[Shared browser package contract](contracts/README.md#open-a-packaged-feature-in-the-browser)

### Show app navigation for the current viewer

Set `Definition.Navigation` and use its `apps.NavigationContext`. In Notes,
select a workspace under **Installed apps**.
[Shared viewer navigation](contracts/README.md#show-app-navigation-for-the-current-viewer)

### Inspect the app catalogue

Call `runtime.Describe(ctx)` for readiness or `manager.Describe(ctx)` for
offline inspection. Sign in for `GET /api/apps` or run
`./bin/db3-notes apps:list --json`.
[Shared catalogue contract](contracts/README.md#inspect-the-app-catalogue)

### Run app lifecycle hooks

Set `apps.Definition.AfterInstall` for retry-safe data setup after migration
validation. Use `BeforeUninstall` to check whether the feature can withdraw.
Use the supplied SQL transaction for app data writes. A failed setup needs a
new install. A refused uninstall preserves the installation and its work.

Set `Start` to open process resources and call `startup.Defer(cleanup)`
immediately after each acquisition. Dependencies start first. Shutdown
drains operations and cleans up in reverse order, including after failed
startup. Notes publishes its workspace summary service through this hook.
[Go app reference](apps/README.md#run-app-lifecycle-hooks) · [Shared lifecycle contract](contracts/README.md#run-app-lifecycle-hooks)

### Manage a feature app online

Run one Notes process with `db3-notes -role=web` and `APPS_MANAGE_ONLINE=true`.
Set `APP_ADMIN_USER_ID` to an existing account with a verified email. Optionally
pin its email with `APP_ADMIN_EMAIL`. A same-origin session issued within 15
minutes can call `POST /api/app-management/workspace_notes/disable`. Use
`enable`, `uninstall` and `install` at the same endpoint to change its state.
The `apps` response includes the installed version and readiness.

In a custom host, call `host.Manage(ctx, action, id)` after verifying the
operator. Take a lease with `host.Acquire()` at the start of managed work and
release it when the operation finishes. The Notes runtime closes active
WebSockets during a change so clients can reconnect to the new generation.
Stop all roles and use offline maintenance for a multi-process release.

[Go app reference](apps/README.md#manage-a-feature-app-online) · [Shared management contract](contracts/README.md#manage-a-feature-app-online)

## Handle Requests

The Notes app registers routes with `net/http` and reports readiness on `GET /health`.
The [server package](server/server.go) stops accepting requests on cancellation
and gives active requests a bounded drain window. The
[Notes entry point](cmd/db3-notes/main.go) passes SIGINT and SIGTERM into that
lifecycle.

### Memoize request lookups

In a Notes handler, share a read for the already authorized owner.

```go
labels, err := requestcontext.Remember(request.Context(), "notes:labels", loadLabels)
```

Import `github.com/db3ai/framework-go/requestcontext`. `server.Serve` opens a
fresh scope. With another host, wrap the handler in `server.WithRequestContext`.
Include the owner and query inputs in the key when they can vary.
[Request context API](requestcontext/scope.go) ·
[Shared contract](contracts/README.md#memoize-request-lookups)

### Drain and cancel HTTP work

Pass `request.Context()` to request-owned I/O. Client disconnect cancels that
context. `server.Serve` drains admitted requests up to
`server.Options.DrainTimeout`, which defaults to ten seconds.
[Shared contract](contracts/README.md#drain-and-cancel-http-work)

### Bound request bodies

Check the browser write origin before buffering input. Use
`server.WithBufferedJSONBodyLimit(handler, bytes)` for JSON actions. Notes uses
96 KiB for ordinary JSON and 8,192 bytes for imports. Stream binary uploads
with `http.MaxBytesReader`.
[Shared contract](contracts/README.md#bound-request-bodies)

### Build application links

Set `APP_ORIGIN` for Notes. The recovery worker calls
`links.To("/auth/recovery.html#reset")` with that configured base.
[Go URL service](url/README.md) ·
[Shared URL contract](contracts/README.md#build-application-links)

### Import a linked note

Send `POST /api/notes/import` with the owner session, the Notes origin and
a JSON object containing `url` and `title`. A successful import returns an
owned note and the final source URL. The source serves nonempty UTF-8 plain
text within 20,000 decoded bytes and a five-second deadline.

The route uses `network.Client.Open` and closes its body after reading. Set
`DB3_NOTES_IMPORT_ORIGIN` in trusted application configuration to choose a
single origin for the source and its redirects. An exact loopback origin
supports the local source fixture.
[Go network service](network/README.md) ·
[Shared Notes import contract](contracts/README.md#import-a-linked-note)

### Guard browser traffic

Run `go run ./cmd/db3-notes notes:browser-proxy` for an owned Chromium
context. In an app, use `network.StartBrowserProxy` with the same host
destination policy.
[Browser transport contract](contracts/README.md#guard-browser-traffic)

#### Capture a rendered page into a note

Use `network.NewBrowserCapture` with the owned Chromium worker. Notes uses it
to save the PNG through its private attachment library.
[Page capture contract](contracts/README.md#capture-a-rendered-page-into-a-note)

### Validate request data

Check parsed request data before saving. Notes gets its rule lists from
`noteModel.ValidationRules()` and limits edits to supplied writable fields.

```go
import "github.com/db3ai/framework-go/validation"

result := validation.Validate(body, validation.Rules{
	"title": {{Name: validation.Required}, {Name: validation.String}, validation.MaxLength(120)},
})
```

Use the authenticated session and writable model fields when saving.
[Go validation reference](validation/README.md) ·
[Shared request contract](contracts/README.md#validate-request-data)

### Describe an app API

Generate `apps.RouteOpenAPI` from the mounted `apps.RouteContract` entries.
Use `apps.RouteReference` to render the same document for people.
Bind input schemas and native parsers with `RouteInput.WithParams`,
`WithQuery` and `WithBody`. After authentication and feature admission,
read the HTTP request with `apps.ReadRouteRequest`. Call `RouteInput.Parse`
in the action shared by HTTP and tools.
For an upload, construct `RouteContract.Upload` with `apps.NewRouteUpload`,
then call `apps.ReceiveRouteUpload` with an authorized library resolver.
For a private file action, set `RouteContract.Download` and call
`apps.ServeRouteDownload` with a library resolver that checks the actor's
access. Use a `:file` path parameter for the item or version ID.
[Shared API contract](contracts/README.md#describe-an-app-api)

### Handle HTTP failures

Set `DB3_NOTES_HTTP_ERROR_BOUNDARY=1` on the web role to get a public support
reference for 5xx responses in protected environments. Look up that ULID
in the process's JSON error log.

In your own app, wrap the application handler with
`server.WithHTTPErrorBoundary(mux, server.HTTPErrorOptions{Environment: environment})`.
Call `server.RecordHTTPError(w, err)` before sending a response when an internal
failure needs its original cause recorded. Set `OnServerError` for a support
store. Protected buffered input failures use `request_failed` for size. Use
`WithBufferedJSONBodyLimit` for `bad_request` on empty or malformed JSON.
[Go HTTP boundary](server/http_errors.go) ·
[Shared HTTP failure contract](contracts/README.md#handle-http-failures)

### Read JSON in the browser

Open `/api/config` to see indented JSON. In your own app, use
`server.WithBrowserJSONFormatting(mux)` and send buffered replies with
`server.WriteJSON` or `server.WriteJSONBytes`. The HTTP error boundary
already enables this option. Write streams directly to the response.
[Shared JSON negotiation contract](contracts/README.md#read-json-in-the-browser)

### Render a private note

Sign in to Notes, save a note, and open `/notes/<id>/view` on your app origin.
Use the ID from the Notes API. The server renders the saved title and body for
the owner on every request. A guest receives a 401 page and another account
receives the same 404 page as a missing note. Pages are private and uncached.

In your own app, load data within the authenticated viewer's scope. Parse an
application-owned `html/template` at startup and call `server.ServePage` with the
request's plain values and status. Go escapes values in their HTML context.
The helper buffers the document and defaults to `private, no-store`.
[Go page renderer](server/page.go) ·
[Shared server rendering contract](contracts/README.md#render-a-private-note)

### Render a public guide

Open `/guide` and select **Ask the Notes assistant**. The server returns a
public article with a canonical URL based on `APP_ORIGIN`, social metadata and
JSON-LD. The article carries a public cache policy. Unknown guide pages return
an uncached 404 with `noindex, nofollow`.

In your own app, register the guide paths on `http.ServeMux`. Fill a new
`server.DocumentHead` per request and use `server.RenderDocumentHead` inside
an application-owned template. Select the cache header and call
`server.ServePage` with the response status.
[Go head renderer](server/document_head.go) ·
[Shared public guide contract](contracts/README.md#render-a-public-guide)

### Load assets from a build manifest

The guide uses a hashed base stylesheet. The assistant article adds its list
styles from a second file. The stylesheet URLs and bytes come from the same
client build and are served with immutable cache headers.

Decode the build's module-to-file JSON as `server.ViteSSRManifest`. Collect the
modules used by the current page and call `server.ApplyViteSSRManifest` before
rendering the head. Set `DisableJavaScriptPreload` for a page without hydration.
[Go asset manifest API](server/vite_ssr_manifest.go) ·
[Shared asset manifest contract](contracts/README.md#load-assets-from-a-build-manifest)

### Develop with live browser assets

Use Node.js 24 for this optional frontend workflow on macOS or Linux. Set
your Notes database environment, then build and migrate the native app.

```sh
go build -o bin/db3-notes ./cmd/db3-notes
./bin/db3-notes -migrate
npm ci
APP_ORIGIN=http://127.0.0.1:5173 npm run dev
```

Open the Vite origin and edit `apps/notes/web/notes.html` or `notes.mjs`.
Vite reloads the browser and proxies the private Notes API, pages and
WebSockets to the loopback Go listener. Edit a Go source file to rebuild the
web role. The running app keeps serving while Go compiles. The browser reloads
when the new process is ready. Compile errors leave the current app available.
If the replacement fails to start, the launcher restores the previous binary.
Use `npm run dev -- --prebuilt` to develop browser assets with an existing binary.
For your own pages, use `server.NewViteDevelopmentRenderer` with the socket
supplied by the launcher, and pass only the viewer's authorized render data.
[Go renderer API](server/vite_development.go) ·
[Shared development contract](contracts/README.md#develop-with-live-browser-assets)

## Handle Data

### Configure a database connection

Use `DATABASE_URL` or the individual `DB_*` settings for web and workers.
Set `DB_CONNECTION=mariadb` for Notes and its migrations.
Set `DB_POOL_MAX` to cap open connections per process. It defaults to ten.
Each database session uses UTC.
`DB3_DATABASE_DSN` supplies an explicit Go driver connection.
[Shared database contract](contracts/README.md#configure-a-database-connection)

### Store a native vector

Add the field to your model using the settings that open its database.

```go
embedding, err := db.Vector("embedding", db.VectorOptions{
	Dimensions: 3, Required: true, Dialect: settings.Dialect(),
	IndexName: "notes_embedding_cosine",
})
```

Check the definition error during setup. Select with
`model.Query(pool).Select("embedding")` and read through `record.Vector("embedding")`.
Set `Unindexed: true` to skip the index.
[Vector contract](contracts/README.md#store-a-native-vector)

### Design tables from files

Store version-one JSON in `db3/tables`. Take a snapshot before editing. Use a
new migration ID for the plan. Adding a required field to an existing table
needs a data migration.

```sh
go run ./cmd/db3-notes -schema-owner=db3/tables -schema-snapshot > previous.json
go run ./cmd/db3-notes -schema-owner=db3/tables -schema-plan=previous.json -migration-id=20261213000000_review_tables
```

Review the SQL and commit the output's `artifact` object as
`db3/table-migrations/20261213000000_review_tables.json` alongside the source
changes. Apply it with `go run ./cmd/db3-notes -migrate`. Web and worker roles
require the reviewed schema to be installed. A label-only update can reuse
the current migration history. Run the migration command to publish its
updated field settings.

For your own project, `db.LoadTableRelease` returns the models and the reviewed
migration set for your app's registry.

For an app in Cloud git, **Databases** commits edits on the environment's
branch when Cloud has the Go planner configured. The release applies the same
`db3/table-migrations` artifact. Keep the migration ID in
`db3/table-migrations/head` current when saving a reviewed migration in a
Cloud branch.
[Table design contract](contracts/README.md#design-tables-from-files)

### Store flags and counts

Add these fields to `db.DefineModel`.

```go
var disabled bool
var zero int64
enabled := db.Boolean("enabled", db.BooleanOptions{Default: &disabled})
count := db.Integer("count", db.IntegerOptions{Min: &zero})
```

Set `Big` or `Unsigned` in `IntegerOptions` for the corresponding SQL type.
[Field contract](contracts/README.md#store-flags-and-counts)

### Store decimal values

Declare review confidence with `db.Decimal`.

```go
scale := 3
confidence := db.Decimal("confidence", db.DecimalOptions{Precision: 4, Scale: &scale})
```

Set `Min` and `Max` for assignment bounds. Read the reloaded field as `float64`.
[Decimal contract](contracts/README.md#store-decimal-values)

### Generate numeric primary keys

Set `Primary: "number"` and include `db.BigIncrements("number", "review_number")`.
After `review.Save(ctx)` succeeds, `review.Key()` holds the assigned `uint64`.
[Generated key contract](contracts/README.md#generate-numeric-primary-keys)

### Declare choice fields

```go
pending := "Pending"
stage := db.Choice("stage", db.ChoiceOptions{
	Choices: []string{"Pending", "Approved"}, Default: &pending,
})
```

Set `CaseInsensitive` for case-insensitive matching and `PreserveWhitespace`
to retain spaces. `Length` sets storage size and `MaxLength` limits writes.
[Choice contract](contracts/README.md#declare-choice-fields)

### Store UUID text

```go
key := db.CharUUID("id", db.CharUUIDOptions{
	Column: "workspace_key", Required: true, GenerateV4: true,
})
```

Use the field as a primary key or as a regular text column. Set `Length` for
older CHAR widths and `PreserveWhitespace` for exact assignment.
[UUID contract](contracts/README.md#store-uuid-text)

### Store structured JSON

```go
settings := db.JSON("settings", db.JSONOptions{Column: "settings_doc"})
report := db.JSON("report", db.JSONOptions{Column: "report_doc", Storage: db.JSONLongText})
```

Select `db.JSONText` for `TEXT` columns. `Default` and `DefaultFactory` supply
decoded values. Reuse a loaded value in `Where()`. Go maps sort ordinary
keys. Pass JSON text to choose key order.
[JSON contract](contracts/README.md#store-structured-json)

### Normalize string lists

```go
limit := 8
tags := db.StringList("tags", db.StringListOptions{MaxItems: &limit, RejectOverflow: true})
```

[List contract](contracts/README.md#normalize-string-lists)

### Store review URLs

```go
target := db.URL("target", db.URLOptions{Column: "target_url", Required: true})
```

Use `WhereNull("source")` to select rows with SQL NULL in the optional source field.
[URL contract](contracts/README.md#store-review-urls)

### Store titles and long text

```go
width, limit := 24, 8
title := db.String("title", db.StringOptions{Length: &width, MaxLength: &limit, Required: true})
body := db.LongText("body", db.LongTextOptions{Required: true})
```

Notes uses the same text conversion with the TEXT column defined by its original migration.
[Text contract](contracts/README.md#store-titles-and-long-text)

### Store review contact emails

```go
contact := db.EmailAddress("contact", db.EmailOptions{})
```

Set `Required` in `StringOptions` for mandatory addresses. The file-backed
table compiler uses the same field for `email` columns.
[Email contract](contracts/README.md#store-review-contact-emails)

### Generate ULID model keys

`db.ULIDWithOptions("id", db.ULIDOptions{})` generates on creation.
Set `Generation: db.DatabaseULID` with a MariaDB default or trigger.
[ULID contract](contracts/README.md#generate-ulid-model-keys)

### Store UTC timestamps

`db.TimestampWithOptions("updatedAt", db.TimestampOptions{Precision: 3, Generation: db.ModificationTime})`
sets the Notes update time on each save. Use `Datetime: true` for its existing
DATETIME columns.
[Timestamp contract](contracts/README.md#store-utc-timestamps)

### Describe tables in Cloud

Notes uses its model's title to name rows in Cloud's **Database** view and
its link dropdowns.

```go
note, err := db.DefineModel(db.ModelOptions{
	Table: "notes", Primary: "id", LabelFields: []string{"title"},
	Fields: []db.Field{
		db.ULID("id", "id", true),
		db.Text("title", db.TextOptions{Max: 120}).WithLabel("Title"),
	},
})
```

Run `go run ./cmd/db3-notes -migrate` to publish the configured models'
metadata. Run it again after a label-only change. In your own migration
command, call `db.WriteFieldSettings` after applying the schema.
[Shared field settings contract](contracts/README.md#describe-tables-in-cloud)

### Define a record and scope its query

Declare the model's logical names, SQL columns and request-fillable fields
with `db.DefineModel`. Each bound field converts input, SQL and display
independently. Use a trusted owner predicate when querying private records.
A loaded record carries those predicates through saves and deletes.

Notes uses the same model path for its owned create, read, patch and delete
routes. The existing tables and millisecond UTC responses work with the new
record layer. Install the Auth and Notes schema before serving requests.
[Go records guide](db/) ·
[Shared field and record contracts](contracts/README.md#field-composed-records)

The `db` package provides email, password and avatar fields. A password field
prepares its SQL hash and adopts it after persistence succeeds. An avatar
stores a media ULID and projects a URL through the app's authorized resolver.

### Link related records

Use `db.Link` with `LinkOptions{Column: "reviewer_ref", OnDelete: "SET NULL", OnUpdate: "CASCADE"}`.
Assign `map[string]any{"reviewerKey": id}` using the target's logical key.
Use `Reference` for one lookup or `WithRelation` for nested results.
[Go link guide](db/README.md#link-related-records) · [Shared link contract](contracts/README.md#link-related-records)

### Trash and restore records

Set `ModelOptions.SoftDelete` to the nullable timestamp field. Use the
owner-scoped query to list trashed rows, restore a row, or permanently remove
selected records.
[Go trash guide](db/README.md#trash-and-restore-records)

### Plan and apply migrations

Run `-migrate-plan` to see pending steps. Run `-migrate` to install the
reviewed schema before starting the server or its workers. Use
`-migrate-check` to check the selected release and database explicitly.
Notes uses one database lock for its application and service migration sets.
[Go migration guide](db/migrations/README.md)

### Generate migrations from models

Review and commit the migration and its snapshot in `db3/model-migrations`.

```sh
go run ./cmd/db3-notes db:make-migration add_review_fields
go run ./cmd/db3-notes db:migrate
go run ./cmd/db3-notes db:check
```

[Shared migration workflow](contracts/README.md#generate-migrations-from-models)

Run `apps:make-migration review_labels NAME`, commit
`db3/app-migrations/review_labels` and run `apps:install review_labels`.

### Inspect live database schema

`go run ./cmd/db3-notes db:schema-inspect schema.snapshot.json` reports whether
the model's MariaDB schema matches and remains compatible. Pass a shared
version-one inspection snapshot. Use `migrations.InspectSchema` in application code.
Drift returns a JSON report and exits 1.
[Schema inspection contract](contracts/README.md#inspect-live-database-schema)

### Adopt an existing schema

Run `go run ./cmd/db3-notes db:migrate --baseline-if-matching` to adopt a matching
`apps/notes` schema. The receipt lists adopted migration IDs under `baselined`.
Other enabled migration owners follow their normal release paths.
[Shared adoption contract](contracts/README.md#adopt-an-existing-schema)

### Monitor database queries

Set `PLATFORM_QUERY_MONITOR=slow` on the Notes web role and optionally
set `PLATFORM_QUERY_MONITOR_SLOW_MS` and `PLATFORM_DEVTOOLS_EVENTS_URL`.
Save a note and inspect the `db.query` events for its `notes` category.
Use `PLATFORM_QUERY_MONITOR_BINDINGS=false` to keep parameter values out
of the events.
[Shared query monitor contract](contracts/README.md#monitor-database-queries)

### Project joined rows

Read `GET /api/notes/:id/overview` as the owner. The result joins the note
to its highest-id ready attachment. An empty join returns null attachment fields.
Use `db.DefineProjection` with fields reused through `model.ProjectionField`
or `model.ProjectionFields`, then call `projection.Scan`.
[Shared projection contract](contracts/README.md#project-joined-rows)

### Page and filter records

Use `GET /api/notes?from=2026-11-09&before=2026-11-11&limit=20&offset=20`.
Call `WhereCompare("createdAt", db.GreaterThanOrEqual, from)` for a field-aware
comparison. `Count(ctx)` returns the filtered total before paging.
[Shared query contract](contracts/README.md#page-and-filter-records)

### Patch matching records

Pass trusted values to an owner-scoped query.

```go
changed, err := model.Query(conn).Where("owner", owner).Where("id", id).
	Where("title", expected).Patch(ctx, map[string]any{"title": result})
```

Set `clientFoundRows=true` in the MariaDB DSN to count unchanged matches.
[Shared bulk update contract](contracts/README.md#patch-matching-records)

### Validate record updates

Call `note.Validate()` to check loaded fields before `note.Save(ctx)`.
A projection retains the primary key.
[Update validation contract](contracts/README.md#validate-record-updates)

### Explore the app in the console

With Node.js on PATH, run `go run ./cmd/db3-notes repl`, then
`await Note.query().limit(5).all()`.
[Shared console contract](contracts/README.md#explore-the-app-in-the-console)

### Cache and storage

`storage.Local` uses a host-selected private directory with bounded writes
and atomic replacement. Check access before opening a file and close the reader
after use.

### Select a cache store

Set `DB3_NOTES_CACHE_STORE=memory` for local storage. In application code,
pass `cache.Config{Default: name, Stores: stores}` to `cache.Open`. Use
the returned store in handlers and call `Close` when the host drains.
Store names use ECMAScript whitespace trimming. To cap each JSON value,
set `MaxValueBytes` in the memory or Redis options.
[Cache settings](contracts/README.md#select-a-cache-store)

### Share memory cache values

Set `MemoryOptions.ShareValues` and use `NewSharedValue`, `SetShared`, `GetShared`
or `GetOrSetShared` on `*cache.Memory`. `Update` commits a valid edit under the
value's lock and `Snapshot` returns independent JSON. In Notes, set
`DB3_NOTES_CACHE_CLONE=false`.
[Shared value API](cache/shared.go) · [Ownership contract](contracts/README.md#share-memory-cache-values)

### Derive cache lifetimes from values

Use `cache.LoadOptions{TTLForValue: countTTL, RefreshThresholdForValue: countRefresh}`
with `store.GetOrSet`. Each function accepts `json.RawMessage` and returns a
`time.Duration`. In Notes, the TTL uses the loaded count and the threshold
uses the cached count. A zero TTL keeps the value without expiry.
[Notes count](apps/notes/stats.go) · [Cache policy contract](contracts/README.md#derive-cache-lifetimes-from-values)

### Invalidate a cache key

`cache.Forget(store, key)` acknowledges an absent key too. A Redis write
failure follows the configured policy. Set `AllowInFlightWrites` on the
memory or Redis options to let an accepted load refill an invalidated key.
Notes selects this policy and runs `app().call('cache:forget', key)` in its console.
[Invalidation contract](contracts/README.md#invalidate-a-cache-key)

### Use portable cache keys

Keys trim ECMAScript whitespace at both ends, including U+FEFF. U+0085
is significant. Blank keys fail and long keys keep their full spelling.
Use `cache.NormalizeKey` to validate a key before opening a store.
[Key contract](contracts/README.md#use-portable-cache-keys)

### Use a shared Redis cache

Set `DB3_NOTES_CACHE_STORE=shared`, `DB3_NOTES_CACHE_URL` and
`DB3_NOTES_CACHE_NAMESPACE` on each replica. The namespace uses 1 to 200 letters, digits, underscores
or hyphens. Apply the usual Notes migrations, then run the Redis executable
from `examples/notes-redis` with `go run .`. `GET /api/notes/stats` reads the
owner's shared count. Creating or deleting a note expires that count on every
replica.
Set `DB3_NOTES_CACHE_FAILURE=bypass` to load counts from MariaDB during a
Redis outage, or `strict` to surface failed cache writes.

Pass `redis.OpenConfigured` to `cache.Open` to enable the optional Redis adapter.
[Go Redis adapter](cache/redis/README.md) ·
[Shared Redis cache contract](contracts/README.md#shared-redis-cache)

### Attach private files

Sign in, create a note and send its owner-scoped attachment endpoint a binary
body with `X-Filename`. Keep the same browser origin for uploads and deletions.
Each file gets a distinct ID and stays private. Remove the files before
deleting the note.

`go run ./cmd/db3-notes -migrate` installs the Notes and media tables.
The server uses `var/notes-files` by default. Set `DB3_NOTES_FILES` to a persistent
private directory when running a retained local environment.
Applications wire `media.New(pool, disk)` to the existing SQL pool and
`storage.OpenLocal`. Use `LibraryFor` after authorizing the owning resource
and `Open` with the same library for downloads.
[Notes attachment contract](contracts/README.md#notes-private-attachments) ·
[Media package](media/)

### Use S3-compatible storage

Import the separate `github.com/db3ai/framework-go/storage/s3` module when
selecting a remote disk. Call `s3.OpenProvided` with the named disk in
`DB3_STORAGE_DISKS` and the application's byte limit, then bind it to Media
or register it in `storage.Disks`. Use `disks.FileDisk(name)` for metadata,
listing, copy and move. In a generated Notes project, create `bin/` and run
`go -C examples/notes-s3 build -mod=readonly -o ../../bin/db3-notes-s3 .`.

Resolve `disks.FileDeleter(name)` and call `disk.DeleteFile(ctx, "exports/old.json")`.
It reports presence at HEAD after DELETE succeeds, even for a missing key.
A refused request returns an error.
[S3 configuration and streaming](storage/s3/README.md) ·
[Shared S3 acceptance cases](contracts/README.md#s3-compatible-storage)

### Browse private media folders

Use `manager.RootFor`, `EnsureFolder`, `AttachFile` and `Items` with the
authorized `media.Library`. `StoreVisibleFile` streams and places a new file.
Notes exposes placements and the tree alongside its attachment routes.
[Media folder contract](contracts/README.md#browse-private-media-folders)

### Share media paths with file versions

Use `manager.StoreItemVersion` with an authorized library and an absolute
media path. It keeps the placed item's ID and adds a revision. Use
`FindItemVersion` to select a revision and `DeleteVersionedItem` to release the path.
`-migrate` adds the shared catalog fields for existing Notes installations.
[Shared path contract](contracts/README.md#share-media-paths-with-file-versions)

### Write a revision by stable item ID

Post `{"content":"# Revised brief"}` to the workspace file's `/versions` route.
With an authorized library call `manager.StoreVersion(ctx, library, itemID, reader, media.RevisionOptions{})`.
Its options can override the inherited filename, MIME type and source and set revision metadata.
[Shared revision contract](contracts/README.md#write-a-revision-by-stable-item-id)

### Choose a disk for Notes attachments

Choose the named disk for new uploads with `DB3_NOTES_DISK` and supply its
definition in `DB3_STORAGE_DISKS`. The local disk remains available at
`DB3_NOTES_FILES` unless Cloud supplies a disk named `local`.
Use the [S3-enabled Notes executable](examples/notes-s3/) for a bucket.

Run the launcher with `-migrate` when upgrading an existing database. Existing
files acquire the `local` binding. New uploads record their own disk, so
downloads and deletions resolve the same disk across restarts.
[Shared Notes disk contract](contracts/README.md#notes-attachment-disks)

### Write public and private media

Write a new file to an authorized library with a named disk and optional
visibility. Omitted visibility defaults to private.

```go
file, err := manager.StoreWithOptions(ctx, library, "scan.png", "image/png", reader, media.StoreOptions{
	Disk: "uploads", Visibility: storage.VisibilityPublic,
})
```

Notes accepts a canonical raster at `POST /api/notes/:id/public-images` from
the note owner. Follow its `Location` header to read the image without a
session. Delete it through the owner's normal attachment route. File
permissions or bucket ACLs apply at write time. The Notes read route checks
the saved visibility and note association before serving the raster. Run
`-migrate` to add the private default for existing file rows.
[Shared visibility contract](contracts/README.md#write-public-and-private-media)

### Choose managed upload types

Use `media.ImageUploadKinds()`, `media.DocumentUploadKinds()` and
`media.UploadAccept`. Pass the selected kinds to the upload route and use its
documented `x-db3-upload` extensions and byte limit in the chooser.

In Notes, sign in and open **Installed apps**. Choose a workspace with
Workspace Notes enabled and open **Memo**. Choose and upload a file under
**Workspace files**, then follow the receipt link to download the private file.
[Shared upload contract](contracts/README.md#choose-managed-upload-types)

Routes can opt into `media.VideoUploadKinds()` for MP4, QuickTime and WebM.
For uploads sent in parts, the Notes workspace routes accept the tus version,
length and offset headers. The server checks the signed-in account and
workspace on each request. A repeated final part returns the stored file receipt.

Set `DB3_NOTES_UPLOAD_DIRECTORY` to a private staging directory reachable by
each Notes web process when running across hosts. The default is
`db3-notes-uploads` under the host's temporary directory. Upload sessions
expire after a day. Finalized files stay on their recorded storage disk.

### Stream directly to a workspace disk

Use `apps.NewStreamRouteUpload` with `apps.StreamUpload` when the app
owns the destination. `Accept` checks the caller's disk and path before
uploading. `Write` reads the bounded stream through EOF and returns the
receipt. Use `ServeStreamRouteUpload` and `ServeResumableStreamRouteUpload`
for one-request and resumable uploads. A route can accept every file name
or declare allowed kinds and override their limits with `WithTypeLimits`.

In Notes, the workspace's `/storage/file` action writes the chosen disk
and path. Omitting the path uses the file name. The `/storage/import`
action takes text up to 64 KiB and PDF up to 128 KiB. Both actions send
the whole file to the same writer after the final part. A committed receipt
can be replayed. If a process fails before saving the receipt, the writer can
run again. Notes publishes by replacing the file at the authorized path.
[Shared disk upload contract](contracts/README.md#stream-directly-to-a-workspace-disk)

### Discover storage disks

Run `app().call('storage:disks', null)` in the Notes console to list declared
names and the default for new writes. Use `disks.DiskNames()` for bound
instances. [Disk inventory contract](contracts/README.md#discover-storage-disks)

### Register a custom storage provider

Pass app and host declarations to `storage.ConfigureDisks`. Use
`disks.RegisterDriver(name, factory)` to open disks on first lookup. Use
`disks.SetDisk(name, instance)` to replace a binding for future calls.
Notes supports the `notes-archive` driver with an `archiveRoot`.
[Provider contract](contracts/README.md#register-a-custom-storage-provider)

### List stored files

Use `FileDisk.List(ctx, folder, deep)` to consume a named disk's entries.
`Entry.ByteSize()` distinguishes a reported zero from an unavailable size.
In the Notes console, open the same disk with a bounded preview.

```js
await app().call('storage:list', { disk: 'archives', path: 'exports', deep: true })
```

Local listings omit size. S3 lists file sizes and available modification times.
[Listing contract](contracts/README.md#list-stored-files)

### Inspect and publish local files

Stage `exports/draft.json` on the `archives` local disk in `DB3_STORAGE_DISKS`.

```go
archive, err := disks.FileDisk("archives")
if err != nil {
	return err
}
entries := archive.List(ctx, "exports", true)
draft, err := storage.ReadBytes(ctx, archive, "exports/draft.json", 64_000)
if err != nil {
	return err
}
if err := archive.Copy(ctx, "exports/draft.json", "exports/mirror.json"); err != nil {
	return err
}
err = archive.Move(ctx, "exports/draft.json", "exports/current.json")
```

Copies and moves preserve the source's Unix permissions when replacing a file.
In the Notes console, pass `operation: 'read'` and `maxBytes` to `storage:local` for text.
[Read contract](contracts/README.md#read-stored-bytes-and-text) ·
[Shared local disk contract](contracts/README.md#inspect-and-publish-local-files)

### Use portable storage paths

Both `exports/./note.json` and `exports/note.json` open the same file.
Local and S3 operations check each segment before using the resolved key.
Use `ReadStored` for an exact key from authorized retained metadata.
[Shared key contract](contracts/README.md#use-portable-storage-paths)

### Back up an application database

Give the MariaDB worker `mariadb-dump`, a private `DB3_NOTES_BACKUP_DIR`
and `DB3_NOTES_BACKUP_CLIENT_FILE` pointing to its client options.

```sh
go run ./cmd/db3-notes queue:dispatch demo.database-backup \\
	'{"backupId":"01KD2SGVR00000000000000001","createdAt":"2026-12-12T09:30:00.000Z","trigger":"manual"}' \\
	--queue=notes-backups
go run ./cmd/db3-notes queue:work --once --queue=notes-backups
```

[Shared backup contract](contracts/README.md#back-up-an-application-database)

### Serialize durable work

Registration trims name whitespace. Saved names match exactly. After
validation, a `*sql.DB` pool admits up to eight distinct record lookups.
Repeated references share one record. Transactions and dedicated connections
read serially. Notes checks ownership before rendering a preview.
Saved object validation follows array-index order, then authored property order.
Ordinary numbers use binary64 precision. Keep exact larger integers as
decimal strings. Numeric record IDs must be safe integers.
Numeric overflow and excessive nesting fail at the affected field.

```go
envelope, err := serializer.Serialize(request)
restored, err := serializer.Deserialize(ctx, payload, pool)
```

[Go reference](serialization/README.md) ·
[Shared serializer contract](contracts/README.md#serialize-durable-work)

### Upload larger Notes attachments

Set the [startup limit](#read-application-configuration). Send the file to the
owned attachment route. The S3 disk streams parts and confirms the object
before Notes adopts it.
[Notes attachment contract](contracts/README.md#notes-attachment-disks) ·
[Shared multipart contract](contracts/README.md#write-a-multipart-s3-object)

### Preview private images

Open an owned attachment's `/image?w=640` route. Configure `WithImageVariants`
with `media.ImageVariantOptions` and `raster.Variant`. Call
`RenderImage(ctx, library, id, 640)` and close the reader.
[Shared image contract](contracts/README.md#preview-private-images)

### Reconstruct uploaded images

Post to `/api/notes/:id/attachments/image` to place a reconstructed image in
the note's private tree. Configure `manager.WithImageReconstructor(raster.Reconstruct)`
and call `StoreReconstructedVisibleImage` with the authorized library, reader
and source limit. Set the disk and placement with `media.ReconstructedImageOptions`.
[Shared reconstruction contract](contracts/README.md#reconstruct-uploaded-images)

### Read spreadsheet pages

Pass an authorized library and managed file ID to `media.Manager.ReadRows`.
Rows start at 1. Use `More` to request another page, or set `Count` to zero
to check whether a row exists at or after `From`.

```go
sheet := "Sales"
page, err := manager.ReadRows(ctx, library, fileID, media.RowsInput{
	Sheet: &sheet, From: 2999, Count: 3,
})
```

[Shared spreadsheet pages](contracts/README.md#read-spreadsheet-pages)

## Realtime

### Publish a committed application event

Keep one `events.Events` per running app. Register at startup and defer the
unsubscribe function to shutdown. This Notes listener runs after the save commits.

```go
removeListener := events.Listen(bus, func(ctx context.Context, event noteCreated) error {
	publishNoteChange(ctx, hub, event.owner, event.id, "created")
	return nil
})
defer removeListener()
return bus.Dispatch(ctx, noteCreated{owner: ownerID, id: noteID})
```

Import `github.com/db3ai/framework-go/events`. A value and a pointer use
distinct registrations.
[Event contract](contracts/README.md#application-events)

### Watch Notes changes

Sign in and connect to `/ws/notes` on the app's HTTP origin. Wait for the
subscription acknowledgement on `notes:{ownerId}` or `note:{noteId}`, then
read the authorized Notes endpoint. Edits send a `changed` invalidation.
On reconnect, subscribe again and reload the latest HTTP state.
[Shared Notes socket protocol](contracts/README.md#notes-realtime)

Mount `websocket.Hub.Handler` on your `net/http` router. A `Session` endpoint
resolves the existing cookie and uses `DefineChannel` with the same current
owner lookup as HTTP. `Public` endpoints use a `connect` frame and have their
own quota. `Token` endpoints read an explicit service token from the
authentication frame. Call `Hub.Close` when stopping your HTTP role.
The hub defaults to 1,000 total sockets, 64 KiB per JSON frame,
128 private subscriptions per socket and a 30-second heartbeat that checks
the current session. Use `Options` to set host quotas. Configure the
application's exact origins even when its HTTP server is behind a proxy.

After saving a note, publish to the owner channel from the writer:

```go
_, err := hub.Publish(ctx, "notes:"+ownerID, "changed", map[string]string{
	"noteId": noteID, "operation": "updated",
})
```

In a separate worker, use `websocket.NewPublisher(receiverURL, secret)`
and publish after commit. The API mounts `Hub.PublishReceiver` on a private
POST route using the same dedicated secret. Its `204` acknowledges the
request. The API checks the subscribers' current access before sending.
[Go WebSocket API](websocket/)

### Connect a browser client

Serve `websocket.BrowserClientSource()` as a same-origin JavaScript module.
In Notes, import `WebSocketClient` from `/notes/websocket-client.mjs` and use
`auth: 'cookie'` with a session endpoint. The rooms page uses the same module.
[Shared browser client contract](contracts/README.md#connect-a-browser-client)

### Bound WebSocket resources

Set a smaller per-process budget for a Notes environment with limited RAM.

```sh
DB3_NOTES_WEBSOCKET_LIMITS='{"maxConnections":8,"maxPendingMessages":4,"maxBufferedBytes":8192,"shutdownTimeoutMs":500}'
```

Set this variable on the web process. In a Go app, set `websocket.Options` on
`websocket.New`. Use `MaxConnections`, `MaxPendingMessages`, `MaxBufferedBytes` and
`ShutdownTimeout` with `time.Duration` for time settings. A customized connection
total uses the framework's public allowance unless explicitly set.
[Shared limits and close codes](contracts/README.md#bound-websocket-resources)

### Watch local session presence

Connect to `/ws/notes/session` in two signed-in tabs to receive your account's
local connection count and committed `notes.changed` messages. Use
`Hub.Presence` and `Hub.OnPresence` to read and observe the count. Use
`Socket.Join` and `Hub.PublishMembers` for controller-owned account groups.
[Shared Notes session contract](contracts/README.md#watch-local-session-presence)

### Collaborate in a room

Open `/notes/rooms.html` after applying the Notes migrations. The lobby
accepts guests, the members room uses your session and the studio also
requires a grant from `POST /api/rooms/studio/join`. For the local demo,
the default code is `draw-together`. Set `DEMO_ROOM_CODE` to change it.

`websocket.Endpoint` sets access and dispatches validated commands.
`Socket.Join` grants live delivery after the history snapshot.
`Hub.PublishMembers` rechecks access before each recipient receives an event.
The Notes store locks the shared room row for writes and publishes chat
and drawings after commit. The web process holds cursors and tab presence.
[Shared room contract](contracts/README.md#collaborate-in-a-room)

### Push results from a separate worker

Start the [Redis Notes launcher](examples/notes-redis/) with `-role=worker`
and `DB3_NOTES_REALTIME_URL`, plus `DB3_NOTES_REALTIME_TOKEN` on both roles.
The worker uses `websocket.NewPublisher` after its Redis job stores a receipt.
Subscribe to `preview.ready` on the owned note and read the result over HTTP.
On `SIGTERM` the worker stops claiming and drains active previews and their
publication attempts.
[Shared worker relay contract](contracts/README.md#push-results-from-a-separate-worker)

### Connect a machine client

Set `DB3_NOTES_MACHINE_GRANT_FILE` on the web role for `/ws/notes/machine`.
Use `websocket.Token` and `Endpoint.Authenticate` to resolve a stable
`websocket.Principal` with fresh account claims.
[Shared machine contract](contracts/README.md#connect-a-machine-client)

### Read and update the inbox

After migrating Notes, sign in and use `GET /api/inbox`. Pass `noteId`
to open the inbox for a note you own. Create a fixed sample notice with
`POST /api/inbox/demo` and select the inbox, toast or banner presentation.
The [Go inbox service](inapp/README.md) accepts scoped messages and publishes
committed changes to the recipient's group on `/ws/inbox`.
[Shared inbox contract](contracts/README.md#read-and-update-the-inbox)

### Deliver while a notice is unread

Set `DB3_NOTES_NOTIFICATION_OUTBOX`, migrate and start Notes on loopback.
Submit a note to `POST /api/notifications/demo`. The [notification service](notifications/README.md)
wakes `-role=all` after commit and drains claimed sends on `SIGTERM`.
Run `-notification-once` for one claim in a separate process.
[Shared notification contract](contracts/README.md#deliver-while-a-notice-is-unread)

### Send a Web Push notification

Enable `DB3_NOTES_WEB_PUSH=1` with the same `APP_KEY` and `APP_ORIGIN` on
the web and worker processes. Migrate, start the web role and sign in.
Save a note, then open **Device notifications** to enrol this browser and
queue a review notice. Run the worker command from the same app directory.

```sh
./bin/db3-notes -migrate
./bin/db3-notes -role=web
# In a second terminal with the same settings
./bin/db3-notes -notification-once
```

Include `push.Migrations()` in application migrations. Initialise
`push.New(pool, encryption, push.Options{AppOrigin: origin})` with the
app's security key. Give the browser `service.PublicKey()` for enrolment
and pass the browser subscription to `service.Subscribe` using the
authenticated user's ID. Bind device removal to the same account.

```go
accepted, err := service.Send(ctx, userID, push.Message{
	Title: "Note ready", Body: "Open your saved note.", Href: "/", Tag: "notes",
}, push.SendOptions{})
```

Register `notifications.PushDriver(service)` under `push` to reuse the
unread gate. Use `notifications.RenderPush` in the channel renderer to
inherit the inbox subject when the message leaves its tag empty.
[Shared Web Push contract](contracts/README.md#send-a-web-push-notification)

### Send an Intercom notification

Set `INTERCOM_ACCESS_TOKEN` and set `INTERCOM_ADMIN_ID` for direct messages.
Save a Notes account, then run the operator command with a JSON request.

```sh
./bin/db3-notes notes:intercom < notification.json
```

In application code, construct `intercom.New(intercom.Options{...})` and call
`Send` for an event or `SendMessage` for a direct message. Pass the request or
job context to preserve cancellation. Use `INTERCOM_EXTRA_CA_FILE` for an
explicit private TLS root. Notes resolves the saved account and
confines action links to its configured `APP_ORIGIN`.
[Go adapter](intercom/README.md) ·
[Shared Intercom contract](contracts/README.md#send-an-intercom-notification)

## Workflows

The [queue package](queue/queue.go) supports durable dispatch, delayed
availability, a committed ID and a leased attempt. Call a worker's
`ProcessOne` to execute one registered job version and persist its success or
retry. The application selects the trigger and concurrency. Treat job effects as
at-least-once and use an application idempotency key for external writes.

### Configure a mail transport

Set `MAIL_TRANSPORT` and `MAIL_FROM`. Construct the app's sender with
`mail.NewFromEnv(os.Getenv, fallback)`.
[Shared mail settings](contracts/README.md#configure-a-mail-transport)

### Send transactional mail

Use `notifications.Service.SendRecord` for an immediate send with a history row.
[Shared mail contract](contracts/README.md#send-transactional-mail)

### Preview metered usage

After migration, record and preview usage against `db3/billing.json`.

```sh
./bin/db3-notes notes:usage:start workspace worker worker.small 2026-12-01T00:00:00Z
./bin/db3-notes notes:usage:preview workspace 2026-12-01T03:00:00Z
```

[Go metering API](billing/README.md) · [Shared metering contract](contracts/README.md#preview-metered-usage)

### Collect metered invoices

Apply the Notes migration and record usage before closing a UTC billing
month. The local simulator uses a JSON file per operation and records the
amount and native invoice history in the Notes database.

```sh
DB3_NOTES_INVOICE_SIMULATION=1 ./bin/db3-notes notes:invoices invoice.json
```

[Shared invoice example](contracts/README.md#collect-metered-invoices) · [Billing API](billing/README.md)

### Open Stripe billing

Configure the API key, then run the hosted setup, portal or close input.

```sh
DB3_NOTES_INVOICE_PROVIDER=stripe ./bin/db3-notes notes:invoices setup.json
```

[Shared Stripe contract](contracts/README.md#open-stripe-billing)

### Buy a credit pack with Stripe

Run a configured pack purchase for an owner or a named wallet. The signed
Checkout callback grants the credits. Use `credit-purchases` to read history.

```sh
DB3_NOTES_INVOICE_PROVIDER=stripe ./bin/db3-notes notes:invoices pack.json
```

[Shared credit pack example](contracts/README.md#buy-a-credit-pack-with-stripe)

### Buy a pack with a saved card

Pass an owner-scoped purchase key and reuse it to resume the same invoice.

```sh
DB3_NOTES_INVOICE_PROVIDER=stripe ./bin/db3-notes notes:invoices purchase.json
```

[Shared saved-card example](contracts/README.md#buy-a-pack-with-a-saved-card)

### Start a billing plan

Select Notes Basic from the trusted console, or open Stripe Checkout for the
first month of Notes Pro. Use `plan` to read the active selection and
`set-plan` with `null` to cancel. Credits already issued last through their period.

```sh
DB3_NOTES_INVOICE_SIMULATION=1 ./bin/db3-notes notes:invoices select-plan.json
DB3_NOTES_INVOICE_PROVIDER=stripe ./bin/db3-notes notes:invoices checkout-plan.json
```

Verified payment activates Notes Pro and grants credits. Metered billing
starts on the corresponding UTC day in the following month. Set
`DB3_NOTES_PLAN_STARTED_FILE` on the web role to record the latest activation
through a post-commit listener.
[Shared plan inputs and behavior](contracts/README.md#start-a-billing-plan)

### Check billing standing and spend

Use `account` to read the saved card and grace deadline. Run `spend` with a
signed monthly cost change to check a creation or resize.
[Shared billing policy example](contracts/README.md#check-billing-standing-and-spend)

### Receive signed invoice events

Set `DB3_NOTES_STRIPE_WEBHOOK_SECRET` to enable the callback. Add
`DB3_NOTES_STRIPE_API_KEY` for Checkout, saved-card and reversal events.
[Webhook contract](contracts/README.md#receive-signed-invoice-events)

### Run a Redis-backed queue

Use the optional `github.com/db3ai/framework-go/queue/redis` module to enqueue
independent jobs against an application Redis or Valkey prefix. Register
handlers with `redis.NewWorker` and call `Run` with a shutdown context. Notes'
transactional workflow and AI examples use the MariaDB queue.
Workers receive the saved payload unchanged.
In a generated Notes project, build the optional runner with
`go -C examples/notes-redis build -mod=readonly -o ../../bin/db3-notes-redis .`
after creating `bin/`. It uses the editable Notes app and the packaged adapters.
[Go Redis queue guide](queue/redis/README.md) ·
[Shared Redis queue contract](contracts/README.md#shared-redis-queue)

### Generate a background job

Run `./bin/db3-notes queue:make-job ReviewSavedNoteJob`. Implement the handler
under `jobs/` and bind its job type and handler in your app definition's
`Jobs` and `JobHandlers`. Rebuild before dispatch.
[Shared generation contract](contracts/README.md#generate-a-background-job)

### Dispatch a job from the console

Install the Notes workspace summary before submitting it.

```sh
go run ./cmd/db3-notes queue:dispatch demo.refresh-workspace-summary '{}' --queue=notes-scheduled --tries=3
go run ./cmd/db3-notes -workspace-summary-once
```

The receipt identifies the delivery. `--delay` takes seconds. The payload is
a JSON object and defaults to `{}`.

Configure the Notes realtime relay in both roles to wake an idle worker after
commit. A relay failure leaves the delivery queued.

[Go producer command reference](queue/README.md#dispatch-a-job-from-the-console) · [Shared dispatch contract](contracts/README.md#dispatch-a-job-from-the-console)

### Declare jobs in a feature app

Declare the job name and payload version in `apps.Definition.Jobs` and attach
its callback under the same key in `JobHandlers`. The callback receives
`apps.JobContext` with the host database and the app's started service.
Use `RunRecorded` for deliveries created through an app's `RecordedJobs` factory.

Build and install the feature. Notes starts a MariaDB pool for the `default`
queue in its worker role when an installed app contributes a handler.
Use `queue:work --queue=NAME` for another queue. Add a `scheduler.Definition`
to `Schedules` for recurring work. Use `scheduler:list` to find the installed
schedule and `scheduler:run note_labels.refresh` to queue an extra delivery.

[Go app reference](apps/README.md#declare-jobs-and-schedules) · [Shared app job contract](contracts/README.md#declare-jobs-in-a-feature-app)

### Configure job retries

From a Notes handler with the workspace summary enabled, submit a delivery
with its own backoff and retry window. Here `work` is the application's
`*queue.Queue` from `github.com/db3ai/framework-go/queue`.

```go
id, err := work.Dispatch(ctx, "notes-scheduled", "demo.refresh-workspace-summary", 1, []byte(`{}`), queue.Options{
	MaxAttempts: 4,
	Backoff: &queue.RetryBackoff{
		Strategy: queue.BackoffExponential, InitialSeconds: 6, MaxSeconds: 24, Jitter: true,
	},
	RetryFor: time.Hour,
})
```

The worker uses the accepted policy. An ordinary failure ends the delivery
when another attempt would miss its deadline. Return `&queue.RetryLater{Delay: delay}`
to defer work without spending a try. Set `RetryFor` on `RetryFailed` options
to give a replacement a fresh deadline. Apply `queue.Migrations()` before
starting the updated worker.
[Shared retry contract](contracts/README.md#configure-job-retries)

### Inspect failed deliveries

`go run ./cmd/db3-notes queue:failed --limit=25` lists recent failures as JSON.
For Redis, run the Redis-enabled Notes executable. `work.FailedJobs(ctx, 25)`
returns full MariaDB records for authorized application code. Apply the
queue migration to record terminal times for new failures.
[Shared failure contract](contracts/README.md#inspect-failed-deliveries)

### Replay a failed queue job

After repair, call `RetryFailed` with the authorized source queue and failure ID.

```sh
go run ./cmd/db3-notes queue:retry "$FAILED_JOB_ID" --tries=3 --delay=60
```

```go
replacementID, err := work.RetryFailed(ctx, "notes-review", failedID, queue.RetryOptions{
	Queue: "notes-repair", MaxAttempts: 3,
})
```

`Job.RetryOf` links the replacement to its original failure.
[Shared queue replay contract](contracts/README.md#replay-a-failed-queue-job)

### Chain queue jobs

Supply the expected count and run one step at a time. Correct a failed check
before replay. On Redis, completing a step releases its successor in the same operation.

```sh
go run ./cmd/db3-notes queue:chain-summary 3
go run ./cmd/db3-notes queue:work --once --queue notes-summary-chain
```

[Shared chain contract](contracts/README.md#chain-queue-jobs)

### Batch queue jobs

`queue:batch-summary 3` queues a check and summary independently. Run a worker
on `notes-summary-batch`.
[Shared batch contract](contracts/README.md#batch-queue-jobs)

### Cancel a waiting delivery

Use the delivery ID returned by `queue:record-summary`. Cancellation
preserves the input and earlier attempts. Retry the same Redis delivery ID
if the history update fails.

```sh
go run ./cmd/db3-notes queue:cancel-delivery DELIVERY_ID
```

For Redis, run this command with the launcher in `examples/notes-redis`.

[Shared cancellation contract](contracts/README.md#cancel-a-waiting-delivery)

### Prune recorded job history

After migrating Notes, run the cleanup command. It prints the count of expired runs.

```sh
go run ./cmd/db3-notes queue:prune-runs
```

[Shared retention contract](contracts/README.md#prune-recorded-job-history)

### Queue a Notes preview

Apply the Notes migrations from the checkout root, then use the optional
Redis launcher with a private Redis or Valkey URL and a dedicated prefix.

```sh
go run ./cmd/db3-notes -migrate
cd examples/notes-redis
DB3_NOTES_QUEUE_URL=redis://127.0.0.1:6379 \
DB3_NOTES_QUEUE_PREFIX=notes_dev \
go run .
```

Submit `POST /api/notes/{id}/previews` with the signed-in session and
configured origin. Read the returned ID at `GET /api/notes/{id}/previews/{preview}`.
The worker reads the saved note and retains its preview for ten minutes.
Use `DB3_NOTES_QUEUE_WORKERS=0` on an HTTP producer paired with a separate
Notes process using the same database, Redis URL and queue prefix.
[Shared preview request and response](contracts/README.md#notes-queued-preview)

### Replay a Redis queue failure

After correcting the cause of a failed preview, point the queue console at
the Redis URL and prefix used by the Notes preview worker. Use the failed
delivery's ID and read the replacement through the same owner-scoped preview
route. The original failure remains available for inspection.

```sh
cd examples/notes-redis
QUEUE_DRIVER=redis QUEUE_REDIS_URL="$DB3_NOTES_QUEUE_URL" \
QUEUE_REDIS_PREFIX="$DB3_NOTES_QUEUE_PREFIX" go run . queue:retry "$FAILED_JOB_ID"
```

Use `--queue`, `--delay` or `--tries` to select a destination queue, initial
delay or new attempt budget. `driver.RetryFailed` exposes the same operation
through the optional Redis adapter.

[Go Redis queue reference](queue/redis/README.md#replay-a-retained-failure) · [Shared Redis replay contract](contracts/README.md#replay-a-redis-queue-failure)

### Preview Notes workflows

Run the shared Notes workflow preview with its version 2 definition file.

```sh
go run ./cmd/db3-notes -workflow contracts/fixtures/note-intake.flow.json
```

Send `POST /api/notes/{id}/workflow-preview` with the same Origin and session
used for writes. Send `{}` for a private preview or `{"visibility":"summary"}`
to request a model call. The preview uses the saved note and returns an
`output` object. A provider failure follows the review branch. The reusable
`flows.Compiler` checks the graph and `Graph.RunInline` runs its branches,
joins and references within the request lifetime.
[Flow definition](contracts/fixtures/note-intake.flow.json)

For work that must survive a restart, use `flows.NewDurable` with the same
compiler and SQL pool. Call `Migrate` during setup and `Start` to store an
immutable definition snapshot and accept its first jobs. Call `ProcessOne`
from a bounded worker. `Read` returns the durable run and per-step outcomes.
Authorize reads at the application boundary. A joining step becomes eligible
after every predecessor decides its exit. Queue completion and flow progress
commit in the same transaction. The worker invocation also recovers exhausted
deliveries after it encounters an empty queue.
[Durable flow test](flows/durable_test.go)

`Replay` can use the original snapshot, select a newer definition with the
same flow ID, or accept different input. The new run retains its source and
its link to the historical run.

Set `DurableOptions.ResolveFlow` to look up current child definitions by name.
A `flow.run` step waits for the child's outputs. Its `NestedRunID` links to a
child whose `ParentRunID` and `ParentStep` identify the caller. A `flow.start`
step returns `runId` as soon as the detached run is accepted. Use the child's
input names as the step's `config` keys. A child's final failure follows the
waiting step's `error` exit when one exists. Call `CheckDefinition` before
saving source in your catalogue to report unresolved names and invalid
input keys. Awaited chains admit eight runs including the root. Keep
credentials in the block that uses them because run inputs are persisted.
[Shared Notes child flows](contracts/fixtures/notes-child-flows.json)

```go
service, err := flows.NewDurable(pool, compiler, flows.DurableOptions{
	ResolveFlow: catalogue.FindByName,
})
```

### Run a queue worker from the console

Point the console at the Redis prefix used by the Notes preview producer.
Run a one-shot check from the optional Redis launcher with the Notes database
configured.

```sh
cd examples/notes-redis
QUEUE_DRIVER=redis QUEUE_REDIS_URL="$DB3_NOTES_QUEUE_URL" \
QUEUE_REDIS_PREFIX="$DB3_NOTES_QUEUE_PREFIX" go run . queue:work --queue=notes-previews --once
```

Use `--queues` for a comma-separated list or `--queues='*'` for discovery.
`--exclude-queues` removes exact names. Without an explicit selection, the
worker uses its `DB3_QUEUES` profile, then `QUEUE_NAME` or `default`. An empty
profile requires an explicit selection. Use `--pool=previews,preview-repair`
to run both checked-in pools in one process. Use a single pool with `--once`.
The continuous worker drains its admitted attempts on shutdown. For unattended
service use, run the compiled executable so the supervisor signals it directly.

[Shared worker contract](contracts/README.md#run-a-queue-worker-from-the-console)

### Run a MariaDB worker from the console

Check one delivery against the migrated database with workspace summaries enabled.

```sh
QUEUE_DRIVER=database go run ./cmd/db3-notes queue:work --queue=notes-scheduled --once
```

Use `--queues`, `--exclude-queues` or `--queues='*'` to select queues.
`--pool=summaries,summary-repair` starts two pools. Omit `--once` to keep them
running. Share `DB3_NOTES_REALTIME_TOKEN` across web, producers and workers,
and point producers and workers to the Notes relay with `DB3_NOTES_REALTIME_URL`.
Workers check at startup, at stored deadlines and after reconnecting to the relay.

[Shared MariaDB worker contract](contracts/README.md#run-a-mariadb-worker-from-the-console)

### Recover from a database outage

Continuous MariaDB workers back off for up to four seconds between failed
connection attempts. The combined Notes role keeps serving readiness and
resumes queued work when the database returns.
[Recovery case](contracts/README.md#recover-from-a-database-outage)

### Configure a worker pool

The Notes launcher declares `queue.WorkerPool` values with queue selection,
slot count, a `time.Duration` interval and optional `Stagger`.

```sh
QUEUE_DRIVER=database go run ./cmd/db3-notes queue:work --pool=summaries,summary-repair --name=notes-worker --interval=500 --max-jobs=2
```

Use `WorkerPool.MaxJobsPerTick` and `pool.WithName(command.Name)` in an embedded
host. Apply queue migrations before reading `work.WorkerRecords(ctx, 90*time.Second)`.
Inspect `Concurrency`, `ActiveJobs`, `Processed` and `Failed` in the observation.

[Shared worker settings](contracts/README.md#configure-a-worker-pool)

### Run combined or separate roles

For migrated Notes with `DB3_NOTES_WORKSPACE_SUMMARY=1` and `QUEUE_DRIVER=database`,
run HTTP and the two-slot summary pool together.

```sh
DB3_NOTES_WORKER_POOLS=summaries ./db3-notes -role=all
```

For separate roles, run the web and worker commands in separate processes.
`scheduler:keep` queues the next occurrences once and exits.

```sh
./db3-notes -role=web
./db3-notes scheduler:keep
./db3-notes queue:work --pool=summaries
```

[Shared process contract](contracts/README.md#run-combined-or-separate-roles)

### Notes webhook

Choose a value for `NOTE_INTAKE_TOKEN` in your server environment and configure
the same MariaDB database for setup and launch.

```sh
go run ./cmd/db3-notes -migrate -workflow-webhooks -workflow contracts/fixtures/note-intake.flow.json
go run ./cmd/db3-notes -workflow-webhooks -workflow contracts/fixtures/note-intake.flow.json
```

The optional host loads the graph at startup. Its worker wakes after an
accepted local delivery or when a queued retry or lease becomes due. A separate
producer process needs its own worker or a shared wakeup. To embed the reusable
host, mount `Durable.WebhookHandler` at `POST /_db3/flows/{flow}/{trigger}` and
provide the application's secret lookup.
[Request and response contract](contracts/README.md#notes-webhook)

### Notes hosted form

The same launch option serves form triggers declared in the workflow file.
Open `/_db3/flows/note-intake/intake/form` in the running Notes app. Send a
note to start the private workflow. In a custom app, mount
`Durable.FormHandler` for GET and POST and pass the settings lookup in
`flows.FormOptions`.
[Hosted form contract](contracts/README.md#notes-hosted-form)

### Schedule a queued job

Apply `queue.Migrations()` and `scheduler.Migrations()` during release.
Bind a calendar to your registered handler's job name and version.

```go
cadence, err := scheduler.EveryMinutes(15)
if err != nil {
	return err
}
scheduled, err := scheduler.New(pool, scheduler.Definition{
	Name: "notes.workspace-summary",
	Job: queue.JobType{Name: "notes.refresh", Version: 1},
	Cadence: cadence,
})
if err != nil {
	return err
}
```

Call `scheduled.Keep(ctx)` at worker startup and use
`scheduled.Worker(handlers, time.Minute, time.Second)` to create the worker.
It advances the schedule before calling the handler. Use `scheduled.RunNow`
for an extra run and `scheduled.History` to inspect its outcome.
To schedule retained work, pass the queue returned by `StartContext.Queue` to
`scheduler.NewWithQueue`.
[Go scheduler reference](scheduler/README.md) ·
[Shared queued schedule contract](contracts/README.md#schedule-a-queued-job)

### Resolve a local scheduled time

Resolve a user's local date and time in the selected IANA timezone before
saving a one-off schedule. Pass `scheduler.RejectTimeChange` to reject skipped
or repeated times. Choose `EarlierTime`, `LaterTime` or `CompatibleTime` if the
application allows it.

```go
import "github.com/db3ai/framework-go/scheduler"

zone := "America/New_York"
instant, err := scheduler.ResolveLocalDateTime("2026-11-01T01:30", zone, scheduler.LaterTime)
if err != nil {
	return err
}
day, err := scheduler.CalendarDateInTimeZone(instant, zone)
if err != nil {
	return err
}
```

```sh
go run ./cmd/db3-notes notes:resolve-local-time 2026-11-01T01:30 America/New_York later
```

The command reports `2026-11-01T06:30:00Z` and the local calendar day
`2026-11-01`. It needs no application database.
[Local scheduled time contract](contracts/README.md#resolve-a-local-scheduled-time)

### Operate the Notes schedule

Migrate with `go run ./cmd/db3-notes -migrate` and install `workspace-summary`
with `apps:install`. Save a note for the hourly summary to count.

```sh
go run ./cmd/db3-notes scheduler:list
go run ./cmd/db3-notes scheduler:run demo.workspace-summary
go run ./cmd/db3-notes -workspace-summary-once
go run ./cmd/db3-notes scheduler:history --limit=1 --status=succeeded
```

Run `queue:record-summary` to retain a count. The same job accepts
`queue:dispatch demo.record-workspace-summary '{"tenantId":"notes-workspace"}' --queue notes-scheduled`.
Run `queue:work --once --queue notes-scheduled` to save the result in MariaDB.

Share `DB3_NOTES_REALTIME_TOKEN`. Point the worker and console's
`DB3_NOTES_REALTIME_URL` to the web role's `/_internal/realtime/publish`
endpoint for post-commit wakeups and reconnect recovery.
[Notes scheduler operator contract](contracts/README.md#operate-the-notes-schedule)

### Notes scheduled workflow

Set `DB3_NOTES_FLOW_FILE=db3/flows` and `DB3_NOTES_WORKFLOW_WEBHOOKS=1` for web,
worker and console. Restart after edits. The optional `note-intake.flow.json`
supplies the inline preview.

Use `scheduler:list` and `scheduler:run flows.note-intake.daily`.
Use `scheduler:run` again after fixing a failed start to create a fresh receipt.
`scheduler:history` keeps outcomes after queue cleanup.
Run `queue:work --queue=notes-workflows` continuously.
In a custom app, set `ScheduledFlows` and `ResolveFlow` and call `KeepSchedules`.
Keep IANA timezone data in the runtime image.
[Scheduled workflow contract](contracts/README.md#notes-scheduled-workflow)

### Edit workflow definition files

Use `flows.NewFileDefinitionStore` to open the application's version 2 source
directory. Read a flow by ID, then pass its returned revision when saving the
updated JSON. Set `CreateOnly` to create a definition only if the ID is absent.

```go
files := flows.NewFileDefinitionStore(directory)
saved, err := files.Write(draftJSON, flows.DefinitionWriteOptions{ExpectedRevision: revision})
```

Check for `flows.ErrDefinitionConflict` with `errors.Is` and reload the graph
before retrying. The returned revision identifies the saved file, and changes
to the flow name retain its original path.
[Shared file definition contract](contracts/README.md#edit-workflow-definition-files)

### Open the Notes Workflow Designer

Set `DB3_NOTES_WORKFLOW_WEBHOOKS=1` and point `DB3_NOTES_FLOW_FILE` to
the app's workflow directory, such as `db3/flows`. Set `APP_ADMIN_USER_ID`
to an existing account with a verified email. Use `APP_ADMIN_EMAIL` to
pin the verified address if desired.

Sign in as that administrator and open `/notes/workflows` within 15 minutes
of signing in. The editor shows blocks registered by this Notes host and
saves version 2 files in the workflow directory. Reopen a flow after a
revision conflict. A saved form edit is available on the next request.
Restart the workflow roles to register changes to the schedule catalogue.
[Shared Workflow Designer contract](contracts/README.md#open-the-notes-workflow-designer)

### Inspect and replay Notes workflow runs

In the Workflow Designer, choose **Test run**, enter the workflow inputs and
select **Start run**. A worker executes the saved version. Choose **Refresh
runs** to see its progress. The Runs tab lets you search by run ID or input and
filter by status. Open a run to see the saved graph, step attempts and timeline.

**Replay original** uses the accepted definition. **Replay latest** uses the
current file with the same flow ID. Both reuse the saved inputs and create a
new run linked to the earlier one. The Runs API can replay the original even
after the workflow file is withdrawn.
[Shared run contract](contracts/README.md#inspect-and-replay-notes-workflow-runs)

### Run an agent in a workflow

Set `DB3_NOTES_FLOW_FILE=db3/flows` with durable workflows enabled. In the
Notes Workflow Designer, open **Triage a note** and start a test run. The
`agent.run` step asks `note-review` to classify the note and count its words.
Refresh the run to see the selected branch and the linked agent conversation.
[Shared agent workflow contract](contracts/README.md#run-an-agent-in-a-workflow)

### Recover an expired job

`Queue.Claim` gives an abandoned job a new lease, including when the
previous claim used its last ordinary try. Use `Finish` to record the
result. Ordinary failures apply the configured `MaxAttempts`, and
`Transaction.Defer` restores a try. The old lease loses write access.

If MariaDB rejects a claim because the row changed after it was read, the
queue starts a fresh claim transaction. The handler runs once the lease commits.
[MariaDB snapshot isolation](https://mariadb.com/resources/blog/isolation-level-violation-testing-and-debugging-in-mariadb/)

Set `queue.Options.FailOnExpiredFinalAttempt` to end an abandoned final
attempt. `flows.DurableOptions` exposes the same flag for workflow jobs.
Run the explicit queue migration when upgrading. Previously accepted rows
keep their expiry policy and dispatch receipts.
[Expired worker contract](contracts/README.md#recover-an-expired-worker-attempt)

## Cloud

### Configure application logs

Set `PLATFORM_LOG_FILE` and `PLATFORM_LOG_FORMAT=json`.
Set `RouteContract.SecretInput` and mount with `route.WithInputPrivacy(handler)`
to hide the route's request body.
Use `logging.Options.Transports` for per-destination levels. Set
`DB3_NOTES_LOG_DIRECTORY` to try the Notes journal and
`DB3_NOTES_NOTIFICATION_OUTBOX` for local error mail.
[Logging settings and request correlation](contracts/README.md#application-logging)

### Check application readiness

Notes `/health` returns 200 for `ok` or `degraded` and 503 for `unhealthy`.
Protected 503s carry a support reference.

```go
checks, err := health.New(health.Options{})
if err != nil {
	return err
}
if err := checks.Register("database", health.DatabaseCheck(pool)); err != nil {
	return err
}
mux.Handle("GET /health", checks)
```

Import `github.com/db3ai/framework-go/health`. Checks should honor their context
deadlines. Existing Go Notes profiles can continue using `/healthz`.
[Readiness contract](contracts/README.md#application-readiness)

### Inspect a database queue

In Cloud's **Developer** tab, open the jobs process and select a queue's failed count.
[Cloud queue contract](contracts/README.md#inspect-a-database-queue)

### Inspect reverse proxy routes

Use `network.ParseNginxRoutes` to read upstreams and server locations.
Notes reports routes and upstream roles from standard input.

```sh
printf 'server { location / { proxy_pass http://notes:3000; } }' | go run ./cmd/db3-notes notes:proxy-routes
```

[Proxy route contract](contracts/README.md#inspect-reverse-proxy-routes)

### Run release roles locally

Build `./cmd/db3-notes` and configure `DB_HOST`, `DB_PORT`, `DB_USER`,
`DB_PASSWORD` and `DB_DATABASE`. An explicit `DB3_DATABASE_DSN` takes precedence.
Use `APP_ORIGIN` for the browser-facing origin and `HOST` and `PORT` for the listener.
Public releases use an HTTPS origin. Private db3 Cloud environments can use
their assigned internal service origin. Local HTTP still binds to loopback.

```sh
go build -o bin/db3-notes ./cmd/db3-notes
./bin/db3-notes -migrate
./bin/db3-notes -role=web
```

The web role serves readiness checks and can submit jobs. Use a separate
`./bin/db3-notes -role=worker` with the same database and at least one configured
queue, or run the default combined process. The root `db3.app.json` selects
the combined process and a durable attachment disk. The image builds on the
builder's architecture and cross-compiles for the target. It uses two parallel
package builds by default. For a smaller local builder, use `docker build
--build-arg DB3_BUILD_JOBS=1 .`. Its runtime contains the native executable,
certificates and time zone data. The shared image case exercises both process
layouts on ARM64 and emulated AMD64.
[Go release profile](db3.app.json) · [Shared release cases](contracts/README.md#cloud-release-roles)

### Open in Dock

Build and migrate Notes with the commands above. Save the application settings
in `.env`, choose **Add project** with this folder and start `web`. The profile
runs `./bin/db3-notes` locally. Open **Agents** to list, run and resume agents,
review saved messages and inspect the latest provider request. Provider attempts
written before the prompt metadata migration show null instructions and an empty tool list.
[Dock project profile](contracts/README.md#dock-project-profile)

### Open in Studio

Open a Cloud environment in Studio on a runner configured for Go. The same
profile compiles Notes, applies its migrations and starts the local `web` role.
Run checks in Studio to rebuild and exercise the new preview with its private
development database. [Studio development contract](contracts/README.md#studio-development-profile)

### List a release's agents

Run `./bin/db3-notes -agents-list` to write the version 1 JSON catalogue.
Use `store.DescribeAgents(specs...)` for file and code declarations. Add any
existing programmatic agents with `ai.DescribeCodeAgent` and assemble the list
with `ai.NewAgentCatalog`. The profile runs the listing as its own release job.
[Agent catalogue contract](contracts/README.md#list-a-releases-agents)

### Expand a schema before replacing the runtime

Mark reviewed compatible assets with `migrations.Expand`. Run `-migrate`
for the Notes host schema. For a newer installed feature, run
`./bin/db3-notes apps:expand note_labels` from the new release before
replacing either role.

The feature's API, dependencies, jobs and schedule bindings must agree with
the serving release. Use the earlier binary's `-migrate-check` to verify
admission on the expanded database. Start it with `-role=web` or
`-role=worker` for binary rollback. Run approved contract migrations through
offline installation after draining the roles.

If expansion is interrupted, `apps:list --json` reports the target as
`expandingTo`. Leave the serving roles running. Inspect and complete the
affected SQL, then use the target build to run
`apps:repair APP OWNER MIGRATION_ID CHECKSUM --applied` and `apps:expand APP`.
[Shared expansion contract](contracts/README.md#expand-a-schema-before-replacing-the-runtime) · [App expansion reference](apps/README.md#expand-a-schema-before-replacing-the-runtime)

### Retire storage across releases

Save the current table snapshot in `before.json`, then remove the field from
`db3/tables`. The retirement plan keeps its storage and makes a required
column optional when new writes would otherwise need to supply it.

```sh
go run ./cmd/db3-notes -schema-owner=db3/tables -schema-plan=before.json \
	-migration-id=20261213000002_retire_review_body -schema-retire
go run ./cmd/db3-notes -migrate
```

Commit the returned `artifact` in `db3/table-migrations` before migrating.
Save its `snapshot` as `retired.json`. Deploy the retirement release and
drain earlier processes that use the old field. Then plan the physical removal.

```sh
go run ./cmd/db3-notes -schema-owner=db3/tables -schema-plan=retired.json \
	-migration-id=20261213000003_drop_review_body -schema-drop-retired
```

Commit the cleanup artifact and apply it with `-migrate`. The database requires
the earlier retirement step for upgrades. Fresh installs can apply both.
[Shared retirement contract](contracts/README.md#retire-storage-across-releases)

### Reverse an authored app migration

Use the installed release and drain and stop its web and worker roles. For a
release of `workspace-summary` with a reviewed `Down` asset authored before
installation, disable the feature and explicitly authorize the reversal.

```sh
./bin/db3-notes apps:disable workspace-summary
./bin/db3-notes apps:rollback workspace-summary --allow-contract
./bin/db3-notes apps:install workspace-summary
```

Review which data the reversal removes. If interrupted, inspect the schema
and the exact owner, migration ID and checksum in `db3_go_migrations`.
Use `apps:repair workspace-summary OWNER MIGRATION_ID CHECKSUM --rolled-back`
after verifying the reversal, or `--restored` after verifying a restoration to
the applied schema. Reinstall once the resulting history is clear.
The bundled scheduler index has no authored reversal. The process test adds a
reversible asset in a disposable release.
[Go app reference](apps/README.md#reverse-an-authored-app-migration) · [Shared authored reversal](contracts/README.md#reverse-an-authored-app-migration)

## AI

### Configure coding tools

From the app root, run `./bin/db3-notes db3-agents --update` to refresh its
framework block. Use `--instructions` to read the installed Go guide.
[Shared guidance contract](contracts/README.md#configure-coding-tools)

### Add your own AI key

Set `OPENAI_API_KEY` in the server environment. Set `OPENAI_MODEL` to choose
the OpenAI model. The default is `gpt-4.1-mini`. Use `OPENAI_BASE_URL` or
`DB3_AI_BASE_URL` for a trusted HTTPS endpoint override.
Ordinary agent turns use Chat Completions. Direct summaries and document
turns use Responses. Set
`DB3_AI_CA_FILE` for an internal provider with a private CA. Call
`POST /api/notes/{id}/summarise` for a note you own. The response
contains a `text` field. The application integration test simulates the
external provider.

`ai.Agent` takes a provider, model, instructions and explicit application
functions. Its callbacks enforce permissions and validate model arguments.
[Native tool API](ai/agent.go) · [Round-trip test](ai/chat_test.go) · [Shared provider credentials contract](contracts/README.md#add-your-own-ai-key)

### Configure AI provider failover

Set `AI_PROVIDER_CHAIN=openai,openrouter` on web and worker processes.
Give each account its own key. Set `OPENROUTER_MODEL` for the backup's
default model.
Use `AI_PROVIDER_DISABLED` to remove a provider from the selected order.
Incomplete entries are skipped. Direct text and structured calls use
Responses-capable providers. Ordinary agent turns can also use the registered
Chat Completions providers.

Availability, quota and throttle failures can move a call to the next
eligible account before any assistant output is visible. Authentication,
invalid requests and context-limit failures stop the attempt. A running
agent keeps its selected provider for tool follow-ups.

In your own app, build an ordered `ai.ProviderChain` from `ai.ProviderRoute`
entries. Share the chain among agents and `ai.NewTextService`.
[Go provider reference](ai/provider_chain.go) ·
[Shared provider failover contract](contracts/README.md#configure-ai-provider-failover)

#### Select providers for a call or agent

Set `DB3_NOTES_SUMMARY_PROVIDERS` or `DB3_NOTES_ASSISTANT_PROVIDERS` to
give that Notes feature an ordered, server-owned selection. Each entry names
a configured provider and can pin a model. Leaving the setting blank uses the
app's order. An empty array selects OpenAI.

Set `ai.TextInput.Providers` for a direct call. Use
`ProviderChain.WithSelection` to give one agent its own chain.
`NewProviderChainWithDefaults` accepts the available connections and the
default order separately.

```go
selection := ai.ProviderSelection{
	{Provider: "openrouter", Model: "your-summary-model"},
	{Provider: "openai", Model: "your-backup-model"},
}
input.Providers = selection
// For an agent, use the chain returned by chain.WithSelection(selection).
```
[Shared provider selection contract](contracts/README.md#select-providers-for-a-call-or-agent)

#### Set a provider inactivity limit

Use `provider.WithInactivityTimeout(90 * time.Second)` on a configured
`ChatProvider`. Notes reads `DB3_NOTES_AI_INACTIVITY_TIMEOUT_MS`.
[Shared provider contract](contracts/README.md#set-a-provider-inactivity-limit)

#### Use hosted web search

Set `DB3_NOTES_WEB_SEARCH_MAX_CALLS=3` on the web and queue workers to
enable three hosted actions per response for the Notes assistant. Give the
assistant a Responses-capable provider. Saved replies include URL annotations
from the provider. The usage endpoint keeps the known search charges if
the model or another hosted action is unpriced.

If a worker exits while reading a saved note, a replacement can resume the
turn using the recorded search receipts. It needs the same provider
connection, credentials and model. Removing that connection or changing its
credentials stops the interrupted turn and preserves the recorded spend.

Set `Agent.WebSearch` to `&ai.HostedWebSearch{ContextSize: "low", MaxCalls: 3}`.
Apply the AI schema expansion with `db3-notes -migrate` before starting the updated roles.
[Shared hosted search contract](contracts/README.md#use-hosted-web-search)

#### Search a reference file collection

Set `DB3_NOTES_FILE_SEARCH_STORE` on web and workers to a vector store
all Notes users may read. Set `Agent.FileSearch` with
`ai.HostedFileSearch{VectorStoreIDs: []string{store}, MaxResults: 3, MaxCalls: 2}`.
Notes saves file citations and resumes on the same OpenAI account and model.
[Shared file search contract](contracts/README.md#search-a-reference-file-collection)

### Coordinate provider capacity

Run `db3-notes -migrate`. Set `DB3_AI_RATE_LIMIT_SCOPE` to a stable, non-secret
account name on each web and queue process for that provider account. All
processes for that scope use the same MariaDB database. The adapter learns
available requests and tokens from provider headers. Queued turns wait for
the reported reset with their retry budget intact.

In your own app, construct `ai.NewProviderRateLimiter(pool, scope)` after
installing `ai.Migrations()`. Pass the limiter to `ChatProvider.WithRateLimiter`.
The adapter coordinates Chat Completions and Responses as the text family
and keeps separate capacities for embeddings and images.
OpenAI image models use local defaults for missing capacity fields. Tracked
calls save the response quota headers as a private request audit snapshot.
[Go implementation](ai/provider_capacity.go) ·
[Shared provider capacity contract](contracts/README.md#coordinate-provider-capacity)

### Reserve provider budget

Attach an `ai.ProviderBudgetHook` with `ChatProvider.WithProviderBudget`
before registering the connection with your app's provider chain. The hook
sees the selected provider, model, endpoint and outbound JSON with trusted
actor and request attribution. Return a hold with optional replacement JSON
and a deadline. Return an error to deny dispatch.

Persist hold IDs in the application's ledger and settle idempotently from
`ProviderBudgetResult`. It retains failed-response usage and marks missing
or truncated evidence as uncertain. The callback receives an independent
cleanup context after cancellation. Low-level calls can set trusted IDs with
`WithProviderBudgetAttribution`.
[Go provider budget API](ai/provider_budget.go) ·
[Shared provider budget contract](contracts/README.md#reserve-provider-budget)

#### Budget Notes provider requests

Migrate with `db3-notes -migrate`. Set the same `DB3_NOTES_AI_OUTPUT_BUDGET`
on web and workers to cap output tokens per note. Set
`DB3_NOTES_AI_PROVIDER_TIMEOUT_SECONDS` from 1 to 120. The default is 120.

Run `db3-notes notes:provider-budget:reconcile HOLD_ID OUTPUT_TOKENS`
with verified usage for an uncertain or expired pending hold. Repeats
return the recorded amount. Recovery prevents a second provider call
for the saved turn.
For an older pending hold without a deadline, stop the original caller and obtain
its final provider count before running
`db3-notes notes:provider-budget:recover-legacy HOLD_ID OUTPUT_TOKENS`.
[Shared Notes budget workflow](contracts/README.md#budget-notes-provider-requests)

### Spend AI credits

Save a wallet operation to `credits.json`. After migration, run
`./bin/db3-notes notes:credits credits.json`.
[Go credit API](billing/README.md#prepaid-wallets) · [Input examples and credit contract](contracts/README.md#spend-ai-credits)

#### Refill a monthly allowance

Use `credits.SetAllowance` with a wallet and its credit count. Set
`CreditAllowance.Anchor` to follow the customer's renewal date and
`CreditAllowance.Prorated` to prorate its first grant.
[Shared monthly allowance contract](contracts/README.md#refill-a-monthly-allowance)

#### Refill a wallet automatically

Select a pack with `set-auto-top-up`. Set `DB3_NOTES_INVOICE_PROVIDER=stripe`
and the Notes Stripe API key on roles that spend or settle credits.
[Shared top-up example](contracts/README.md#refill-a-wallet-automatically)

#### Charge a queued agent run

Set `DB3_NOTES_AI_CREDITS=1` on Notes web and workers. Fund the owner's
`note:<id>` wallet in bucket `ai`. Set `DB3_NOTES_AI_MAX_CREDITS_PER_RUN`
to cap each run. Use `QueuedAgentOptions.Credits` with a wallet selector
and `QueuedCredits.MaxPerRun` in your own app. Failed and stopped runs settle
saved usage. Queue recovery can retry the debit from the terminal record.
[Queued credit contract](contracts/README.md#charge-a-queued-agent-run)

#### Charge a direct agent run

Attach `AgentCredits` as `Agent.Credits` and run through `ConversationStore`.
Notes uses the same wallet and run cap for direct and queued turns.
[Direct credit contract](contracts/README.md#charge-a-direct-agent-run)

#### Charge provider calls made by tools

Pass the tool's `context.Context` and the trusted actor and scope to
`TextService.GenerateText`, `GenerationService` or `ConversationStore.Run`.
Tracked child work shares the parent hold and receipt. With Notes AI credits
enabled, `summarise_saved_note` uses this path for a separate text request.
[Paid tool contract](contracts/README.md#charge-provider-calls-made-by-tools)

#### Finish cleanup with an empty wallet

Set `AgentCredits.StartsWithoutCredits` for trusted cleanup. The saved work
still accrues a charge. Run `./bin/db3-notes notes:handoff OWNER NOTE [QUEUE_KEY]`
with Notes AI credits enabled.
[Handoff contract](contracts/README.md#finish-cleanup-with-an-empty-wallet)

#### Check the account allowance

Set `DB3_NOTES_AI_ACCOUNT_ALLOWANCE=1` and fund `notes-ai` in bucket `ai`.
Use `ChatProvider.WithAllowance` and supply `UsageCharge` from trusted code.
Suspended accounts fail new admission. Running calls can finish settlement.
[Account allowance contract](contracts/README.md#check-the-account-allowance)

### Track direct AI conversations

Summarise a saved note as text or as structured output with next steps. Pass
its conversation ID to group independent calls.

Create `ai.NewTextService` with your conversation store, provider and default
model. Call `GenerateTextWithResponse` for plain text or `GenerateStructured`
with a named JSON Schema and local validator. Pass a trusted `ai.TextOptions`
value with the owner, scope and feature label. Set `Untracked` for a transient call.
[Go AI reference](ai/text_generation.go) ·
[Shared direct generation contract](contracts/README.md#track-direct-ai-conversations)

### Search saved AI conversations

Call `store.ListPastConversations` and `store.ReadPastConversation` with a
`ConversationReader`, `ConversationFamily` and `ConversationReadPolicy`.
[Shared history contract](contracts/README.md#search-saved-ai-conversations)

### Use earlier conversations in an agent

Set `DB3_NOTES_PAST_CONVERSATIONS=3` on Notes web and workers. For your own
durable agent set `agent.PastConversations = &ai.AgentPastConversations{Recent: 3}`.
[Shared agent history contract](contracts/README.md#use-earlier-conversations-in-an-agent)

### Generate embeddings and illustrations

Set `DB3_NOTES_EMBEDDING_MODEL` or `DB3_NOTES_IMAGE_MODEL` to enable
generation. Save a vector with `retainResult: true`. Illustrations enter
the note's private attachments.

In your own app, construct `ai.NewGenerationService(pool, provider)` after
applying `ai.Migrations()`. Use `GenerateEmbedding` with
`EmbeddingOptions{RetainResult: true}` and `RetainedEmbedding` to resume.
Pass `ImageOptions.Store` to `GenerateImage` to save bytes and return a media
reference to the request audit.
[Go AI reference](ai/generation.go) ·
[Shared Notes generation contract](contracts/README.md#generate-embeddings-and-illustrations)

### Prepare embedding passages

Preview an owned note's passages, then generate or recover a selected
embedding. Passages carry exact text, UTF-16 offsets, headings and token counts.

In your own app, call `ai.ChunkEmbeddingText(text, options)` and pass the
selected `passage.Input` to `GenerationService.GenerateEmbedding`. The Go
package embeds the pinned vocabulary and Unicode classes with its BPE counter.
[Shared passage contract](contracts/README.md#prepare-embedding-passages)

### Find related notes

Configure a 1,536-component model and apply the Notes migrations. Send a
retained `requestId` to `/embedding-index` to index a note, or to `/related`
to rank matches for the same owner and model. `maxDistance` is inclusive.
Use zero for exact cosine matches. Tied matches sort by note ID.

In your own app, declare the field with `db.Vector`, add an owner predicate
and call `WhereVectorSimilarTo` with the field name, a `[]float32` and
`db.VectorSimilarityOptions`. Read each match's computed score with
`record.VectorDistance("distance")`. MariaDB executes the distance query.
[Go vector query reference](db/README.md#query-native-vectors) ·
[Shared related-notes contract](contracts/README.md#find-related-notes)

### Write and open a versioned workspace file

POST `{"path":"reports/brief.md","content":"# Launch brief"}` to
`/api/note-workspaces/{workspace}/files` with the owner session and Origin.
Keep `link` for the file and `version` to pin a revision.

Use `manager.LibraryFor` for the authorized scope in your own app.
Call `manager.StoreItemVersion` with an absolute library path, MIME type
and `io.Reader`. Call `manager.FindItemVersion` with the item ID and an
optional revision before opening the managed file. Import `views.Link`
and `views.Parse` from `github.com/db3ai/framework-go/views`. Notes serves
active content as a private download.

Use `manager.DeleteVersionedItem(ctx, library, itemID)` to release the path
and hide every revision before removing its bytes. Retry failed cleanup by
the original ID. A new write at that path gets a new link.
[Shared workspace file contract](contracts/README.md#write-and-open-a-versioned-workspace-file)

#### Write files from a queued workspace agent

Queue the request with the owner's session and Origin. Run the Notes worker
and read the run receipt. Reuse its `conversationId` to ask for a revision.
The file list's `writtenBy` identifies the writer.

Bind `ai.NewFileViewKind` with an authorized `FileViewKindOptions.Library`.
Pass `views.Instructions(ctx)` and `views.Tools()` to the agent.
`ai.CurrentToolExecution(ctx)` identifies the run for each new revision.

Web edits use `StoreItemVersion`. Agents write receipts with
`StoreItemVersionWithOrigin` and reopen them with `RecoverItemVersion`.
[Shared queued file contract](contracts/README.md#write-files-from-a-queued-workspace-agent)

#### Generate an image in a workspace

Set `DB3_NOTES_WORKSPACE_IMAGE_TOOL=1` on web and workers to let the
workspace agent save a private PNG version under `/generated`.
[Shared image tool contract](contracts/README.md#generate-an-image-in-a-workspace)

### Run a browser computer check

Open a loopback Notes page in a dedicated browser session. Start with a
screenshot, then use viewport coordinates and check the final page.
The application owns the browser and the approval policy.
[Shared browser computer contract](contracts/README.md#run-a-browser-computer-check)


### Run a file-defined agent

The Note Review sample uses `db3/agents/note-review/agent.json` and
`instructions.md`. Read it with `ai.NewFileAgentStore("db3/agents").Read("note-review")`.
Call `stored.Bind(provider, defaultModel, context, registered)` with the
application's provider, trusted context and named tools. Register
`notes.NoteWordCountTool()` for this sample. Pass the resulting agent and the
definition's name to `ConversationStore.Run` for saved history.
Use `ai.FormatAgentFiles(definitionJSON, instructions)` to prepare both files
and their revision for a Git editor.
[Go example with MariaDB](apps/notes/defined_agent_test.go) ·
[Shared file agent contract](contracts/README.md#file-defined-notes-agent)

### Extend an agent in code

Notes declares an `ai.AgentSpec` with `From: "note-review"`. Bind it with
`notes.NoteReviewSpec().Bind(ctx, store, provider, defaultModel, values, registered)`.
The instruction builder receives the rendered file prompt and trusted values.
The tool selector receives registered tools named by the file. Notes keeps
only the word-count tool. A new binding reads the current file revision and
inherits fields the spec leaves unset.
[Notes policy](apps/notes/agent_catalog.go) ·
[Shared override contract](contracts/README.md#extend-an-agent-in-code)

### Give an agent a scoped app route

Use `apps.RouteTools` with `ai.AppAgentTools` inside an agent, or
`apps.RouteMCP` for MCP. Bind fixed parameters from the verified caller
and invoke the same application action.
[Shared scoped tools contract](contracts/README.md#give-an-agent-a-scoped-app-route)

### Use agent skills

Set `DB3_NOTES_ASSISTANT_SKILLS=design-direction` on web and worker roles.
For your own agent, select guides from `ai.BuiltInSkills()` or create them
with `ai.SkillFromFiles`. Set `Agent.Skills` to the list from
`ai.MergeSkills(builtIn, organization, app)`. The agent lists descriptions
and reads selected files through `skill_open`.
[Shared skill contract](contracts/README.md#use-agent-skills)

#### Prepare a coding workspace

Use `ai.WorkspaceSkills(ctx, workspace, "")` to discover project guides. Pass
the merged selection to `ai.InstallSkills(ctx, workspace, skills, cachePath)`.
For an interrupted publication, call `ai.RecoverSkillsInstallation(ctx, workspace, cachePath)`
with exclusive cache access. The app implements `ai.SkillWorkspace` over its runner.
[Shared workspace contract](contracts/README.md#prepare-a-coding-workspace)

### Save or remove an agent

Use `ai.NewFileAgentStore("db3/agents")`. Pass the revision from `store.Read(name)`
to `store.Write(definitionJSON, instructions, &revision)` or
`store.Remove(name, revision)`. Pass `nil` to `Write` to create an agent.
After an interrupted edit, stop workspace writers and call `store.Recover(name)`.
[Shared editing contract](contracts/README.md#edit-an-agent)

### Register queued agent constructors

Install the same constructor and model names in the web and worker roles.
The worker restores the request and checks current resource access.

```go
err := ai.RegisterQueuedAgent(registry, "NoteAssistant", restoreAssistant)
receipt, err := queue.SubmitRegistered(ctx, scope, id, prompt, key, files, assistant)
```

[Go reference](ai/queued_agent_registry.go) ·
[Shared queued agent contract](contracts/README.md#register-queued-agent-constructors)

### Run an agent from the console

```sh
go run ./cmd/db3-notes agents:run note-review --message "Count the words in one two" --context '{"language":"Welsh"}'
```

The command uses the configured provider and migrated database. It writes live
JSON lines and returns a `conversationId`. Pass it as `--conversation` with the
same trusted context to continue.
In your own executable, use `ai.ParseConsoleInvocation`, resolve the requested
agent with `FileAgentStore.BindAgent`, and pass it to `ConversationStore.Stream`.
[Console run contract](contracts/README.md#run-an-agent-from-the-console)

### Preview an agent request

```sh
go run ./cmd/db3-notes notes:handoff-preview OWNER NOTE
```

Use the saved note's owner and ID. Call `agent.PreviewRequest(ctx, message)`
or use `store.PreviewRequest(ctx, agent, scope, message)` for scoped
conversation tools and family descriptions.
[Shared request preview contract](contracts/README.md#preview-an-agent-request)

### Build an agent's model input

Set `Agent.BuildInput` to compose `ai.AgentModelInput.Messages` from trusted
data and `ai.AgentInputContext`. Use `ai.Message.Parts` for ordered user text
and images. Copy `Compacted` to `UseCompactedHistory` when preserving the
provider's opaque history.

```sh
go run ./cmd/db3-notes notes:handoff-preview OWNER NOTE --image=FILE_ID
go run ./cmd/db3-notes notes:handoff OWNER NOTE QUEUE_KEY --image=FILE_ID
```

[Shared input builder contract](contracts/README.md#build-an-agents-model-input)

### Prepare a queued agent and approve its output

Set `Agent.BeforeQueuedRun` for the claimed `ai.QueuedAttempt` and
`Agent.AfterFinalOutput` for the trusted `ai.RunIdentity`. Return a JSON object
to retain `Result.OutputMetadata`. A queued owner can read it with `ReadRun`.
[Shared lifecycle contract](contracts/README.md#prepare-a-queued-agent-and-approve-its-output)

### Observe a queued workspace agent

Set `Agent.OpenQueuedRun` and return `ai.QueuedRunScope` with
`Observe`, `Complete` and `Release`. Use `QueuedAgents.Steer` to submit guidance.
[Shared workspace lifecycle](contracts/README.md#observe-a-queued-workspace-agent)

### Edit workspace files with an agent

Set `DB3_NOTES_CODING_ROOT` and run
`go run ./cmd/db3-notes agents:run note-file-editor --message "Update release.md"`.
Set `DB3_NOTES_SHELL_RUNNER` to an absolute executable path to enable commands.
In an app, register `ai.NewCodingFileEditor` with the disk and
`ai.NewCodingShell` with the workspace runner. Add `ai.NewCodingPlan()` for plans.
For a long build, register both tools returned by
`ai.NewCodingCommands(runner, ai.CodingShellOptions{}, 30*time.Second)`.
The runner receives a context, command and incremental output callback.
Restrict filesystem access and stop child processes when the context ends.
Use `running_command` with the returned ID and action `wait` or `stop`
within that agent run. A new run cannot control an earlier process.

After checking library access, call `manager.DocumentImages(ctx, library, id)`
to read private Word pictures in body order. Repeated references reuse the
first placement. Check `Skipped` before sending the selected pictures to AI.

[Shared coding tool contract](contracts/README.md#edit-workspace-files-with-an-agent)

#### Inspect workspace images

Ask the Notes agent to inspect `shot.png`. A custom agent can register
`ai.NewCodingImageViewer` with a reader and renderer.
[Shared image contract](contracts/README.md#inspect-workspace-images)

### Build a defensive security review agent

Attach a redacted UTF-8 report to a private note. Send a bodyless
`POST /api/notes/{id}/attachments/{fileId}/security-review` from the signed-in origin.
The receipt links the findings to the attachment and its SHA-256.
[Go agent](apps/notes/security_review.go) ·
[Shared review contract](contracts/README.md#build-a-defensive-security-review-agent)

### Notes AI conversation

Ask a question about an owned note using
`POST /api/notes/{id}/conversation`. Send the returned `conversationId` in
the next question. Use the history route to reload the exchange after a
restart. Apply the Notes migration before serving the app.
[Shared request and history contract](contracts/README.md#notes-ai-conversation)

To use the same lifecycle in a custom app, bind `ai.NewConversationStore`
to the application's SQL pool and run its migration. Pass the trusted
user, scope and agent name in `ai.ConversationScope` to `Run` and
`Messages`. A direct turn commits its question before model execution.
Completed tool batches can be reused as history. The store uses the current
writer's lease to fence a response after takeover.
[Go conversation store](ai/conversation.go)

#### Inspect AI usage

Read `/runs/{requestId}/usage` under the owned Notes conversation. The response
shows provider calls, reported token subtotals and the known USD cost.
`completeCostUSD` is null when any call has an unknown cost, or when no calls occurred.
Use `ConversationStore.Usage` from a custom application with its trusted scope.

OpenAI estimates come from the packaged text, embedding and image rates.
OpenRouter and xAI supply billed cost in their response usage. The summary uses
the stored costs for the measured requests. Override text rates with
`ChatProvider.WithTextPrices` using exact model names and per-million USD rates.
For successful queued provider results, `QueuedAgentOptions.Settle` receives
the saved result and usage. Use its `RequestID` as the idempotency key
in your own ledger. A retry resumes this callback from the saved output.
[Shared usage contract](contracts/README.md#inspect-ai-usage)

#### Queue a turn

The Notes executable runs a local AI worker when a provider is configured.
Apply `-migrate` before serving the queue endpoints. In a custom host,
register a resolver by agent name in `ai.NewQueuedAgents`. The resolver
receives the admitted user, scope and agent. Load the current authorized
source at execution time. Call `Submit` to accept work, `ReadRun` to inspect it
and `WorkLocal` to take jobs in the host. Use the same instance for local
producer and worker wakeups. Separate hosts can pass a shared wakeup and the
AI service's `ProcessOne` callback to the SQL queue's `WorkLocal`.

Admission commits the prompt, receipt and SQL queue job together.
A predecessor holds later turns until it ends. Provider retries restore
recorded tool results. Implement `Tool.Recover` to recover an interrupted tool
from application-owned state. An unrecoverable interrupted tool ends its
turn as failed.
[Shared queued conversation contract](contracts/README.md#queue-a-turn)

#### Stop a conversation

`ConversationStore.Stop` uses the trusted user, scope and agent binding to
cancel a running turn and its queued follow-ups in one transaction. Providers
and tools in the same host receive `ai.ErrConversationStopped` through the
context's cancellation cause. The committed stop fences late output in
every process.

For a separate Go worker, set `DB3_NOTES_REALTIME_TOKEN` on both processes
and set the worker's `DB3_NOTES_REALTIME_URL` to the web role's private
`/_internal/realtime/publish` endpoint. The worker also connects to
`/_internal/realtime/control` on that origin. Allow a WebSocket upgrade at
that path when proxying the relay. A new question with a fresh submission key
continues the conversation and wakes the same worker if it is idle.

For multiple web replicas, choose one private web address as the relay. Leave
`DB3_NOTES_REALTIME_URL` blank on that host and point the other web and worker
roles at its private publication URL. Use the same token and MariaDB database
on all roles. Each web replica listens for committed stops and checks its
active turns when it reconnects.

Applications can use `ConversationStore.ObserveSignals` to publish changes
after a stop or queue write commits. Worker hosts call `QueuedAgents.Wake` on
a queue notification and on reconnect. They call
`ConversationStore.ReconcileStops` on a stop notification and on reconnect
to check their own active requests for a committed cancellation.
[Shared stop contract](contracts/README.md#stop-a-conversation)

#### Steer a conversation

Call `QueuedAgents.Steer` with the trusted user, note scope, agent, active
conversation ID, message and idempotency key. Install the AI schema with
`-migrate` before serving the endpoint. Go saves delivered guidance with
the run's checkpoint. The SQL transaction that settles the turn promotes
unread guidance to the same durable queue as ordinary questions.
[Shared steering contract](contracts/README.md#steer-a-conversation)

The replacement worker resumes the active turn from its saved tool and
steering checkpoints after a lease expires. For an older job with the
final-expiry settlement policy, earlier accepted questions go first,
followed by unread guidance from the abandoned turn.
[Expired worker recovery](contracts/README.md#recover-an-expired-worker-attempt)

#### Attach an image to an AI turn

Upload a raster image to the selected note with its image content type.
Send its managed ID in `files` when asking, queuing or steering. Notes calls
`RunWithFiles`, `SubmitWithFiles` or `SteerWithFiles` after checking adoption
and supplies an `Agent.ResolveUserImage` callback scoped to the owner and note.
Apply `-migrate` and update both web and worker processes before using file IDs.
[Shared image request](contracts/README.md#attach-an-image-to-an-ai-turn)

#### Attach a document to an AI turn

Upload a document with its content type and send the managed ID in `files`.
Notes binds `Agent.ResolveUserFile` to the note owner and uses
`media.Manager.ProviderFile` to resolve the selected provider account's
receipt. `ChatProvider` uploads private bytes only when that receipt is absent.
Apply `-migrate` before starting the new web and worker binaries.
[Shared document request](contracts/README.md#attach-a-document-to-an-ai-turn)

#### Read spreadsheet rows in an AI turn

Attach a CSV, TSV or XLSX file. Notes supplies `Agent.ReadAttachedRows`
with its authorized media reader. Runs with conversation attachments
offer `read_attached_rows` so the assistant can read later pages.
[Shared spreadsheet tool](contracts/README.md#read-spreadsheet-rows-in-an-ai-turn)

#### Compact a long AI conversation

Apply `-migrate` and set `DB3_NOTES_COMPACT_AFTER_TOKENS` for the configured
Responses model in both roles. For a custom agent, set
`Agent.CompactAfterTokens` with a `ChatProvider`. The runtime saves the
private provider continuation alongside the finished turn.
[Shared compaction contract](contracts/README.md#compact-a-long-ai-conversation)

#### Inspect conversation context

Set `DB3_NOTES_CONTEXT_WINDOW_TOKENS` to the verified capacity of `OPENAI_MODEL`.
Read the owned conversation's `context` for the last reported input and
compaction activity. In a custom host, set `Agent.ContextWindowTokens` for
the agent's model. Use `ConversationStore.Context` for an authorized snapshot
or receive `context.changed` from `ConversationStore.Stream`.
[Shared context contract](contracts/README.md#inspect-conversation-context)

#### Read a saved conversation snapshot

Apply the schema with `-migrate`. For an authorized Notes viewer, call
`ConversationStore.Snapshot(ctx, scope, id, ai.ConversationPage{View: ai.ConversationTranscript})`.
Use its `Older` field as the next page's `Before` value. The
`ai.ConversationStatus` view loads execution state without transcript entries.
[Shared snapshot contract](contracts/README.md#read-a-saved-conversation-snapshot)

#### Notify the user about a conversation

Set `DB3_NOTES_AGENT_ATTENTION=1` on the web and worker after migration.
Use `ConversationStore.SetAttentionHandler` to deliver the saved occurrence
through your app's notifications. The built-in `notify_user` tool saves the
note for the current turn. Open the linked chat to read its inbox notice.
[Conversation attention contract](contracts/README.md#notify-the-user-about-a-conversation)

#### Reconnect to a running conversation

Notes calls `ConversationStore.Observe` to publish scoped live output and
saved-state invalidations through `/ws/notes`. Application observers enqueue
frames for their own authenticated transport. Configure the private relay for
a separate worker. Reload the authorized snapshot after each subscription.
[Shared reconnect contract](contracts/README.md#reconnect-to-a-running-conversation)

#### Use the Notes assistant in the browser

Choose **Ask about this note** on a saved note. The page uses the Notes HTTP
and socket endpoints to send, reconnect and stop under the current session.
`ConversationStore.List` supplies the owned conversation menu. The checked
browser assets are embedded in the Go executable.
[Shared browser contract](contracts/README.md#use-the-notes-assistant-in-the-browser)

#### Recover from the context limit

Apply `-migrate` before opening the new Notes binaries. `QueuedAgents.ReadRun`
returns `error.code` with `context_length_exceeded` on this terminal failure.
Foreground applications can check `errors.Is(err, ai.ErrContextLimitExceeded)`.
The next deliberate question uses the same authorized conversation ID.
[Shared recovery contract](contracts/README.md#recover-from-the-context-limit)

## Authentication and Security

`POST /api/register` creates an account and session, `POST /api/login`
sets a new cookie, and `GET /api/me` reads the public account. Send `email`
and `password` to log in, and include `name` for registration. Use
synthetic credentials with this development starter. The app checks the
matching `Origin` header on writes and uses Secure cookies for HTTPS origins.

Register stores a normalized email and versioned scrypt hash. Login verifies
the hash, stores a digest of a random session token and returns an HttpOnly
cookie. Logout revokes the session so reusing its cookie yields `401`.
Public account JSON exposes the ID, name and email.

### Prepare an application key

Run `./bin/db3-notes security:ensure-key` in the Notes project.
Web and workers use the saved `APP_KEY`.
[Shared key contract](contracts/README.md#prepare-an-application-key)

### Store encrypted model settings

Declare `db.EncryptedJSON("settings", cipher, db.EncryptedJSONOptions{SelectExplicitly: true})`.
Use `record.EncryptedJSON("settings")` after selecting the field in an authorized
query. Assign `nil` to clear an optional value. For allowlisted request rules,
use `model.ValidationRulesWithOptions(db.RequestRuleOptions{IncludeHidden: true})`.
[Encrypted field contract](contracts/README.md#store-encrypted-model-settings)

### Activate a workspace feature

Stop the Notes roles and run `./bin/db3-notes apps:install workspace_notes`
after the host migration.

With a signed-in session, send `POST /api/note-workspaces` and
`{"name":"Research notes"}`. Use the returned `workspace.id` for `{organization}`.
Enable the feature with `PUT /api/note-workspaces/{organization}/plugin` and
`{"active":true}`. In **Installed apps**, select **Research notes** and open
**Memo**. You can also read or save it through
`/api/note-workspaces/{organization}/memo`.

The feature uses `apps.PluginSpec` and the admitted runtime's `apps.Plugins`
service. The host checks ownership before reading or changing scoped
availability. Each workspace starts off. Turning the feature off preserves
its memo.
[Go app reference](apps/README.md#activate-a-workspace-feature) · [Shared scoped activation contract](contracts/README.md#activate-a-workspace-feature)

### Email a workspace memo

Use a workspace key to send a saved memo to its owner. [Workflow](contracts/README.md#email-a-workspace-memo)

### Extend the account model

Use `auth.DefineIdentityModel` and `WithIdentityModel`. The `BeforeCreate`
hook initializes fields before saving. Notes uses `IdentityRecord` for preferences.
Set `DB3_NOTES_IDENTITY_TABLE` before running Notes migrations and roles.
It defaults to `db3_go_users`. Use `WithPersistenceTables` to bind the other
Auth relations, then include `service.Migrations()` in the app's migrations.
[Identity model contract](contracts/README.md#extend-the-account-model)

### Extend the provider model

Set `WithPersistenceTables` to an app-owned provider relation, then bind a
`DefineProviderModel` model with `WithProviderModel`. Assign fields in
`BeforeSave` and load them with `ProviderRecord`.
[Provider model contract](contracts/README.md#extend-the-provider-model)

### Extend the session model

Configure `DefineSessionModel` with `BeforeSave`, then bind the model with
`WithSessionModel`. Load the app fields through `SessionRecord`.
[Session model contract](contracts/README.md#extend-the-session-model)

### Extend the recovery model

Bind `DefinePasswordResetModel` through `WithPasswordResetModel`. Assign
fields in `BeforeCreate` and load authorized proofs with `PasswordResetRecord`.
[Recovery model contract](contracts/README.md#extend-the-recovery-model)

### Extend the two-factor model

Bind `DefineTwoFactorModel` through `WithTwoFactorModel`. Use `BeforeSave`
and `BeforeDelete`. Load app fields through `TwoFactorRecord`.
[Two-factor model contract](contracts/README.md#extend-the-two-factor-model)

### Store private password fields

```go
minimum := 16
password := db.PasswordWithOptions("password", db.PasswordOptions{
	Column: "review_hash", Required: true, MinLength: &minimum, Length: 320,
})
```

Verify through `record.VerifyPassword(ctx, "password", input)`. Blank input cancels a pending change.
[Private password contract](contracts/README.md#store-private-password-fields)

### Use an application password verifier

Implement `security.PasswordHash` and pass it to `service.WithPasswordHash(ctx, provider)`
at startup. Configuration prepares a credential for unknown-account checks.
The provider can verify earlier credentials alongside the db3 scrypt format
written by registration, password changes and recovery.
[Shared password verifier contract](contracts/README.md#use-an-application-password-verifier)

### Limit failed password sign-ins

Notes suspends password sign-in after 20 failures for 15 minutes. Set
`AUTH_PASSWORD_SUSPENSION_MAX_ATTEMPTS` and `AUTH_PASSWORD_SUSPENSION_DURATION_MS`
or configure an app's Auth service with `WithPasswordSuspension`.
[Suspension contract](contracts/README.md#limit-failed-password-sign-ins)

### Change a signed-in password

In **Signed-in devices**, enter both passwords. Sign in again when prompted.

```go
changed, err := users.ChangePasswordProvider(ctx, user, currentPassword, password)
```

Auth revokes the account's prior sessions and outstanding proofs on commit.
[Shared password-change contract](contracts/README.md#change-a-signed-in-password)

### Issue a session from verified authentication

Issue a bearer from server code after verifying the saved account.

```go
cutoff := time.Date(2042, time.April, 5, 12, 23, 45, 0, time.UTC)
sessionContext := auth.WithSessionOptions(ctx, auth.SessionOptions{
	ExpiresAt: &cutoff,
	UserAgent: request.UserAgent(),
})
issued, err := users.CreateToken(sessionContext, verifiedUser)
```

`ExpiresAt` overrides `ExpiresIn`. A pointer to zero time omits expiry.
In Notes, `DB3_NOTES_RENEW_SESSION_ON_PASSWORD_CHANGE=1` uses
`ChangePasswordAndCreateToken`.
[Shared session issuance contract](contracts/README.md#issue-a-session-from-verified-authentication)

### Recover a password

Set `DB3_NOTES_RECOVERY_OUTBOX` to a private local directory before running
`go run ./cmd/db3-notes -migrate` and `go run ./cmd/db3-notes`. The worker
uses the local server's durable queue. Send a same-origin
`POST /api/password/forgot` with `{"email":"developer@example.test"}`.
Each valid address gets HTTP 202. The activated worker writes a mode `0600`
JSON file containing `to`, `token` and `expiresAt` for a known account.

Use `Service.FindByEmail` to resolve the account in your trusted recovery
workflow and pass it to `Service.CreatePasswordResetToken`. Send the issued
token privately. The auth service stores its digest and expires the proof
after an hour.

`POST /api/password/reset` calls `Service.ResetPassword`. The password
write consumes the account's reset proofs and revokes its sessions in one
transaction. Sign in again with the replacement password.
In the browser, choose **Forgot password?**, then **I have a reset code**.
[Shared recovery contract](contracts/README.md#notes-password-recovery)

### Set a recovery link deadline

```go
lifetime := 15 * time.Minute
proof, err := users.CreatePasswordResetTokenWithOptions(ctx, user, auth.PasswordResetTokenOptions{
	ExpiresIn: &lifetime,
})
```

`ExpiresAt` takes precedence. Pass the same options to
`CreatePasswordResetTokenInTransactionWithOptions` for queued delivery.
`WithPasswordResetLifetime` sets the default for a configured service.
[Recovery deadline contract](contracts/README.md#set-a-recovery-link-deadline)

### Recover a password through mail

Set `DB3_NOTES_RECOVERY_PROVIDER` to `resend` or `mailgun` and leave
`DB3_NOTES_RECOVERY_OUTBOX` unset. Use the loopback settings under Workflows
and keep `APP_KEY` the same for the web and worker
processes. Apply migrations with `go run ./cmd/db3-notes -migrate`. Use
`go run ./cmd/db3-notes -recovery-once` to process one available delivery.

The worker calls `Service.CreatePasswordResetTokenInTransaction` when it
seals the pending message. It calls `Service.IsPasswordResetTokenUsable`
before delivery. Open the email link and paste the code. Set `APP_ORIGIN`
on the worker to the browser-facing origin.
[Shared mail recovery contract](contracts/README.md#recover-a-password-through-mail)

### Manage sign-in providers

Pass a `ProviderDriver` to `app.WithProvider` before starting the Notes host.
The driver verifies proof and returns a provider-owned subject. Auth stores
the account, link and session. Run `go run ./cmd/db3-notes -migrate` to add
the provider table and session issuance timestamp to an existing database.
Older sessions retain ordinary access and need a fresh sign-in for changes.

Use `GET /api/auth/providers` to list settings, then sign in again before
linking or removing a method. `POST /api/auth/providers/{provider}` adds
a verified external method and `POST /api/auth/providers/password` takes
a new password. `POST /api/auth/sign-in/{provider}` signs in using the
verified subject. Use the returned provider ID with
`DELETE /api/auth/providers/{id}`. The last method stays available.
[Shared provider contract](contracts/README.md#notes-sign-in-providers)

### Declare sign-in providers

Declare the enabled methods at startup. Use stable names for verified
links. Omitting or disabling a method closes that sign-in path and
preserves its saved links and existing sessions.

```go
policy := auth.DefaultPasswordSuspension()
configured, err := users.WithProviderRegistry(auth.ProviderRegistry{
	"password": {Password: &auth.PasswordProviderConfig{Suspension: &policy}},
	"google":   {Disabled: len(clientIDs) == 0, Google: &auth.GoogleOptions{ClientIDs: clientIDs}},
})
if err != nil {
	return err
}
configured = configured.WithProviderRegistrationPolicy(func(email string) bool {
	return email != reservedAdminEmail
})
```

Use `configured.ConfiguredProviders()` to inspect the enabled names. To
delegate password sign-in, supply an application-owned `ProviderDriver` in
the `Driver` field of the `password` entry. `Login` passes the submitted
credentials to that driver. Auth still owns the account link, session and
second-factor check. The external system owns password changes.

Notes enables Google when trusted client IDs are configured.
The policy receives the canonical email before provider sign-up. Notes
reserves `APP_ADMIN_EMAIL` for host provisioning.
[Shared provider declaration contract](contracts/README.md#declare-sign-in-providers)

### Configure Google sign-in

Set `GOOGLE_AUTH_CLIENT_ID`. Add trusted IDs with `GOOGLE_AUTH_CLIENT_IDS`
and restrict Workspace access with `GOOGLE_AUTH_HOSTED_DOMAIN`. Send the
Google credential to `POST /api/auth/sign-in/google`.

To compose a host, call `auth.NewGoogleAuthProvider(auth.GoogleOptions{ClientIDs: ids})`
and pass the driver to `app.WithProvider`. The proof carries the subject,
profile and an optional authoritative email verification time.
[Shared Google sign-in contract](contracts/README.md#configure-google-sign-in)

### Persist verified provider metadata

Run `go run ./cmd/db3-notes -migrate` before starting the updated roles.
Auth saves the verified link profile. Read `User.EmailVerifiedAt` and
`User.AvatarURL` through the normal Auth lookups. A zero verification time
means the account has no recorded proof for its email.
[Shared metadata contract](contracts/README.md#persist-verified-provider-metadata)

### Set up two-factor sign-in

Set a persistent `APP_KEY` and run `go run ./cmd/db3-notes -migrate`.
The launcher uses the existing AES-GCM service. A host composing Notes
directly can pass its cipher to `app.WithTwoFactor`.

Sign in, then send `POST /api/account/two-factor/start`. Open the returned
`uri` in an authenticator app and send its code to `/api/account/two-factor/confirm`.
Save the ten recovery codes privately. For later password or provider sign-in,
pass the returned `twoFactor` value as `challenge` to `POST /api/login/two-factor`
with a fresh authenticator or recovery `code`. Success sets the usual cookie.
[Shared two-factor contract](contracts/README.md#notes-two-factor-sign-in)

```go
hashes := security.ScryptPasswordHash{}
encoded, err := hashes.Hash(ctx, password)
if err != nil {
	return err
}
matches, err := hashes.Verify(ctx, attempt, encoded)
```

Use `security.EncryptionFromKey` with the application's persisted
`APP_KEY`. Pass the same authenticated context when encrypting and
decrypting. Use `Derive` for an app-selected purpose and a length from 1 to
64 bytes. See the [shared fixtures](contracts/fixtures/security-v1.json).

### Register and use a passkey

Set `DB3_NOTES_PASSKEYS=1`, a persistent `APP_KEY`, and the exact browser
`APP_ORIGIN`. Use HTTPS or HTTP on localhost. Run `go run ./cmd/db3-notes -migrate`,
sign in to Notes, open **Passkeys**, and select **Add passkey**. The same
page lists, renames, and removes credentials. Use **Sign in with a passkey**
on the sign-in form.

Hosts can call `Service.WithPasskeys` with `auth.PasskeySettings` and the
existing `security.Encryption`. Use the configured copy to start enrollment
and sign-in ceremonies. `IssueTokenForPasskey` consumes the verified assertion
and inserts the ordinary session in the same database transaction.
[Shared passkey contract](contracts/README.md#notes-passkeys)

### Manage signed-in devices

Sign in to Notes and open **Signed-in devices**. The list marks the current
session. Sign out another device or select **Sign out everywhere** to end
all sessions for the account, including the current one.

```go
sessions, err := service.TokensFor(ctx, user)
```

Run `go run ./cmd/db3-notes -migrate` before starting the updated roles.
`AuthenticateSession` resolves the caller’s public session ID. Legacy cookies
gain an ID when used or listed.
[Shared device session contract](contracts/README.md#manage-signed-in-devices)

#### Reuse bearer checks in a request

Use `service.WithRequestScope(request.Context())` at the HTTP boundary.
Pass the resulting context to `service.AuthenticateSession` and session
mutations. Notes opens this scope for each HTTP request.
[Bearer scope contract](contracts/README.md#reuse-bearer-checks-in-a-request)

### Merge two accounts

Ask the person to confirm which account survives and sign in to both accounts.
Use the sessions issued after any required authenticator steps. Supply the
application's data transfer through the transaction passed to `MoveData`.

```go
err := service.MergeUsers(ctx, source.User.ID, destination.User, auth.MergeUsersOptions{
	Sessions: &auth.MergeSessions{
		SourceToken: source.Token, DestinationToken: destination.Token,
		MaxAge: 15 * time.Minute,
	},
	MoveData: func(ctx context.Context, tx *sql.Tx, from, into string) error {
		_, err := tx.ExecContext(ctx, "UPDATE notebooks SET owner_id=? WHERE owner_id=?", into, from)
		return err
	},
})
```

Use `errors.As` with `*auth.ProviderLinkedError` to identify the conflict in a
trusted host. Keep the existing source ID private and request its sign-in.
`IssueTokenForLinkedProvider` verifies an already linked subject and applies
the account's authenticator policy. The Google driver accepts a host-verified
`expectedNonce` in the credential JSON.

Set a persistent `APP_KEY`, sign in to the account to keep and open **Merge
accounts**. Verify the source using its password or linked Google account,
complete any authenticator step and confirm the two accounts shown. The
confirmation expires after five minutes. The API also accepts two completed
sign-ins within 15 minutes.
[Account merge contract](contracts/README.md#merge-two-accounts) ·
[Notes browser flow](contracts/README.md#merge-two-notes-accounts-in-the-browser)
