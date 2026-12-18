# Field-composed records in Go

## Define a record and scope its query

Define an app model once. The existing database table and app-owned migration
supply the physical schema.

```go
noteModel, err := db.DefineModel(db.ModelOptions{
	Table: "notes", Primary: "id", Fillable: []string{"title", "body"},
	Fields: []db.Field{
		db.ULID("id", "id", true),
		db.Text("owner", db.TextOptions{Column: "owner_id", Required: true, Max: 26}),
		db.Text("title", db.TextOptions{Required: true, Trim: true, Max: 120}),
		db.Text("body", db.TextOptions{Required: true, Trim: true, Max: 20_000}),
		db.Timestamp("createdAt", "created_at", true, db.CreationTime),
		db.Timestamp("updatedAt", "updated_at", true, db.ModificationTime),
	},
})
```

Check the model definition error during app setup. Bind independent state with
`noteModel.New(pool)`. Call `Fill` for request-approved fields, check its error,
then `Set("owner", authenticatedOwner)` and `Save(ctx)`. Read output with
`Project` or JSON encoding. [Runnable Notes implementation](../apps/notes/store.go)

For app reads, use a scope derived from the authenticated principal.

```go
owned := noteModel.Query(pool).Where("owner", authenticatedOwner)
note, err := owned.Where("id", noteID).First(ctx)
```

`First` returns `sql.ErrNoRows` when the query has no matching record.
`OrderBy` and `Limit` control lists. `Count` uses the same predicates across
the full result set. Logical field names resolve only to declared columns.
A record keeps its scope for update and delete, including when another writer
changes its owner. Set the fields present in a patch and call `Save`. A
`Select("title")` projection retains the primary key and saves only assigned
fields and automatic modification timestamps.

## Field lifecycles

`Text` can trim new input and bound UTF-16 length. Reads preserve stored text.
`Email` applies the canonical email conversion. `ULID` supports an independent
generated identity at creation. `Timestamp` writes and projects millisecond
UTC values. `Avatar` stores a nullable media ID and calls the app's resolver
for display. Authorize the owning resource and its media before returning a URL.
An explicit null clears a nullable value, and omission leaves it alone.

`Password` uses the configured hash provider and omits the field from JSON
and query predicates. Its bound state adopts the replacement only after SQL
acknowledges the write. `record.VerifyPassword` checks the credential in the
record's connection view. For custom fields, provide a `Field.Bind` factory
that returns fresh `BoundField` state per record.

## Store encrypted model settings

Create a field with the application's configured `*security.Encryption`.
Add it to the model and apply its generated long text column through the
app's migration.

```go
settings, err := db.EncryptedJSON("settings", cipher, db.EncryptedJSONOptions{
	Column: "integration_config", Required: true, SelectExplicitly: true,
})
```

Check the definition error during setup. Use `record.Set("settings", value)`
with decoded JSON data, then call `record.Save(ctx)`. On an already-authorized
query, call `Select("settings")` and read the returned record with
`record.EncryptedJSON("settings")`. Its second result reports a loaded field.
A loaded SQL NULL returns a nil document. The returned bytes belong to the
caller. Patch public fields using the ordinary model query.

The field derives its authentication context from the physical table and
column. An authentication failure produces the field code `decrypt`.
[Shared encrypted field contract](../contracts/README.md#store-encrypted-model-settings)

## Query native vectors

`db.Vector` declares a native VECTOR column. Pass the configured database
through `VectorOptions.Dialect`. MariaDB is the default and adds a cosine
index for required fields. MySQL writes finite float32 values as bytes.
Use `Unindexed` to omit the MariaDB index and `Hidden` to omit public output.
Select a visible vector explicitly with `Select`.

`WhereVectorSimilarTo` uses MariaDB's cosine function.

```go
records, err := model.Query(pool).Where("owner", owner).
	WhereVectorSimilarTo("embedding", vector, db.VectorSimilarityOptions{MaxDistance: &cutoff}).
	Limit(10).All(ctx)
```

Read each score with `record.VectorDistance("distance")`. Set `As` for another
alias and `Order` for descending or caller-defined ordering. The cutoff also
applies to `Count`. A computed distance stays separate from persisted fields.
[Storage contract](../contracts/README.md#store-a-native-vector) ·
[Related-notes contract](../contracts/README.md#find-related-notes)

## Link related records

Add `db.Link("author", func() *db.Model { return authorModel }, db.LinkOptions{})`
to the post's fields. Declare its nullable `author_id` foreign key in the app's
migration. For an existing table, set `LinkOptions.Column` to its column name.
Assign an ID, a saved target record or a JSON object containing the logical
key. Assign `nil` to clear an optional link.
Notes uses this field to adopt an attachment and look it up by its owning note.
[Notes attachment implementation](../apps/notes/attachments.go)

```go
posts, err := postModel.Query(pool).
	Where("author", authorizedAuthorID).
	Select("title").
	WithRelation("author").
	All(ctx)
```

Ordinary reads project the foreign key as an ID. `post.Reference("author")`
returns the link, and `ref.Load(ctx)` loads the target on the same connection.
`WithRelation` batches lookups and projects nested public fields. An absent or
trashed target produces null in expanded output. Authorize the relation before
expanding it. Use `ref.Query()` with additional predicates when the target needs
its own check, for example `Where("owner", authenticatedOwner)`.

## Trash and restore records

Set `ModelOptions.SoftDelete` to `"deletedAt"` and declare
`db.Timestamp("deletedAt", "deleted_at", false, db.ManualTime)`. Add a nullable
timestamp column in the app's migration. The framework owns the lifecycle marker
and updates automatic modification timestamps. A trash or restore leaves
unrelated pending changes available for a later save.

```go
owned := postModel.Query(pool).Where("owner", authenticatedOwner)
count, err := owned.OnlyTrashed().Count(ctx)
restored, err := owned.Where("id", postID).Restore(ctx)
```

`Delete` sets the marker on opted-in models. Queries exclude trashed rows by
default. `WithTrashed` includes both states, and `OnlyTrashed` selects deleted
rows. `Restore` clears a matching marker. The record form returns
`sql.ErrNoRows` when the transition cannot match the scoped row. Reserve
`ForceDelete` for authorized permanent removal. Bulk writes preserve the
query's explicit predicates and return the affected count.
[Shared relation and trash cases](../contracts/README.md#record-relations-and-trash)

## Page and filter records

Use `WhereCompare` or `WhereBetween` for field-owned comparisons and
`WhereNull` or `WhereNotNull` for SQL null checks. Order by a stable
combination before using `Offset` and `Limit`. `Count` and
`CountField` aggregate over the filtered rows before paging.
[Shared query contract](../contracts/README.md#page-and-filter-records)

## Patch matching records

Call `Query.Patch(ctx, values)` with trusted logical fields to validate and
write matching rows in one statement. Use the current value as a filter
for a conditional edit. The driver's count includes unchanged matches
when its DSN sets `clientFoundRows=true`.
[Shared bulk update contract](../contracts/README.md#patch-matching-records)

## Use a transaction

Run related writes through one connection with `db.Transaction`. Pass its
`*sql.Tx` to every model operation inside the callback. With a transaction,
`ForUpdate()` locks the scoped rows while the callback updates them.
The callback error rolls back the database changes. Reload transaction-bound
records through the pool for a committed view after the callback returns.

```go
err := db.Transaction(ctx, pool, func(tx *sql.Tx) error {
	note, err := noteModel.Query(tx).
		Where("owner", authenticatedOwner).
		Where("id", noteID).
		ForUpdate().
		First(ctx)
	if err != nil {
		return err
	}
	if err := note.Set("title", "Updated title"); err != nil {
		return err
	}
	return note.Save(ctx)
})
```

## Monitor database queries

Wrap a MariaDB connector with `MonitorConnector(connector, monitor)` before
passing it to `sql.OpenDB`. Configure the monitor with `NewQueryMonitor`.
Every borrower shares the same bounded `Recent` buffer, and `Subscribe`
receives completed events. Use `WithQueryMonitorCategory` on a request
context. The connector preserves prepared statements and transaction IDs.

Notes reads the common `PLATFORM_QUERY_MONITOR` settings. To deliver events
from your application, supply `dispatcher.Dispatch` to the monitor and
close the dispatcher after the pool. The dispatcher batches on demand.
[Shared monitoring contract](../contracts/README.md#monitor-database-queries)

## Validate record updates

`Record.Validate()` returns field failures in model order without issuing
SQL. A custom bound field can implement `FieldValidator` for validation
before preparing a write. Check each rule without changing field state,
serializing storage, or hashing credentials. `Save` and `Patch` run this
validation before preparing SQL.
[Shared update validation contract](../contracts/README.md#validate-record-updates)

## Project joined rows

Build a `Projection` from model fields or standalone field definitions. Set
`ProjectionField.Name` for the output key and `Alias` for the result column.
`Default` handles missing or SQL NULL values. Use the ordinary pool or
transaction to query and call `projection.Scan(rows)` after `rows.Next()`.
You own the cursor and its terminal error. `FromRow` also accepts a named
result map.

`AppData` exposes decoded values, including `time.Time`. A custom bound field
can supply its decoded type with `ApplicationValue() any`. `Display` and
JSON encoding use field-owned formatting. All three omit hidden fields.
[Notes overview source](../apps/notes/overview.go)

## Application Backups

Keep one `db.DatabaseBackup` per application and configure its handler at boot.
The handler receives the caller's context and request and returns the app's
receipt. Calling the service before registration returns `db.ErrBackupNotConfigured`.

```go
var backup db.DatabaseBackup
backup.SetBackupHandler(createArchive)
receipt, err := backup.Backup(ctx, request)
```

The application owns the dump, storage and restore policy.
[Runnable Notes example](../README.md#back-up-an-application-database)

## Publish field settings

`ModelOptions.LabelFields` supplies logical fields for row labels and
`Field.WithLabel` names the column for Cloud. Link fields publish their
declared target table. App-defined fields can set `Field.Settings` to
provide their database control and choice values, or use
`WithoutSettings` for opaque data.

After the approved migration, call `db.WriteFieldSettings(ctx, pool, models...)`
with the app's MariaDB pool. It writes the model tables' settings as one
batch. Re-run that step to publish label changes.
[Shared field settings contract](../contracts/README.md#describe-tables-in-cloud)

The accepted dialect for this record layer is MariaDB. The shared durable
gate covers projected writes, legacy timestamps, credential retry, owner
predicates, and transaction rollback with disposable tables.
[Shared field and record contracts](../contracts/README.md#field-composed-records)
