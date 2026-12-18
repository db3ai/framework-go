# Plan and apply migrations in Go

Give each application or service a stable owner key and a set of immutable
steps. Each step contains ordered, reviewed SQL statements. An `Expand`
step keeps the previous release's reads and writes working. A `Contract`
step requires explicit permission because it can break that compatibility.
The migration author supplies the phase.

```go
import "github.com/db3ai/framework-go/db/migrations"

var noteSchema = migrations.MustDefine("apps/notes", []migrations.Migration{
	{
		ID: "20261211000100_create_notes",
		Phase: migrations.Expand,
		Up: []string{"CREATE TABLE my_notes (id BIGINT PRIMARY KEY, title VARCHAR(80) NOT NULL)"},
	},
}, migrations.RequireTable("my_notes", "id title"))
```

The app supplies its MariaDB pool and declares the sets in dependency order.
`Preview(ctx, pool, sets...)` lists pending steps without creating a ledger.
`Apply(ctx, pool, migrations.Policy{}, sets...)` applies reviewed expansions
and returns the steps that completed. `Check(ctx, pool, sets...)` verifies
that the release can start. It accepts newer applied expansions or reversed
steps when the older release's declared requirements still hold. Take a
newer release's migration sources to apply or reverse its steps.

## Run the Notes commands

From the Go edition root, use the selected application's database and options.

```sh
go run ./cmd/db3-notes -migrate-plan
go run ./cmd/db3-notes -migrate
go run ./cmd/db3-notes -migrate-check
go run ./cmd/db3-notes
```

Use `InspectSchema(ctx, pool, snapshot)` to read the MariaDB catalog. Pass
an `InspectionSnapshot` decoded from the shared version-one model format.
[Schema inspection guide](../../README.md#inspect-live-database-schema)

Use the same database and feature settings during planning, installation and
startup. Notes installs the Auth, queue, AI, media and Notes owners in one
session lock. Workflow triggers and recovery add their own owner when enabled.
The normal listener runs the compatibility check before opening its port.
Web and worker startup wait on the database lock within their startup deadline
so both can verify the same installed release when they start together.
Pass `-allow-contract` with `-migrate` for an approved contract step.

Existing Go Notes installations gain a ledger on their first `-migrate`.
The initial assets retain rows and add supported missing columns. Notes
and its attachment table check the declared storage definitions and keys
before the listener starts. The other services declare their own required
columns.

## Adopt an existing schema

Use `ApplyWithBaseline` and a `Baseline` for the compiled migration owner.
Provide the reviewed version-one catalog, including any shared fields that the
owner's migration history installs. Use `Snapshot.Inspection()` to reuse model
definitions. `OwnedTables` identifies which tables distinguish an installed
owner from a fresh app with shared dependencies. The migration lock covers
inspection and atomic recording of the adopted history. Adopted assets are
forward-only.
[Shared adoption contract](../../contracts/README.md#adopt-an-existing-schema)

## Generate migrations from models

`db.ModelSnapshot` collects each field's physical type, nullability and
static default together with the model's primary key, indexes and links.
The versioned JSON snapshot has a deterministic hash. Configure a
`ModelMigrationSource` with its owner, source directory and the schema
already installed by any authored migration prefix. Use an empty snapshot
for a fresh model registry. `Make` writes a reviewed artifact with its
resulting snapshot. Load `Release` into the normal migration runner.

In Notes, run `db:make-migration NAME`, review and commit the artifact under
`db3/model-migrations`, then run `db:migrate` and `db:check`. Generation
runs offline in development. Keep the authored baseline and committed
migrations in source control.

```sh
go run ./cmd/db3-notes -schema-plan apps/notes/schema.snapshot.json \
	-migration-id 20261212000100_add_note_field
go run ./cmd/db3-notes -schema-snapshot -schema-owner apps/notes/attachments
```

The preview commands are offline too. A plan includes its two snapshot hashes, accepted
changes, and the reason for each blocked operation. Supply `-migration-id`
to include a forward migration asset when all changes pass review. Put the
new asset in its owner's declaration and commit the returned snapshot
alongside it. Run `-migrate` separately to apply the resulting release.

The planner supports fresh tables, new nullable or defaulted columns,
unconstrained widenings, relaxed nullability, static default changes,
ordinary indexes and new links on nullable columns without defaults.
Required columns without a default and relationship changes that depend on
existing rows need authored SQL. Opt into reviewed unique indexes with
`-schema-allow-unique`. Supported removals need `-schema-allow-contract`
during planning and `-allow-contract` at execution.

For application tooling, use `migrations.ParseSnapshot`,
`migrations.PlanSchema` and `plan.Migration(id)`. Pass
`snapshot.Requirements()` to the migration set to check the live database.
The check verifies declared column types, literal defaults, named indexes
and referential actions. Newer recorded expansions can widen an older
release's storage requirements. Notes matches its original unnamed foreign
keys by columns and actions across MariaDB versions. Use authored SQL to
rename or remove those legacy constraints.
[Shared generation case](../../contracts/README.md#generate-migrations-from-models)

## Retire storage across releases

Use `PlanSchema(previous, desired, SchemaOptions{Retire: true})` to keep
unused storage while moving the models forward. The plan makes required
retired columns optional when they lack a default. Its migration records
the pending removals in `Retired`. After releasing it, plan cleanup with
`PlanDropRetired(current, set)`. The set includes the committed retirement
asset. Use the current logical snapshot and retain the generated migration's
`DropsRetired` IDs. On an existing database, the locked migration check
requires those IDs to be applied before the cleanup run begins.
[Shared retirement contract](../../contracts/README.md#retire-storage-across-releases)

## Recover from interruption

The driver and advisory lock use one MariaDB session. The ledger records
`pending` before executing SQL and `applied` after it finishes. The checksum
includes the owner, ID, phase and exact statement boundaries in both
directions. A repeated install skips applied steps. A failed or interrupted
step blocks later execution for that owner.

Inspect the database and complete the intended schema in a maintenance
window. Call `migrations.Repair(ctx, pool, set, id, checksum,
migrations.AppliedAfterInspection)` after you verify the forward result.
Then rerun the compatibility check and setup. Repair only updates the matching
uncertain ledger row. Preserve the original fingerprint and add a new
migration for a further change.

## Reverse an authored migration

Supply `Down` with the initial declaration when a reverse operation is
available. Stop the affected app processes before maintenance. Use
`Rollback(ctx, pool, migrations.Policy{AllowContract: true}, set)` for the
latest applied step in that owner. Reversal retains the checksum so an
upgrade can apply the same step later. For an uncertain reversal, inspect
the schema before recording `RolledBackAfterInspection` or
`AppliedAfterInspection`.

The shared tests install an old schema, insert persisted notes, add a
nullable column, write through the old shape and exercise the authored
reversal and reinstall. Additional Go cases cover concurrent installers,
contract preflight, partial DDL and explicit repair.
[Shared migration acceptance](../../contracts/README.md#plan-and-apply-migrations)
