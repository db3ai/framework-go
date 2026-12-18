package launcher

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
)

// makeModelMigration writes the next reviewed source file without starting any Notes process role.
func makeModelMigration(args []string) error {
	return makeMigration(args, "", "db:make-migration [NAME] [--retire|--drop-retired|--unique-indexes]")
}

// makeAppModelMigration generates source for one local feature before application startup.
func makeAppModelMigration(args []string) error {
	const help = "apps:make-migration APP [NAME] [--retire|--drop-retired|--unique-indexes]"
	if len(args) == 1 && args[0] == "--help" {
		_, err := fmt.Fprintln(os.Stdout, help)
		return err
	}
	if len(args) == 0 || args[0] == "" || strings.HasPrefix(args[0], "-") {
		return errors.New(help)
	}
	return makeMigration(args[1:], args[0], help)
}

// makeMigration shares the generation flags and result format across both scopes.
func makeMigration(args []string, appID, help string) error {
	options := migrations.MakeModelMigrationOptions{Environment: os.Getenv("NODE_ENV")}
	for _, arg := range args {
		switch arg {
		case "--help":
			_, err := fmt.Fprintln(os.Stdout, help)
			return err
		case "--retire":
			options.Schema.Retire = true
		case "--drop-retired":
			options.DropRetired = true
		case "--unique-indexes":
			options.Schema.AllowUniqueIndexes = true
		default:
			if options.Name != "" || strings.HasPrefix(arg, "-") || arg == "" {
				return errors.New(help)
			}
			options.Name = arg
		}
	}
	var result migrations.MakeModelMigrationResult
	var err error
	if appID != "" {
		result, err = apps.MakeMigration(".", notes.AppCatalogue(), appID, options)
	} else {
		source, desired, sourceErr := notes.NoteModelMigrations(".", os.Getenv("DB3_NOTES_IDENTITY_TABLE"))
		if sourceErr != nil {
			return sourceErr
		}
		result, err = source.Make(desired, options)
	}
	if err != nil {
		return err
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		return err
	}
	if result.Blocked && appID == "" {
		return errors.New("model changes require an authored migration")
	}
	return nil
}

type schemaFlags struct {
	snapshot    bool
	previous    string
	id          string
	owner       string
	dropRetired bool
	options     migrations.SchemaOptions
}

// registerSchemaFlags adds offline review commands without changing database operations.
func registerSchemaFlags(flags *flag.FlagSet) *schemaFlags {
	args := &schemaFlags{}
	flags.BoolVar(&args.snapshot, "schema-snapshot", false, "Print the current model snapshot")
	flags.StringVar(&args.previous, "schema-plan", "", "Plan model changes from a committed snapshot file")
	flags.StringVar(&args.id, "migration-id", "", "Include a forward migration asset with this ID in the schema plan")
	flags.StringVar(&args.owner, "schema-owner", "apps/notes", "Select the model migration owner for the offline command")
	flags.BoolVar(&args.options.AllowUniqueIndexes, "schema-allow-unique", false, "Plan reviewed unique indexes")
	flags.BoolVar(&args.options.AllowDestructive, "schema-allow-contract", false, "Plan reviewed destructive edits")
	flags.BoolVar(&args.options.Retire, "schema-retire", false, "Prepare an expansion that retires unused storage")
	flags.BoolVar(&args.dropRetired, "schema-drop-retired", false, "Plan removal of storage retired by a table design release")
	return args
}

// validate keeps offline generation separate from schema execution and requires explicit planning options.
func (args schemaFlags) validate(hasDatabaseAction bool) error {
	if args.active() && hasDatabaseAction {
		return errors.New("choose offline schema review or a database operation")
	}
	if args.snapshot && args.previous != "" {
		return errors.New("choose a schema snapshot or a schema plan")
	}
	if args.previous == "" && (args.id != "" || args.options.AllowUniqueIndexes || args.options.AllowDestructive || args.options.Retire || args.dropRetired) {
		return errors.New("migration IDs and schema review options require -schema-plan")
	}
	if args.dropRetired && (args.owner != db.TableDesignOwner || args.options.Retire || args.options.AllowDestructive || args.options.AllowUniqueIndexes) {
		return errors.New("-schema-drop-retired requires the table design owner and a dedicated cleanup plan")
	}
	if !args.active() && args.owner != "apps/notes" {
		return errors.New("schema owner selection requires an offline schema command")
	}
	return nil
}

// active reports whether the invocation is an offline schema command.
func (args schemaFlags) active() bool { return args.snapshot || args.previous != "" }

type schemaOutput struct {
	Owner     string                     `json:"owner"`
	Plan      migrations.SchemaReport    `json:"plan"`
	Snapshot  migrations.Snapshot        `json:"snapshot"`
	SQL       []string                   `json:"sql,omitempty"`
	Migration *migrations.Migration      `json:"migration,omitempty"`
	Artifact  *db.TableMigrationArtifact `json:"artifact,omitempty"`
}

// run generates a review artifact before any connection or provider is initialized.
func (args schemaFlags) run(out io.Writer, identityTable string) error {
	desired, err := notes.RecordSchemaForIdentity(args.owner, identityTable)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "\t")
	if args.snapshot {
		return encoder.Encode(desired)
	}
	raw, err := os.ReadFile(args.previous)
	if err != nil {
		return err
	}
	previous, err := migrations.ParseSnapshot(raw)
	if err != nil {
		return err
	}
	plan, err := migrations.PlanSchema(previous, desired, args.options)
	if err != nil {
		return err
	}
	if args.dropRetired {
		plan, err = planTableCleanup(plan, desired)
		if err != nil {
			return err
		}
	}
	result := schemaOutput{Owner: args.owner, Plan: plan.Report(), Snapshot: desired}
	result.SQL, err = plan.Statements()
	if err == nil && args.id != "" && len(result.SQL) > 0 {
		if args.owner == db.TableDesignOwner {
			artifact, buildErr := db.NewTableMigrationArtifact(plan, desired, args.id)
			if buildErr != nil {
				return buildErr
			}
			result.Artifact, result.Migration = &artifact, &artifact.Migration
		} else {
			generated, buildErr := plan.Migration(args.id)
			if buildErr != nil {
				return buildErr
			}
			result.Migration = &generated
		}
	}
	if outputErr := encoder.Encode(result); outputErr != nil {
		return outputErr
	}
	return err
}

// planTableCleanup binds a drop-only change to an already reviewed table release.
func planTableCleanup(ordinary migrations.SchemaPlan, desired migrations.Snapshot) (migrations.SchemaPlan, error) {
	report := ordinary.Report()
	if report.From != report.To {
		return migrations.SchemaPlan{}, errors.New("finish the table design's schema edits before planning retirement cleanup")
	}
	release, err := db.LoadTableRelease(".")
	if err != nil {
		return migrations.SchemaPlan{}, err
	}
	return migrations.PlanDropRetired(desired, release.Set)
}
