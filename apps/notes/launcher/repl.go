package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/repl"
)

// runNotesRepl selects terminal help, the evaluator, or its owned app worker before role setup.
func runNotesRepl(arguments []string, drivers Drivers) error {
	if arguments[0] == "repl" {
		if len(arguments) == 2 && (arguments[1] == "--help" || arguments[1] == "-h") {
			_, err := fmt.Fprintln(os.Stdout, "repl  Explore Notes and its models from a JavaScript terminal.")
			return err
		}
		if len(arguments) != 1 {
			return errors.New("repl takes no arguments")
		}
		return repl.Launch()
	}
	if len(arguments) != 1 {
		return errors.New("invalid console worker invocation")
	}
	return serveNotesRepl(drivers)
}

// serveNotesRepl owns one Notes database and model registry for the session without serving HTTP.
func serveNotesRepl(drivers Drivers) (runErr error) {
	directory, err := os.Getwd()
	if err != nil {
		return err
	}
	pool, closeDatabase, err := openDatabase()
	if err != nil {
		return err
	}
	defer closeDatabase()
	startup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := pool.PingContext(startup); err != nil {
		return errors.New("could not connect to MariaDB")
	}
	app, err := notes.NewHTTPWithOptions(pool, nil, defaultEnvironment("APP_ORIGIN", "http://127.0.0.1:3000"),
		notes.HTTPOptions{IdentityTable: os.Getenv("DB3_NOTES_IDENTITY_TABLE")})
	if err != nil {
		return err
	}
	defer func(owned *notes.HTTP) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		runErr = errors.Join(runErr, owned.Close(ctx))
	}(app)
	app, err = app.WithModelMigrations(directory)
	if err != nil {
		return err
	}
	tables, err := db.LoadTableRelease(directory)
	if err != nil {
		return err
	}
	app, err = app.WithTableRelease(tables)
	if err != nil {
		return err
	}
	manager, err := apps.New(pool, notes.AppCatalogue()...)
	if err != nil {
		return err
	}
	disks, closeDisks, diskErr := consoleDisks(drivers.S3)
	if closeDisks != nil {
		defer func() { runErr = errors.Join(runErr, closeDisks()) }()
	}
	// Keep opened storage bindings for the lifetime of this trusted session.
	storageOperation := func(ctx context.Context, data json.RawMessage, deleteOnly bool) (any, error) {
		if diskErr != nil {
			return nil, diskErr
		}
		return useNotesStorage(ctx, disks, data, deleteOnly)
	}
	session := repl.Session{Directory: directory, Database: pool, Models: app.ConsoleModels(),
		Methods: map[string]repl.Method{
			"db:check": func(ctx context.Context, _ json.RawMessage) (any, error) {
				return migrations.Preview(ctx, pool, app.MigrationSets()...)
			},
			"apps:list": func(ctx context.Context, _ json.RawMessage) (any, error) { return manager.Describe(ctx) },
			"cache:forget": func(ctx context.Context, data json.RawMessage) (any, error) {
				return forgetConsoleCache(ctx, drivers.RedisCache, data)
			},
			// Advertise the declarations before any storage operation initializes a disk.
			"storage:disks": func(context.Context, json.RawMessage) (any, error) {
				if diskErr != nil {
					return nil, diskErr
				}
				return notesDiskInventory(disks), nil
			},
			"storage:local": func(ctx context.Context, data json.RawMessage) (any, error) {
				return storageOperation(ctx, data, false)
			},
			"storage:list": func(ctx context.Context, data json.RawMessage) (any, error) {
				if diskErr != nil {
					return nil, diskErr
				}
				return listNamedStorage(ctx, disks, data)
			},
			"storage:delete": func(ctx context.Context, data json.RawMessage) (any, error) {
				return storageOperation(ctx, data, true)
			},
		},
	}
	return session.Serve(context.Background(), os.Stdin, os.Stdout)
}
