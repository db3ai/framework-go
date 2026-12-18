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
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/queue"
)

// runAppsCommand operates on the installed Notes feature catalogue without starting providers.
func runAppsCommand(args []string) error {
	command := args[0]
	var outcome migrations.RepairOutcome
	switch command {
	case "apps:make-migration":
		return makeAppModelMigration(args[1:])
	case "apps:list":
		if len(args) > 2 || len(args) == 2 && args[1] != "--json" {
			return errors.New("use apps:list [--json]")
		}
	case "apps:runtimes":
		if len(args) != 1 {
			return fmt.Errorf("use %s without arguments", command)
		}
	case "apps:install", "apps:expand", "apps:enable", "apps:disable", "apps:uninstall":
		if len(args) != 2 {
			return fmt.Errorf("use %s APP", command)
		}
	case "apps:recover-runtime":
		if len(args) != 3 || args[2] != "--stopped" {
			return errors.New("use apps:recover-runtime ID --stopped after verifying the runtime stopped")
		}
	case "apps:rollback":
		if len(args) != 3 || args[2] != "--allow-contract" {
			return errors.New("use apps:rollback APP --allow-contract during offline maintenance")
		}
	case "apps:repair":
		if len(args) == 6 {
			switch args[5] {
			case "--applied":
				outcome = migrations.AppliedAfterInspection
			case "--restored":
				outcome = migrations.RestoredAfterInspection
			case "--rolled-back":
				outcome = migrations.RolledBackAfterInspection
			}
		}
		if outcome == "" {
			return errors.New("use apps:repair APP OWNER MIGRATION_ID CHECKSUM --applied|--restored|--rolled-back after inspecting the schema")
		}
	default:
		return fmt.Errorf("unknown app command %q", command)
	}
	pool, closeDatabase, err := openDatabase()
	if err != nil {
		return err
	}
	defer closeDatabase()
	manager, err := apps.New(pool, notes.AppCatalogue()...)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	switch command {
	case "apps:list":
		if len(args) == 2 {
			items, err := manager.Describe(ctx)
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(items)
		}
		items, err := manager.List(ctx)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(items)
	case "apps:runtimes":
		items, err := manager.Runtimes(ctx)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(items)
	case "apps:recover-runtime":
		return manager.RecoverRuntime(ctx, args[1], apps.AllWorkStopped)
	case "apps:rollback":
		reversed, err := manager.Rollback(ctx, args[1], migrations.Policy{AllowContract: true})
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(reversed)
	case "apps:repair":
		err = manager.RepairMigration(ctx, args[1], args[2], args[3], args[4], outcome)
	case "apps:install":
		if err := migrations.Check(ctx, pool, queue.Migrations()); err != nil {
			return fmt.Errorf("apply the Notes schema before installing an app: %w", err)
		}
		err = manager.Install(ctx, args[1], migrations.Policy{AllowContract: os.Getenv("DB3_ALLOW_CONTRACT") == "1"})
	case "apps:expand":
		err = manager.Expand(ctx, args[1])
	case "apps:enable":
		err = manager.Enable(ctx, args[1])
	case "apps:disable":
		err = manager.Disable(ctx, args[1])
	case "apps:uninstall":
		err = manager.Uninstall(ctx, args[1])
	}
	if err != nil {
		return err
	}
	items, err := manager.List(ctx)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(items)
}

// closeRuntime unregisters a drained Notes role even when its invocation was cancelled.
func closeRuntime(runtime *apps.Runtime) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return runtime.Close(ctx)
}
