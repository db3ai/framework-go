package apps

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

// State is the persisted enablement of an app and its retained ownership.
type State string

const (
	// Available means the catalogue has source but the database has no installation.
	Available State = "available"
	// Enabled allows the compiled release to join new runtime sessions.
	Enabled State = "enabled"
	// Disabled preserves an installation for a later enable operation.
	Disabled State = "disabled"
	// Uninstalled retains data and migration ownership after removing enablement.
	Uninstalled State = "uninstalled"
	// Failed prevents admission after incomplete schema work.
	Failed State = "failed"
)

// Installation describes a discovered or retained app without exposing executable services.
type Installation struct {
	Manifest
	State       State           `json:"state"`
	Jobs        []queue.JobType `json:"jobs,omitempty"`
	ExpandingTo string          `json:"expandingTo,omitempty"`
}

type record struct {
	Installation
	Models          []ModelDescription   `json:"models,omitempty"`
	Routes          []RouteDescription   `json:"routes,omitempty"`
	MigrationOwners []string             `json:"migrationOwners,omitempty"`
	MigrationAssets []migrations.Step    `json:"migrationAssets,omitempty"`
	OwnedJobs       []string             `json:"ownedJobs,omitempty"`
	Bindings        []scheduler.Contract `json:"schedules,omitempty"`
	OwnedSchedules  []string             `json:"ownedSchedules,omitempty"`
	Compatible      []releaseReference   `json:"compatibleReleases,omitempty"`
	Expanding       *releaseReference    `json:"expanding,omitempty"`
}

// schema owns the registry and process markers independently of any feature's own tables.
var schema = migrations.MustDefine("framework/apps", []migrations.Migration{{
	ID: "20261212142000_apps", Phase: migrations.Expand, Up: []string{
		`CREATE TABLE IF NOT EXISTS db3_go_apps (
			id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
			state ENUM('enabled','disabled','uninstalled','failed') NOT NULL,
			definition LONGTEXT NOT NULL,
			updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)
		) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4`,
		`CREATE TABLE IF NOT EXISTS db3_go_app_runtimes (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
			started_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
		) ENGINE=InnoDB`,
	},
}, {
	ID: "20261212143500_runtime_contracts", Phase: migrations.Expand, Up: []string{
		`ALTER TABLE db3_go_app_runtimes ADD COLUMN IF NOT EXISTS app_contracts LONGTEXT NULL`,
	},
}, {
	ID: "20261212151500_plugin_activations", Phase: migrations.Expand, Up: []string{
		`CREATE TABLE IF NOT EXISTS db3_go_plugin_activations (
			app_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			scope_type VARCHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			scope_id VARBINARY(120) NOT NULL,
			active BOOLEAN NOT NULL,
			changed_by VARBINARY(120) NOT NULL,
			changed_at DATETIME(6) NOT NULL,
			PRIMARY KEY (app_id,scope_type,scope_id),
			INDEX active_scopes (app_id,scope_type,active,scope_id)
		) ENGINE=InnoDB`,
	},
}}, migrations.RequireTable("db3_go_apps", "id state definition updated_at"),
	migrations.RequireTable("db3_go_app_runtimes", "id started_at app_contracts"),
	migrations.RequireTable("db3_go_plugin_activations", "app_id scope_type scope_id active changed_by changed_at"))

// Migrations returns the explicit bootstrap assets required before runtime admission.
func Migrations() migrations.Set { return schema }

// Initialize creates or verifies the service metadata through the existing migration ledger.
func (manager *Manager) Initialize(ctx context.Context) error {
	_, err := migrations.Apply(ctx, manager.pool, migrations.Policy{}, Migrations())
	return err
}

// installationReader accepts an ordinary pool or the maintenance lock's dedicated connection.
type installationReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// readInstallations reads authoritative metadata even if a compiled feature has been removed.
func readInstallations(ctx context.Context, conn installationReader) (map[string]record, error) {
	rows, err := conn.QueryContext(ctx, "SELECT id,state,definition FROM db3_go_apps")
	if err != nil {
		return nil, fmt.Errorf("read app registry schema: %w", err)
	}
	defer rows.Close()
	result := make(map[string]record)
	for rows.Next() {
		var id string
		var state State
		var body []byte
		if err := rows.Scan(&id, &state, &body); err != nil {
			return nil, err
		}
		var item record
		if json.Unmarshal(body, &item) != nil || item.ID != id || validateManifest(item.Manifest) != nil {
			return nil, fmt.Errorf("invalid installation metadata for %q", id)
		}
		if err := validateDescription(item.Models, item.Routes); err != nil {
			return nil, fmt.Errorf("invalid retained app description for %q: %w", id, err)
		}
		for _, job := range item.Jobs {
			if !job.Valid() || !slices.Contains(item.OwnedJobs, job.Name) {
				return nil, fmt.Errorf("invalid retained job ownership for %q", id)
			}
		}
		for _, schedule := range item.Bindings {
			if !slices.Contains(item.Jobs, schedule.Job) || !slices.Contains(item.OwnedSchedules, schedule.Name) {
				return nil, fmt.Errorf("invalid retained schedule ownership for %q", id)
			}
		}
		item.State = state
		item.ExpandingTo = ""
		if item.Expanding != nil {
			item.ExpandingTo = item.Expanding.Version
		}
		result[id] = item
	}
	return result, rows.Err()
}

type statementWriter interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

// saveInstallation changes the enablement and definition as one observed database row.
func saveInstallation(ctx context.Context, target statementWriter, item record) error {
	body, err := json.Marshal(item)
	if err != nil {
		return err
	}
	_, err = target.ExecContext(ctx, `INSERT INTO db3_go_apps (id,state,definition) VALUES (?,?,?)
		ON DUPLICATE KEY UPDATE state=VALUES(state),definition=VALUES(definition)`, item.ID, item.State, body)
	return err
}

// reserveOwnership refuses a second app's use of retained names and migration scopes.
func reserveOwnership(reserved map[string]string, item record) error {
	for _, group := range []struct {
		prefix string
		names  []string
	}{{"job:", item.OwnedJobs}, {"migration:", item.MigrationOwners}, {"schedule:", item.OwnedSchedules}} {
		for _, name := range group.names {
			key := group.prefix + name
			if owner, exists := reserved[key]; exists && owner != item.ID {
				return fmt.Errorf("app %q cannot own %s%s held by %q", item.ID, group.prefix, name, owner)
			}
			reserved[key] = item.ID
		}
	}
	return nil
}

// verifyQuiescent refuses live and uncertain processes before app maintenance.
func verifyQuiescent(ctx context.Context, conn *sql.Conn) error {
	var id string
	err := conn.QueryRowContext(ctx, "SELECT id FROM db3_go_app_runtimes LIMIT 1").Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("%w: %s", ErrRuntimesPresent, id)
}

// union retains each job name claimed by earlier versions of the same installation.
func union(previous, current []string) []string {
	names := append(slices.Clone(previous), current...)
	slices.Sort(names)
	return slices.Compact(names)
}
