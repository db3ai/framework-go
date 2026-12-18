package migrations

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/go-sql-driver/mysql"
)

// ErrBaseline describes a populated schema that cannot be adopted from the reviewed snapshot.
var ErrBaseline = errors.New("database does not match the migration baseline")

// ErrAdoptedReversal protects data created before this migration ledger existed.
var ErrAdoptedReversal = errors.New("adopted migrations are forward-only")

// Baseline selects one application's untracked migration history for optional adoption.
type Baseline struct {
	// Owner identifies the compiled migration set.
	Owner string
	// Snapshot describes the reviewed end state of every migration in the set.
	Snapshot InspectionSnapshot
	// OwnedTables distinguishes the application's own tables from shared tables
	// it also checks. A nil list uses every table in the snapshot.
	OwnedTables []string
}

// BaselineResult identifies authored SQL executions and adopted migrations separately.
type BaselineResult struct {
	Applied   []Step `json:"applied"`
	Baselined []Step `json:"baselined"`
}

const createBaselines = `CREATE TABLE IF NOT EXISTS db3_go_migration_baselines (
	owner VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	migration_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	checksum CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	PRIMARY KEY (owner,migration_id)
) ENGINE=InnoDB`

// ApplyWithBaseline adopts one matching owner on the held migration connection
// and applies ordinary pending migrations for the other owners. An empty
// owner schema or an existing owner ledger uses the ordinary migration path.
func ApplyWithBaseline(ctx context.Context, pool *sql.DB, policy Policy, baseline Baseline, sets ...Set) (result BaselineResult, err error) {
	result = BaselineResult{Applied: []Step{}, Baselined: []Step{}}
	err = WithLock(ctx, pool, func(maintenance Maintenance) error {
		plan, err := maintenance.Preview(ctx, sets...)
		if err != nil {
			return err
		}
		steps, err := maintenance.baselineSteps(ctx, baseline, sets)
		if err != nil {
			return err
		}
		if len(steps) > 0 {
			plan.Pending = slices.DeleteFunc(plan.Pending, func(step Step) bool { return step.Owner == baseline.Owner })
			if err := plan.ValidateApply(policy); err != nil {
				return err
			}
			if err := recordBaseline(ctx, maintenance.conn, steps); err != nil {
				return err
			}
			result.Baselined = steps
		}
		applied, err := maintenance.Apply(ctx, policy, sets...)
		result.Applied = append(result.Applied, applied...)
		return err
	})
	return result, err
}

// baselineSteps proves that the reviewed catalog and the owner's compiled requirements already hold.
func (maintenance Maintenance) baselineSteps(ctx context.Context, baseline Baseline, sets []Set) ([]Step, error) {
	var set Set
	for _, item := range sets {
		if item.owner == baseline.Owner {
			set = item
			break
		}
	}
	if set.owner == "" || len(set.migrations) == 0 || len(baseline.Snapshot.Tables) == 0 {
		return nil, errors.New("baseline requires a compiled migration owner and a reviewed schema snapshot")
	}
	history, err := readHistory(ctx, maintenance.conn, set.owner)
	if err != nil || len(history) != 0 {
		return nil, err
	}
	owned, err := baseline.ownedTableNames(set)
	if err != nil {
		return nil, err
	}
	report, err := inspectSchemaOn(ctx, maintenance.conn, baseline.Snapshot)
	if err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(report.Observed.Tables, func(table InspectionTable) bool { return owned[table.Name] }) {
		return nil, nil
	}
	if !report.SchemaMatches {
		return nil, fmt.Errorf("%w for %s", ErrBaseline, set.owner)
	}
	if err := set.verifySchema(ctx, maintenance.conn, false); err != nil {
		return nil, fmt.Errorf("%w for %s: %w", ErrBaseline, set.owner, err)
	}
	return set.Steps(), nil
}

// ownedTableNames requires the reviewed snapshot to cover every table and column declared by the owner.
func (baseline Baseline) ownedTableNames(set Set) (map[string]bool, error) {
	declared := make(map[string]InspectionTable, len(baseline.Snapshot.Tables))
	for _, table := range baseline.Snapshot.Tables {
		if _, duplicate := declared[table.Name]; duplicate || !sqlName.MatchString(table.Name) || len(table.Columns) == 0 {
			return nil, fmt.Errorf("invalid baseline table %q", table.Name)
		}
		columns := make(map[string]bool, len(table.Columns))
		for _, column := range table.Columns {
			if !sqlName.MatchString(column.Name) || columns[column.Name] {
				return nil, fmt.Errorf("invalid baseline column %s.%s", table.Name, column.Name)
			}
			columns[column.Name] = true
		}
		declared[table.Name] = table
	}
	for _, table := range set.tables {
		model, present := declared[table.Name]
		if !present {
			return nil, fmt.Errorf("baseline is missing required table %q", table.Name)
		}
		for _, column := range table.Columns {
			if !slices.ContainsFunc(model.Columns, func(value InspectionColumn) bool { return value.Name == column }) {
				return nil, fmt.Errorf("baseline is missing required column %s.%s", table.Name, column)
			}
		}
	}
	owned := make(map[string]bool, len(declared))
	if baseline.OwnedTables == nil {
		for table := range declared {
			owned[table] = true
		}
		return owned, nil
	}
	for _, name := range baseline.OwnedTables {
		if _, present := declared[name]; !present {
			return nil, fmt.Errorf("owned baseline table %q is missing from its snapshot", name)
		}
		owned[name] = true
	}
	if len(owned) == 0 {
		return nil, errors.New("baseline requires at least one owned table")
	}
	return owned, nil
}

// recordBaseline makes all verified ledger identities and their rollback fences visible together.
func recordBaseline(ctx context.Context, conn *sql.Conn, steps []Step) error {
	for _, statement := range []string{createLedger, createBaselines} {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	// A process loss must never leave an adopted step visible without its rollback fence.
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, step := range steps {
		if _, err := tx.ExecContext(ctx, `INSERT INTO db3_go_migrations
			(owner,migration_id,checksum,phase,state,changed_at) VALUES (?,?,?,?,'applied',UTC_TIMESTAMP(6))`,
			step.Owner, step.ID, step.Checksum, step.Phase); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO db3_go_migration_baselines
			(owner,migration_id,checksum) VALUES (?,?,?)`, step.Owner, step.ID, step.Checksum); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// refuseAdoptedReversal guards authored down SQL even after later maintenance processes reconnect.
func refuseAdoptedReversal(ctx context.Context, conn *sql.Conn, step Step) error {
	var checksum string
	err := conn.QueryRowContext(ctx, "SELECT checksum FROM db3_go_migration_baselines WHERE owner=? AND migration_id=?",
		step.Owner, step.ID).Scan(&checksum)
	var mysqlErr *mysql.MySQLError
	switch {
	case errors.Is(err, sql.ErrNoRows), errors.As(err, &mysqlErr) && mysqlErr.Number == 1146:
		return nil
	case err != nil:
		return err
	case checksum != step.Checksum:
		return fmt.Errorf("%w: baseline checksum differs for %s/%s", ErrHistory, step.Owner, step.ID)
	default:
		return fmt.Errorf("%w for %s/%s", ErrAdoptedReversal, step.Owner, step.ID)
	}
}
