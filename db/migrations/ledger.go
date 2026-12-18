package migrations

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

const createLedger = `CREATE TABLE IF NOT EXISTS db3_go_migrations (
	owner VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	migration_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	checksum CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	phase ENUM('expand','contract') NOT NULL,
	state ENUM('pending','applied','failed','reverting','rollback_failed','rolled_back') NOT NULL,
	changed_at DATETIME(6) NOT NULL,
	PRIMARY KEY (owner,migration_id)
) ENGINE=InnoDB`

type state string

const (
	pending        state = "pending"
	applied        state = "applied"
	failed         state = "failed"
	reverting      state = "reverting"
	rollbackFailed state = "rollback_failed"
	rolledBack     state = "rolled_back"
)

type historyEntry struct {
	Step
	state     state
	changedAt string
}

// onLockedConnection waits for the advisory lock and pins SQL operations to that database session.
func onLockedConnection(ctx context.Context, pool *sql.DB, waitSeconds float64, work func(*sql.Conn) error) (err error) {
	if pool == nil {
		return errors.New("migrations require a database pool")
	}
	conn, err := pool.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return lockConnection(ctx, conn, waitSeconds, work)
}

// lockConnection scopes the migration lock to a caller-owned connection.
func lockConnection(ctx context.Context, conn *sql.Conn, waitSeconds float64, work func(*sql.Conn) error) (err error) {
	var database sql.NullString
	var caseMode int
	if err := conn.QueryRowContext(ctx, "SELECT DATABASE(),@@lower_case_table_names").Scan(&database, &caseMode); err != nil {
		return err
	}
	if !database.Valid || database.String == "" {
		return errors.New("migrations require a selected database")
	}
	name := database.String
	if caseMode != 0 {
		name = strings.ToLower(name)
	}
	sum := sha256.Sum256([]byte(name))
	key := fmt.Sprintf("db3.go.migrations:%x", sum[:20])
	var acquired sql.NullInt64
	if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?,?)", key, waitSeconds).Scan(&acquired); err != nil {
		discardConnection(conn)
		return err
	}
	if !acquired.Valid || acquired.Int64 != 1 {
		return ErrBusy
	}
	defer func() {
		// A cancelled operation must still release the session lock before returning the connection.
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		var released sql.NullInt64
		releaseErr := conn.QueryRowContext(cleanup, "SELECT RELEASE_LOCK(?)", key).Scan(&released)
		if releaseErr != nil || !released.Valid || released.Int64 != 1 {
			discardConnection(conn)
			if err == nil {
				err = fmt.Errorf("could not verify release of migration lock: %v", releaseErr)
			}
		}
	}()
	return work(conn)
}

// discardConnection prevents an uncertain session lock from returning to the application pool.
func discardConnection(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
}

// readHistory reads an owner's full ordered ledger, allowing a genuinely absent ledger.
func readHistory(ctx context.Context, conn *sql.Conn, owner string) ([]historyEntry, error) {
	rows, err := conn.QueryContext(ctx, `SELECT migration_id,checksum,phase,state,CAST(changed_at AS CHAR) FROM db3_go_migrations
		WHERE owner=? ORDER BY migration_id`, owner)
	if err != nil {
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) && mysqlErr.Number == 1146 {
			return nil, nil
		}
		return nil, err
	}
	defer rows.Close()
	var entries []historyEntry
	for rows.Next() {
		entry := historyEntry{Step: Step{Owner: owner}}
		if err := rows.Scan(&entry.ID, &entry.Checksum, &entry.Phase, &entry.state, &entry.changedAt); err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	return entries, rows.Err()
}

// beginForward records an uncertain migration before executing SQL that can implicitly commit.
func beginForward(ctx context.Context, conn *sql.Conn, step Step, previous state) error {
	if previous == rolledBack {
		return transition(ctx, conn, step, rolledBack, pending)
	}
	_, err := conn.ExecContext(ctx, `INSERT INTO db3_go_migrations
		(owner,migration_id,checksum,phase,state,changed_at) VALUES (?,?,?,?,'pending',UTC_TIMESTAMP(6))`,
		step.Owner, step.ID, step.Checksum, step.Phase)
	return err
}

type ledgerWriter interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

// transition updates only the exact expected checksum and previous durable state.
func transition(ctx context.Context, conn ledgerWriter, step Step, previous, next state) error {
	result, err := conn.ExecContext(ctx, `UPDATE db3_go_migrations SET state=?,changed_at=UTC_TIMESTAMP(6)
		WHERE owner=? AND migration_id=? AND checksum=? AND phase=? AND state=?`,
		next, step.Owner, step.ID, step.Checksum, step.Phase, previous)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return fmt.Errorf("%w for %s/%s during %s", ErrHistory, step.Owner, step.ID, previous)
	}
	return nil
}

// execute applies authored statement boundaries in order on the pinned session.
func execute(ctx context.Context, conn *sql.Conn, statements []string) error {
	for index, statement := range statements {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("statement %d: %w", index+1, err)
		}
	}
	return nil
}
