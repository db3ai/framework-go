package apps

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/db3ai/framework-go/db/migrations"
)

// reserveHandoff keeps an expansion out of the serving process's authorized drain.
// The reservation uses the process's own marker connection through its teardown.
func (runtime *Runtime) reserveHandoff(ctx context.Context) (func() error, error) {
	select {
	case runtime.closeGate <- struct{}{}:
		defer func() { <-runtime.closeGate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	conn := runtime.conn
	if conn == nil {
		return nil, ErrRuntimeClosing
	}
	var key string
	err := migrations.WithConnectionLock(ctx, conn, func(_ migrations.Maintenance) error {
		markers, err := runtimeStatuses(ctx, conn)
		if err != nil {
			return err
		}
		if len(markers) != 1 || markers[0].ID != runtime.id || !markers[0].OwnsLock {
			return ErrRuntimesPresent
		}
		installed, err := readInstallations(ctx, conn)
		if err != nil {
			return err
		}
		for _, app := range installed {
			if app.Expanding != nil {
				return fmt.Errorf("%w: app %q requires release %s", ErrExpansionPending, app.ID, app.Expanding.Version)
			}
		}
		key, err = handoffKey(ctx, conn)
		if err != nil {
			return err
		}
		var acquired sql.NullInt64
		var held bool
		if err := conn.QueryRowContext(ctx, "SELECT IS_USED_LOCK(?) IS NOT NULL", key).Scan(&held); err != nil {
			return err
		}
		if held {
			return ErrManagementBusy
		}
		if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?,0)", key).Scan(&acquired); err != nil {
			return err
		}
		if !acquired.Valid || acquired.Int64 != 1 {
			return ErrManagementBusy
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return func() error { return runtime.releaseHandoff(conn, key) }, nil
}

// releaseHandoff unlocks a refused or interrupted drain that retained its process connection.
func (runtime *Runtime) releaseHandoff(conn *sql.Conn, key string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	select {
	case runtime.closeGate <- struct{}{}:
		defer func() { <-runtime.closeGate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if runtime.conn == conn {
		var released sql.NullInt64
		if err := conn.QueryRowContext(ctx, "SELECT RELEASE_LOCK(?)", key).Scan(&released); err != nil {
			return err
		}
		if !released.Valid || released.Int64 != 1 {
			return fmt.Errorf("could not confirm release of the online app handoff")
		}
	}
	return nil
}

// requireNoHandoff prevents release work from racing an admitted management drain.
func requireNoHandoff(ctx context.Context, conn *sql.Conn) error {
	key, err := handoffKey(ctx, conn)
	if err != nil {
		return err
	}
	var held bool
	if err := conn.QueryRowContext(ctx, "SELECT IS_USED_LOCK(?) IS NOT NULL", key).Scan(&held); err != nil {
		return err
	}
	if held {
		return ErrManagementBusy
	}
	return nil
}

// handoffKey derives a server-local lock identity for the selected database.
func handoffKey(ctx context.Context, conn *sql.Conn) (string, error) {
	var database string
	var caseMode int
	if err := conn.QueryRowContext(ctx, "SELECT DATABASE(),@@lower_case_table_names").Scan(&database, &caseMode); err != nil {
		return "", err
	}
	if caseMode != 0 {
		database = strings.ToLower(database)
	}
	hash := sha256.Sum256([]byte(database))
	return fmt.Sprintf("db3.go.app.handoff:%x", hash[:20]), nil
}
