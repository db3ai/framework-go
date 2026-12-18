package launcher

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/config"
	"github.com/db3ai/framework-go/db"
)

// passwordSuspension reads Notes' optional overrides for the framework's standard password policy.
func passwordSuspension() (auth.PasswordSuspensionOptions, error) {
	policy := auth.DefaultPasswordSuspension()
	if value := strings.TrimSpace(os.Getenv("AUTH_PASSWORD_SUSPENSION_MAX_ATTEMPTS")); value != "" {
		limit, err := strconv.ParseUint(value, 10, 32)
		if err != nil || limit < 1 || limit > 1_000_000 {
			return policy, errors.New("AUTH_PASSWORD_SUSPENSION_MAX_ATTEMPTS must be an integer from 1 to 1000000")
		}
		policy.MaxFailedAttempts = uint32(limit)
	}
	if value := strings.TrimSpace(os.Getenv("AUTH_PASSWORD_SUSPENSION_DURATION_MS")); value != "" {
		duration, err := strconv.ParseUint(value, 10, 32)
		if err != nil || duration < 1_000 || duration > 86_400_000 {
			return policy, errors.New("AUTH_PASSWORD_SUSPENSION_DURATION_MS must be an integer from 1000 to 86400000")
		}
		policy.Duration = time.Duration(duration) * time.Millisecond
	}
	return policy, nil
}

// defaultEnvironment reads an optional process setting or returns the local default.
func defaultEnvironment(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

// openDatabase owns the pool and, when configured, drains its query event sender at close.
func openDatabase() (*sql.DB, func(), error) {
	settings, err := db.MySQLSettingsFromEnv(config.ProcessEnv(), os.Getenv("DB3_DATABASE_DSN"))
	if err != nil {
		return nil, nil, err
	}
	connector, err := settings.Connector()
	if err != nil {
		return nil, nil, err
	}
	var dispatcher *db.QueryDispatcher
	if options, enabled := db.DefaultQueryMonitorOptions(os.Getenv); enabled {
		dispatcher, _ = db.NewQueryDispatcher(db.QueryDispatcherOptions{URL: db.DevtoolsEventsURL(os.Getenv)})
		if dispatcher != nil {
			options.Dispatch = dispatcher.Dispatch
		}
		connector = db.MonitorConnector(connector, db.NewQueryMonitor(options))
	}
	closeDispatcher := func() {
		if dispatcher != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = dispatcher.Close(ctx)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := settings.OpenPool(ctx, connector)
	if err != nil {
		closeDispatcher()
		return nil, nil, err
	}
	return pool, func() {
		_ = pool.Close()
		closeDispatcher()
	}, nil
}
