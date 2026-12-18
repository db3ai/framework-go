package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/config"
)

// TestSharedConnectionSettings runs the portable database configuration cases.
func TestSharedConnectionSettings(t *testing.T) {
	directory := os.Getenv("DB3_CONTRACTS_DIR")
	if directory == "" {
		t.Skip("set DB3_CONTRACTS_DIR to run the cross-edition settings cases")
	}
	var fixture struct {
		Version int
		Cases   []struct {
			Name        string
			Environment map[string]string
			Expected    struct {
				Dialect  string
				Host     string
				Port     int
				User     string
				Password string
				Database string
				Minimum  int
				Maximum  int
			}
			Error string
		}
	}
	data, err := os.ReadFile(filepath.Join(directory, "fixtures", "database-connection-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Version != 1 {
		t.Fatalf("unexpected database fixture version %d", fixture.Version)
	}
	for _, entry := range fixture.Cases {
		t.Run(entry.Name, func(t *testing.T) {
			settings, err := MySQLSettingsFromEnv(config.NewEnv(entry.Environment), "")
			if entry.Error != "" {
				if err == nil || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(entry.Error)) {
					t.Fatalf("expected a %s configuration error, got %v", entry.Error, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			host, port, err := net.SplitHostPort(settings.connection.Addr)
			if err != nil {
				t.Fatal("expected a TCP endpoint")
			}
			expected := entry.Expected
			if settings.DialectName() != expected.Dialect || host != expected.Host ||
				port != strconv.Itoa(expected.Port) || settings.connection.User != expected.User ||
				settings.connection.Passwd != expected.Password || settings.connection.DBName != expected.Database ||
				settings.minimum != expected.Minimum || settings.maximum != expected.Maximum {
				t.Fatal("resolved database connection differs from the shared contract")
			}
			if settings.connection.Loc != time.UTC || !settings.connection.ParseTime ||
				settings.connection.Params["time_zone"] != "'+00:00'" {
				t.Fatal("connection must parse dates and initialize each session in UTC")
			}
		})
	}
}

// TestNativeDSNOverride retains deployment options and sets the connection time zone.
func TestNativeDSNOverride(t *testing.T) {
	env := config.NewEnv(map[string]string{"DATABASE_URL": "unused-setting", "DB_CONNECTION": "unused-setting"})
	settings, err := MySQLSettingsFromEnv(env, "local@tcp(127.0.0.1:3321)/notes?clientFoundRows=true&time_zone=%27%2B05%3A45%27")
	if err != nil {
		t.Fatal(err)
	}
	if settings.connection.DBName != "notes" || !settings.connection.ClientFoundRows ||
		settings.connection.Params["time_zone"] != "'+00:00'" {
		t.Fatal("explicit DSN or connection timezone was not preserved correctly")
	}
}

// TestConfiguredDatabasePool opens distinct physical connections against a disposable database.
func TestConfiguredDatabasePool(t *testing.T) {
	raw := os.Getenv("DB3_TEST_CONNECTION_URL")
	if raw == "" {
		t.Skip("set DB3_TEST_CONNECTION_URL to an isolated loopback database")
	}
	endpoint, err := url.Parse(raw)
	if err != nil {
		t.Fatal("invalid test connection URL")
	}
	host := endpoint.Hostname()
	database := strings.TrimPrefix(endpoint.Path, "/")
	if (host != "127.0.0.1" && host != "::1" && host != "localhost") || !strings.HasPrefix(database, "db3_connection_") {
		t.Fatal("the test requires a disposable loopback schema")
	}
	password, _ := endpoint.User.Password()
	for name, variables := range map[string]map[string]string{
		"url":    {"DATABASE_URL": raw},
		"fields": {"DB_HOST": host, "DB_PORT": endpoint.Port(), "DB_DATABASE": database, "DB_USER": endpoint.User.Username(), "DB_PASSWORD": password},
	} {
		t.Run(name, func(t *testing.T) {
			variables["DB_CONNECTION"] = "mariadb"
			variables["DB_POOL_MIN"] = "2"
			variables["DB_POOL_MAX"] = "3"
			settings, err := MySQLSettingsFromEnv(config.NewEnv(variables), "")
			if err != nil {
				t.Fatal(err)
			}
			connector, err := settings.Connector()
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			pool, err := settings.OpenPool(ctx, connector)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			if stats := pool.Stats(); stats.OpenConnections != 2 || stats.MaxOpenConnections != 3 {
				t.Fatalf("pool has %d initial connections and a maximum of %d", stats.OpenConnections, stats.MaxOpenConnections)
			}
			var held []*sql.Conn
			defer func() {
				for _, connection := range held {
					_ = connection.Close()
				}
			}()
			for range 3 {
				connection, err := pool.Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				held = append(held, connection)
			}
			ids := make(map[uint64]struct{})
			for _, connection := range held {
				var id uint64
				var schema, zone, global string
				var value time.Time
				err := connection.QueryRowContext(ctx, "SELECT CONNECTION_ID(), DATABASE(), @@session.time_zone, @@global.time_zone, CAST('2040-06-12 09:14:21.125' AS DATETIME(3))").Scan(&id, &schema, &zone, &global, &value)
				if err != nil {
					t.Fatal(err)
				}
				serverZone := os.Getenv("DB3_TEST_CONNECTION_SERVER_ZONE")
				if schema != database || zone != "+00:00" || serverZone != "" && global != serverZone ||
					value.UTC().Format(time.RFC3339Nano) != "2040-06-12T09:14:21.125Z" {
					t.Fatalf("expected UTC with the selected server default, got %q, %q, %v", zone, global, value)
				}
				ids[id] = struct{}{}
			}
			if len(ids) != 3 {
				t.Fatal("expected three distinct database sessions")
			}
			waiting, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			fourth, err := pool.Conn(waiting)
			cancel()
			if fourth != nil {
				_ = fourth.Close()
			}
			if !errors.Is(err, context.DeadlineExceeded) || pool.Stats().WaitCount == 0 {
				t.Fatalf("a fourth checkout must wait for a free slot, got %v", err)
			}
		})
	}
}
