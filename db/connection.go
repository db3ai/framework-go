package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/db3ai/framework-go/config"
	"github.com/db3ai/framework-go/internal/ecmascript"
	"github.com/go-sql-driver/mysql"
)

// MySQLSettings owns private connection credentials and pool limits for MySQL or MariaDB.
type MySQLSettings struct {
	dialect    Dialect
	connection *mysql.Config
	minimum    int
	maximum    int
}

// MySQLSettingsFromEnv uses an explicit native DSN, DATABASE_URL, or the standard DB fields.
func MySQLSettingsFromEnv(env config.Env, dsnOverride string) (MySQLSettings, error) {
	minimum, err := connectionInteger(env, "DB_POOL_MIN", 0, 0, 1<<31-1)
	if err != nil {
		return MySQLSettings{}, err
	}
	maximum, err := connectionInteger(env, "DB_POOL_MAX", 10, 1, 1<<31-1)
	if err != nil {
		return MySQLSettings{}, err
	}
	if minimum > maximum {
		return MySQLSettings{}, errors.New("DB_POOL_MIN must be no greater than DB_POOL_MAX")
	}

	dialect, dialectErr := ResolveDialect(connectionValue(env, "DB_CONNECTION", "mysql2"))
	var settings *mysql.Config
	if dsnOverride != "" {
		if dialect != DialectMariaDB {
			dialect = DialectMySQL
		}
		settings, err = mysql.ParseDSN(dsnOverride)
		if err != nil {
			return MySQLSettings{}, errors.New("invalid MySQL or MariaDB DSN")
		}
	} else {
		if dialectErr != nil || dialect == DialectPostgres {
			return MySQLSettings{}, errors.New("DB_CONNECTION must select mysql, mysql2 or mariadb")
		}
		if raw := connectionValue(env, "DATABASE_URL", ""); raw != "" {
			settings, err = connectionFromURL(raw)
		} else {
			settings, err = connectionFromFields(env)
		}
		if err != nil {
			return MySQLSettings{}, err
		}
	}

	settings.ParseTime = true
	settings.Loc = time.UTC
	if settings.Params == nil {
		settings.Params = make(map[string]string)
	}
	// The driver applies these settings on every physical connection, including replacements.
	settings.Params["time_zone"] = "'+00:00'"
	return MySQLSettings{dialect: dialect, connection: settings, minimum: minimum, maximum: maximum}, nil
}

// DialectName returns the selected SQL dialect label.
func (settings MySQLSettings) DialectName() string {
	return string(settings.dialect)
}

// Dialect returns the configured field storage conventions for this connection.
func (settings MySQLSettings) Dialect() Dialect {
	return settings.dialect
}

// Connector prepares the configured driver for an application-owned pool or wrapper.
func (settings MySQLSettings) Connector() (driver.Connector, error) {
	if settings.connection == nil {
		return nil, errors.New("database connection settings are missing")
	}
	connector, err := mysql.NewConnector(settings.connection.Clone())
	if err != nil {
		return nil, errors.New("invalid MySQL or MariaDB connection options")
	}
	return connector, nil
}

// OpenPool applies connection limits and opens the requested initial connections.
func (settings MySQLSettings) OpenPool(ctx context.Context, connector driver.Connector) (*sql.DB, error) {
	if connector == nil || settings.maximum == 0 {
		return nil, errors.New("database connection settings are missing")
	}
	pool := sql.OpenDB(connector)
	pool.SetMaxOpenConns(settings.maximum)
	pool.SetMaxIdleConns(min(settings.maximum, max(settings.minimum, 2)))
	if err := warmConnections(ctx, pool, settings.minimum); err != nil {
		_ = pool.Close()
		return nil, err
	}
	return pool, nil
}

// warmConnections holds each checkout until the requested number of distinct sessions is open.
func warmConnections(ctx context.Context, pool *sql.DB, minimum int) error {
	var held []*sql.Conn
	defer func() {
		for _, connection := range held {
			_ = connection.Close()
		}
	}()
	for range minimum {
		connection, err := pool.Conn(ctx)
		if err != nil {
			return err
		}
		held = append(held, connection)
	}
	return nil
}

// connectionFromFields resolves credentials and defaults without formatting a DSN containing secrets.
func connectionFromFields(env config.Env) (*mysql.Config, error) {
	database := connectionValue(env, "DB_DATABASE", "")
	if database == "" {
		return nil, errors.New("DB_DATABASE is required")
	}
	port, err := connectionInteger(env, "DB_PORT", 3306, 1, 65535)
	if err != nil {
		return nil, err
	}
	host := connectionValue(env, "DB_HOST", "127.0.0.1")
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	settings := mysql.NewConfig()
	settings.Net = "tcp"
	settings.Addr = net.JoinHostPort(host, strconv.Itoa(port))
	settings.User = connectionValue(env, "DB_USER", "root")
	settings.Passwd = connectionValue(env, "DB_PASSWORD", "")
	settings.DBName = database
	return settings, nil
}

// connectionFromURL resolves a portable database URL without leaking it in diagnostics.
func connectionFromURL(raw string) (*mysql.Config, error) {
	endpoint, err := url.Parse(ecmascript.TrimSpace(raw))
	if err != nil || endpoint.Opaque != "" {
		return nil, errors.New("invalid DATABASE_URL")
	}
	switch strings.ToLower(endpoint.Scheme) {
	case "mysql", "mysql2", "mariadb":
	default:
		return nil, errors.New("DATABASE_URL must use mysql, mysql2 or mariadb")
	}
	host := endpoint.Hostname()
	if host == "" {
		host = "127.0.0.1"
	}
	port := endpoint.Port()
	if port == "" {
		port = "3306"
	}
	numericPort, err := strconv.ParseUint(port, 10, 16)
	if err != nil || numericPort == 0 {
		return nil, errors.New("invalid port in DATABASE_URL")
	}
	parameters, err := url.ParseQuery(endpoint.RawQuery)
	if err != nil {
		return nil, errors.New("invalid options in DATABASE_URL")
	}
	parameters.Del("timezone")
	settings, err := mysql.ParseDSN("tcp(127.0.0.1)/?" + parameters.Encode())
	if err != nil {
		return nil, errors.New("invalid options in DATABASE_URL")
	}
	settings.Addr = net.JoinHostPort(host, port)
	settings.DBName = strings.TrimPrefix(endpoint.Path, "/")
	settings.User = endpoint.User.Username()
	settings.Passwd, _ = endpoint.User.Password()
	return settings, nil
}

// connectionValue supplies the conventional fallback for an absent or empty variable.
func connectionValue(env config.Env, name string, fallback string) string {
	if value, found := env.String(name); found && value != "" {
		return value
	}
	return fallback
}

// connectionInteger checks pool and port settings without echoing potentially sensitive values.
func connectionInteger(env config.Env, name string, fallback, lower, upper int) (int, error) {
	number, found, err := env.IntegerNumber(name)
	if err != nil || found && (number < float64(lower) || number > float64(upper)) {
		return 0, fmt.Errorf("%s must be an integer from %d to %d", name, lower, upper)
	}
	if !found {
		return fallback, nil
	}
	return int(number), nil
}
