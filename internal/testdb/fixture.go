// Package testdb creates isolated MariaDB schemas for integration tests.
package testdb

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

var labelName = regexp.MustCompile(`^[a-z][a-z_]{0,23}$`)

// Open creates a unique schema on the configured loopback server and removes it during test cleanup.
func Open(t testing.TB, label string) *sql.DB {
	t.Helper()
	raw := os.Getenv("DB3_TEST_DSN")
	if raw == "" {
		t.Skip("set DB3_TEST_DSN for a disposable MariaDB test database")
	}
	config, err := mysql.ParseDSN(raw)
	if err != nil || !strings.HasPrefix(config.DBName, "db3_go_test_") || !labelName.MatchString(label) {
		t.Fatal("the test requires a disposable database and a safe schema label")
	}
	if config.Net == "tcp" {
		host, _, err := net.SplitHostPort(config.Addr)
		if err != nil || (host != "localhost" && !net.ParseIP(host).IsLoopback()) {
			t.Fatal("the test requires a loopback MariaDB connection")
		}
	} else if config.Net != "unix" {
		t.Fatal("the test requires local MariaDB")
	}
	admin, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	random := make([]byte, 8)
	if _, err := rand.Read(random); err != nil {
		t.Fatal(err)
	}
	name := "db3_go_test_" + label + "_" + hex.EncodeToString(random)
	if _, err := admin.ExecContext(t.Context(), "CREATE DATABASE `"+name+"`"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(ctx, "DROP DATABASE `"+name+"`"); err != nil {
			t.Error(err)
		}
	})
	config.DBName = name
	pool, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	return pool
}
