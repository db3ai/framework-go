package db_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/security"
)

// TestSharedProjections verifies aliases, create-only defaults, selection and public displays.
func TestSharedProjections(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared projection fixture")
	}
	raw, err := os.ReadFile(filepath.Join(root, "fixtures", "projections-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Version int
		Rows    []map[string]any
		Display []map[string]any
	}
	if err := json.Unmarshal(raw, &fixture); err != nil || fixture.Version != 1 {
		t.Fatalf("invalid projection fixture: %v", err)
	}
	source, err := db.DefineModel(db.ModelOptions{
		Table: "joined_projection_sources", Primary: "id",
		Fields: []db.Field{
			db.ULID("id", "id", true),
			db.Text("title", db.TextOptions{}),
			db.Timestamp("createdAt", "created_at", false, db.CreationTime),
			db.Text("privateCode", db.TextOptions{Column: "private_code"}).Hidden(),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	accounts, err := db.DefineModel(db.ModelOptions{
		Table: "joined_projection_accounts", Primary: "id",
		Fields: []db.Field{
			db.ULID("id", "id", true),
			db.Text("name", db.TextOptions{}),
			db.Password("password", "password", security.ScryptPasswordHash{}),
			db.Text("notes", db.TextOptions{}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	fields := source.ProjectionFields(db.ModelProjectionOptions{
		Aliases: map[string]string{"title": "joined_title", "createdAt": "joined_at"},
	})
	fields = append(fields, accounts.ProjectionFields(db.ModelProjectionOptions{
		Fields: []string{"name", "password", "notes"}, Except: []string{"notes"}, Prefix: "author",
		Aliases:  map[string]string{"name": "author_name", "password": "author_password"},
		Defaults: map[string]func() (any, error){"name": func() (any, error) { return "Unknown", nil }},
	})...)
	unselectedID, err := source.ProjectionField("id")
	if err != nil {
		t.Fatal(err)
	}
	unselectedID.Name, unselectedID.Alias = "unselectedId", "unselected_id"
	projection, err := db.DefineProjection(append(fields, unselectedID)...)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := projection.FromRows(fixture.Rows)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != len(fixture.Display) {
		t.Fatalf("projected %d rows, want %d", len(rows), len(fixture.Display))
	}
	for index, row := range rows {
		if actual := row.Display(); !reflect.DeepEqual(actual, fixture.Display[index]) {
			t.Fatalf("row %d display: got %#v, want %#v", index, actual, fixture.Display[index])
		}
	}
	first := rows[0].AppData()
	if timestamp, ok := first["createdAt"].(time.Time); !ok || timestamp.Nanosecond() != 750000000 {
		t.Fatalf("expected a native timestamp with millisecond precision: %v", first["createdAt"])
	}
	if _, visible := first["privateCode"]; visible {
		t.Fatal("hidden source field leaked into application data")
	}
}
