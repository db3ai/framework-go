package db_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/security"
)

// TestSharedFieldSettings compares built-in and app-defined field presentation with the portable contract.
func TestSharedFieldSettings(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared field settings fixture")
	}
	fixture, err := os.ReadFile(filepath.Join(root, "fixtures", "field-settings-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var expected struct {
		Version int
		Models  map[string]db.TableFieldSettings
	}
	if err := json.Unmarshal(fixture, &expected); err != nil || expected.Version != 1 {
		t.Fatalf("invalid field settings fixture: %v", err)
	}
	embedding, err := db.Vector("embedding", db.VectorOptions{Dimensions: 3})
	if err != nil {
		t.Fatal(err)
	}
	owners, err := db.DefineModel(db.ModelOptions{
		Table: "settings_owners", Primary: "id",
		LabelFields: []string{"name", "password", "missing", "email"},
		Fields: []db.Field{
			db.ULID("id", "id", true),
			db.Text("name", db.TextOptions{Column: "display_name", Max: 120}).WithLabel("Full name"),
			db.Email("email", "email"),
			db.Password("password", "password", security.ScryptPasswordHash{}),
			db.Text("opaque", db.TextOptions{}).WithoutSettings(),
			embedding,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	choice := displayField("stage", db.FieldSettingChoice)
	choice.Settings.Choices = []string{"idea", "done"}
	tasks, err := db.DefineModel(db.ModelOptions{
		Table: "settings_tasks", Primary: "id",
		LabelFields: []string{"title", "dueAt", "missing", "owner", "stage", "site", "done"},
		Fields: []db.Field{
			db.ULID("id", "id", true),
			db.Text("title", db.TextOptions{Max: 120}).WithLabel(" Title "),
			db.Text("notes", db.TextOptions{}),
			displayField("site", db.FieldSettingURL),
			displayField("done", db.FieldSettingBoolean),
			displayField("count", db.FieldSettingNumber),
			displayField("price", db.FieldSettingNumber),
			db.Timestamp("dueAt", "due_at", false, db.ManualTime),
			choice,
			displayField("extra", db.FieldSettingJSON),
			db.Link("owner", func() *db.Model { return owners }, db.LinkOptions{}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	choice.Settings.Choices[0] = "changed outside the model"
	for name, model := range map[string]*db.Model{"settings_owners": owners, "settings_tasks": tasks} {
		actual, err := db.CollectFieldSettings(model)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(actual, expected.Models[name]) {
			t.Fatalf("%s: got %+v, want %+v", name, actual, expected.Models[name])
		}
	}
}

// displayField attaches a database control to an app-defined text-backed field.
func displayField(name string, kind db.FieldSettingType) db.Field {
	field := db.Text(name, db.TextOptions{Max: 120})
	field.Settings.Type = kind
	return field
}
