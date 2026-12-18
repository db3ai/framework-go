package migrations_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
)

// TestAdoptedMigrationsRemainForwardOnly verifies receipts and their durable rollback floor.
func TestAdoptedMigrationsRemainForwardOnly(t *testing.T) {
	pool := testdb.Open(t, "baseline_floor")
	ctx := t.Context()
	initial := migrations.Migration{ID: "20261211000001_create", Phase: migrations.Expand,
		Up:   []string{"CREATE TABLE legacy_notes (id INT PRIMARY KEY, title VARCHAR(80) NOT NULL)"},
		Down: []string{"DROP TABLE legacy_notes"},
	}
	annotation := migrations.Migration{ID: "20261211000002_annotation", Phase: migrations.Expand,
		Up:   []string{"ALTER TABLE legacy_notes ADD COLUMN annotation TEXT NULL"},
		Down: []string{"ALTER TABLE legacy_notes DROP COLUMN annotation"},
	}
	set := migrations.MustDefine("notes", []migrations.Migration{initial, annotation},
		migrations.RequireTable("legacy_notes", "id title annotation"))
	exec(t, ctx, pool, initial.Up[0])
	exec(t, ctx, pool, annotation.Up[0])
	exec(t, ctx, pool, "INSERT INTO legacy_notes(id,title,annotation) VALUES (1,'kept','also kept')")
	snapshot := migrations.InspectionSnapshot{FormatVersion: 1, Dialect: "mariadb", Tables: []migrations.InspectionTable{
		{Name: "legacy_notes", Columns: []migrations.InspectionColumn{
			{Name: "id", Type: "int", Primary: true},
			{Name: "title", Type: "varchar(80)"},
			{Name: "annotation", Type: "text", Nullable: true},
		}},
	}}
	baseline := migrations.Baseline{Owner: set.Owner(), Snapshot: snapshot}
	result, err := migrations.ApplyWithBaseline(ctx, pool, migrations.Policy{}, baseline, set)
	success(t, err)
	if !reflect.DeepEqual(result.Baselined, set.Steps()) || len(result.Applied) != 0 {
		t.Fatalf("unexpected baseline receipts: %+v", result)
	}
	policy := migrations.Policy{AllowContract: true}
	if _, err := migrations.Rollback(ctx, pool, policy, set); !errors.Is(err, migrations.ErrAdoptedReversal) {
		t.Fatalf("unprotected baseline reversal: %v", err)
	}
	next := migrations.Migration{ID: "20261211000003_label", Phase: migrations.Expand,
		Up:   []string{"ALTER TABLE legacy_notes ADD COLUMN label TEXT NULL"},
		Down: []string{"ALTER TABLE legacy_notes DROP COLUMN label"},
	}
	later := migrations.MustDefine("notes", []migrations.Migration{initial, annotation, next},
		migrations.RequireTable("legacy_notes", "id title annotation label"))
	applied, err := migrations.Apply(ctx, pool, migrations.Policy{}, later)
	stepCount(t, applied, err, 1)
	reversed, err := migrations.Rollback(ctx, pool, policy, later)
	success(t, err)
	if reversed.ID != next.ID {
		t.Fatalf("unexpected reversal: %s", reversed.ID)
	}
	if _, err := migrations.Rollback(ctx, pool, policy, later); !errors.Is(err, migrations.ErrAdoptedReversal) {
		t.Fatalf("adoption floor did not survive a later migration reversal: %v", err)
	}
	assertCount(t, pool, "SELECT COUNT(*) FROM legacy_notes WHERE annotation='also kept'", 1)
}
