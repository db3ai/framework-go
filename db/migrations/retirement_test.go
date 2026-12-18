package migrations_test

import (
	"strings"
	"testing"

	"github.com/db3ai/framework-go/db/migrations"
)

// TestRetirementCannotDropLiveCaseAlias checks real physical names across MariaDB case modes.
func TestRetirementCannotDropLiveCaseAlias(t *testing.T) {
	id := migrations.SchemaColumn{Name: "id", SQLType: "bigint"}
	payload := migrations.SchemaColumn{Name: "payload", SQLType: "text", Nullable: true}
	before, err := migrations.NewSnapshot(migrations.SchemaTable{Name: "reviews", Columns: []migrations.SchemaColumn{id, payload}, PrimaryKey: []string{"id"}})
	success(t, err)
	after, err := migrations.NewSnapshot(migrations.SchemaTable{Name: "reviews", Columns: []migrations.SchemaColumn{id}, PrimaryKey: []string{"id"}})
	success(t, err)
	plan, err := migrations.PlanSchema(before, after, migrations.SchemaOptions{Retire: true})
	success(t, err)
	retire, err := plan.Migration("20261213000010_retire_payload")
	success(t, err)
	set := migrations.MustDefine("app", []migrations.Migration{retire})
	payload.Name = "Payload"
	resumed, err := migrations.NewSnapshot(migrations.SchemaTable{Name: "Reviews", Columns: []migrations.SchemaColumn{id, payload}, PrimaryKey: []string{"id"}})
	success(t, err)
	cleanup, err := migrations.PlanDropRetired(resumed, set)
	success(t, err)
	if _, err := cleanup.Statements(); err == nil || !strings.Contains(err.Error(), "current models still require") {
		t.Fatalf("cleanup accepted a live storage alias: %v", err)
	}
}
