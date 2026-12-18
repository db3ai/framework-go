package notes

import (
	_ "embed"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
)

//go:embed review_labels.schema.snapshot.json
var reviewLabelBaseline []byte

// reviewLabelCreate preserves the reviewed migration bytes used for its installed checksum.
const reviewLabelCreate = "CREATE TABLE `review_labels_labels` (`id` char(26) CHARACTER SET `ascii` COLLATE `ascii_bin` NOT NULL, " +
	"`label` varchar(120) CHARACTER SET `utf8mb4` NOT NULL, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4\n"

// ReviewLabelsApp declares an independently installable model-owned Notes feature.
func ReviewLabelsApp() apps.Definition {
	model, err := db.DefineModel(db.ModelOptions{
		Table: "review_labels_labels", Primary: "id",
		Fields: []db.Field{
			db.ULIDWithOptions("id", db.ULIDOptions{}),
			db.Text("label", db.TextOptions{Required: true, Max: 120}),
		},
	})
	if err != nil {
		panic(err)
	}
	snapshot, err := db.ModelSnapshot(model)
	if err != nil {
		panic(err)
	}
	baseline, err := migrations.ParseSnapshot(reviewLabelBaseline)
	if err != nil {
		panic(err)
	}
	return apps.Definition{
		Manifest: apps.Manifest{ID: "review_labels", Name: "Review Labels", Version: "1.0.0", APIVersion: 1,
			Description: "Labels for reviewing notes."},
		Models: []apps.ModelDescription{{Name: "Label", Table: "review_labels_labels"}},
		ModelMigrations: &apps.ModelMigrations{Baseline: baseline, Snapshot: snapshot, Authored: []migrations.Migration{{
			ID: "20261214040516_create_review_labels", Phase: migrations.Expand, Up: []string{reviewLabelCreate},
		}}},
	}
}
