package db_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
)

type tableDesignFixture struct {
	Version        int
	Tables         []json.RawMessage
	Invalid        []json.RawMessage
	Revisions      map[string]string
	Topic          map[string]any
	Review         map[string]any
	ExpectedReview map[string]any
}

// readTableDesignFixture loads the canonical inputs shared by all three editions.
func readTableDesignFixture(t *testing.T) tableDesignFixture {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the table design fixture")
	}
	input, err := os.ReadFile(filepath.Join(root, "fixtures", "table-design-v1.json"))
	schemaOK(t, err)
	var fixture tableDesignFixture
	schemaOK(t, json.Unmarshal(input, &fixture))
	if fixture.Version != 1 || len(fixture.Tables) != 2 {
		t.Fatal("unrecognized table design fixture")
	}
	return fixture
}

// storeTableDesignFixture writes the portable set, comparing exact file revisions with TypeScript.
func storeTableDesignFixture(t *testing.T, fixture tableDesignFixture) db.FileTableDefinitionStore {
	t.Helper()
	store := db.NewFileTableDefinitionStore(filepath.Join(t.TempDir(), "db3", "tables"))
	for _, content := range fixture.Tables {
		table, err := db.ParseTableDefinition(content)
		schemaOK(t, err)
		saved, err := store.Write(table, nil)
		schemaOK(t, err)
		if saved.Revision != fixture.Revisions[table.Name] || saved.Path != table.Name+".json" {
			t.Fatalf("unexpected portable revision for %s: %s", table.Name, saved.Revision)
		}
	}
	return store
}

// TestSharedTableDesignFiles checks canonical bytes, stale edits, and set-wide link validation.
func TestSharedTableDesignFiles(t *testing.T) {
	fixture := readTableDesignFixture(t)
	for _, invalid := range fixture.Invalid {
		if _, err := db.ParseTableDefinition(invalid); err == nil {
			t.Fatalf("accepted invalid design %s", invalid)
		}
	}
	store := storeTableDesignFixture(t, fixture)
	topic, err := store.Read("review_topics")
	schemaOK(t, err)
	if topic == nil {
		t.Fatal("missing design file")
	}
	if err := store.Remove(topic.Definition.Name, topic.Revision); err == nil {
		t.Fatal("removed a referenced table")
	}
	changes := []string{"New label A", "New label B"}
	var writers sync.WaitGroup
	writers.Add(len(changes))
	results := make(chan error, len(changes))
	for _, label := range changes {
		go func() {
			defer writers.Done()
			replacement := topic.Definition
			replacement.Label = label
			_, err := store.Write(replacement, &topic.Revision)
			results <- err
		}()
	}
	writers.Wait()
	close(results)
	success := 0
	for err := range results {
		if err == nil {
			success++
		} else if !errors.Is(err, db.ErrTableDefinitionConflict) {
			t.Fatal(err)
		}
	}
	if success != 1 {
		t.Fatalf("expected exactly one edit of the original revision, got %d", success)
	}
	if _, err := store.Write(topic.Definition, &topic.Revision); !errors.Is(err, db.ErrTableDefinitionConflict) {
		t.Fatalf("stale revision write returned %v", err)
	}
	review, err := store.Read("note_reviews")
	schemaOK(t, err)
	schemaOK(t, store.Remove(review.Definition.Name, review.Revision))
	current, err := store.Read(topic.Definition.Name)
	schemaOK(t, err)
	schemaOK(t, store.Remove(current.Definition.Name, current.Revision))
	all, err := store.List()
	schemaOK(t, err)
	if len(all) != 0 {
		t.Fatal("removed table definitions are still present")
	}
}

// TestSharedDesignedTableMigrations exercises generated DDL, field conversions and the linked model.
func TestSharedDesignedTableMigrations(t *testing.T) {
	fixture := readTableDesignFixture(t)
	store := storeTableDesignFixture(t, fixture)
	definitions, err := store.Definitions()
	schemaOK(t, err)
	models, err := db.CompileTableModels(definitions)
	schemaOK(t, err)
	snapshot, err := db.TableSchema(definitions)
	schemaOK(t, err)
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	initial := generateSchemaMigration(t, empty, snapshot, "20261213000000_note_review_tables")
	pool := testdb.Open(t, "table_design")
	ctx := t.Context()
	schemaOK(t, runSchemaMigration(pool, t, snapshot, initial))
	_, err = db.WriteFieldSettings(ctx, pool, models...)
	schemaOK(t, err)

	byName := map[string]*db.Model{}
	for i, definition := range definitions {
		byName[definition.Name] = models[i]
	}
	topic, err := byName["review_topics"].New(pool)
	schemaOK(t, err)
	schemaOK(t, topic.Fill(fixture.Topic))
	schemaOK(t, topic.Save(ctx))
	topicID, _ := topic.Value("id")
	assertRecordValue(t, topic, "contact", "hello@example.test")
	reviewModel := byName["note_reviews"]
	review, err := reviewModel.New(pool)
	schemaOK(t, err)
	schemaOK(t, review.Fill(fixture.Review))
	schemaOK(t, review.Set("topic", topicID))
	schemaOK(t, review.Save(ctx))
	id, _ := review.Value("id")
	saved, err := reviewModel.Query(pool).Where("id", id).First(ctx)
	schemaOK(t, err)
	actual := saved.Project()
	delete(actual, "id")
	delete(actual, "topic")
	raw, err := json.Marshal(actual)
	schemaOK(t, err)
	schemaOK(t, json.Unmarshal(raw, &actual))
	if !reflect.DeepEqual(actual, fixture.ExpectedReview) {
		t.Fatalf("review projection differs: %#v", actual)
	}
	link, err := saved.Reference("topic")
	schemaOK(t, err)
	linked, err := link.Load(ctx)
	schemaOK(t, err)
	assertRecordValue(t, linked, "title", fixture.Topic["title"])
	var comment, label string
	schemaOK(t, pool.QueryRowContext(ctx, `SELECT TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='review_topics'`).Scan(&comment))
	if comment != "Categories for today's Notes reviews." {
		t.Fatalf("unexpected table comment %q", comment)
	}
	schemaOK(t, pool.QueryRowContext(ctx, `SELECT JSON_UNQUOTE(JSON_EXTRACT(definition,'$.fields.body.label')) FROM db3_tables WHERE name='note_reviews'`).Scan(&label))
	if label != "Review" {
		t.Fatalf("unexpected code-owned field label %q", label)
	}

	definitions[0].Fields = append(definitions[0].Fields, db.TableFieldDefinition{Name: "reviewer", Type: "text", Required: true})
	changed, err := db.TableSchema(definitions)
	schemaOK(t, err)
	blocked, err := migrations.PlanSchema(snapshot, changed, migrations.SchemaOptions{})
	schemaOK(t, err)
	if _, err := blocked.Statements(); err == nil {
		t.Fatal("the required-field change should be blocked pending a data migration")
	}
	definitions[0].Fields[len(definitions[0].Fields)-1].Required = false
	changed, err = db.TableSchema(definitions)
	schemaOK(t, err)
	next := generateSchemaMigration(t, snapshot, changed, "20261213000001_optional_reviewer")
	schemaOK(t, runSchemaMigration(pool, t, changed, initial, next))
	var reviewer *string
	schemaOK(t, pool.QueryRowContext(ctx, "SELECT reviewer FROM note_reviews WHERE id=?", id).Scan(&reviewer))
	if reviewer != nil {
		t.Fatal("an expanded column changed the prior record")
	}
}
