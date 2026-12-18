package db_test

import (
	"math"
	"reflect"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
)

// TestNativeVectorQuery verifies the generated index, field-owned binary reads,
// and cosine projection and filtering through normal record entry points.
func TestNativeVectorQuery(t *testing.T) {
	pool := testdb.Open(t, "native_vector")
	ctx := t.Context()
	embedding, err := db.Vector("embedding", db.VectorOptions{Column: "embedding_vec", Dimensions: 3, Required: true})
	schemaOK(t, err)
	optional, err := db.Vector("optional", db.VectorOptions{Dimensions: 3})
	schemaOK(t, err)
	model, err := db.DefineModel(db.ModelOptions{
		Table: "vector_records", Primary: "id",
		Fields: []db.Field{db.ULID("id", "id", true), db.Text("title", db.TextOptions{Required: true}), embedding, optional},
	})
	schemaOK(t, err)
	next, err := db.ModelSnapshot(model)
	schemaOK(t, err)
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	initial := generateSchemaMigration(t, empty, next, "20261212225000_native_vectors")
	schemaOK(t, runSchemaMigration(pool, t, next, initial))

	for index, input := range []any{`[1,0,0]`, []float64{0, 1, 0}} {
		record, err := model.New(pool)
		schemaOK(t, err)
		title := []string{"nearest", "farthest"}[index]
		schemaOK(t, record.Set("title", title))
		schemaOK(t, record.Set("embedding", input))
		schemaOK(t, record.Save(ctx))
	}
	query := model.Query(pool)
	ordinary, err := query.Where("title", "nearest").First(ctx)
	schemaOK(t, err)
	if _, loaded := ordinary.Value("embedding"); loaded {
		t.Fatal("normal reads selected an embedding")
	}
	selected, err := query.Where("title", "nearest").Select("embedding", "optional").First(ctx)
	schemaOK(t, err)
	value, loaded := selected.Value("embedding")
	if !loaded || !reflect.DeepEqual(value, []float32{1, 0, 0}) {
		t.Fatalf("decoded vector = %v", value)
	}
	assertRecordValue(t, selected, "optional", nil)
	if err := selected.Set("embedding", []float32{1, 0}); err == nil {
		t.Fatal("accepted a vector with different dimensions")
	}
	schemaOK(t, selected.Set("embedding", []float32{0.8, 0.6, 0}))
	schemaOK(t, selected.Save(ctx))
	vector := []float32{1, 0, 0}
	cutoff := 0.25
	best := query.WhereVectorSimilarTo("embedding", vector, db.VectorSimilarityOptions{As: "similarity", MaxDistance: &cutoff})
	count, err := best.Count(ctx)
	schemaOK(t, err)
	if count != 1 {
		t.Fatalf("cutoff matched %d rows", count)
	}
	match, err := best.First(ctx)
	schemaOK(t, err)
	assertRecordValue(t, match, "title", "nearest")
	if distance, found := match.VectorDistance("similarity"); !found || math.Abs(distance-0.2) > 0.00001 {
		t.Fatalf("cosine distance = %v, projected = %t", distance, found)
	}
	farthest, err := query.WhereVectorSimilarTo("embedding", vector, db.VectorSimilarityOptions{Order: db.VectorFarthest}).First(ctx)
	schemaOK(t, err)
	assertRecordValue(t, farthest, "title", "farthest")
	if _, err := query.WhereVectorSimilarTo("embedding", vector, db.VectorSimilarityOptions{As: "title"}).All(ctx); err == nil {
		t.Fatal("a computed distance overwrote a model field")
	}
}
