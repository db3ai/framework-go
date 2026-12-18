package notes

import (
	"crypto/sha256"
	"encoding/json"
	"math"
	"net/http"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
)

const searchDimensions = 1536

var noteSearchSchema = migrations.MustDefine("apps/notes/semantic-search", []migrations.Migration{{
	ID: "20261212225000_note_semantic_index", Phase: migrations.Expand, Up: []string{
		`CREATE TABLE IF NOT EXISTS db3_go_note_embeddings (
			note_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
			input_hash BINARY(32) NOT NULL,
			model VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
			embedding VECTOR(1536) NOT NULL,
			VECTOR INDEX note_cosine (embedding) DISTANCE=cosine,
			FOREIGN KEY (note_id) REFERENCES db3_go_notes(id) ON DELETE CASCADE
		) ENGINE=InnoDB`,
		`CREATE OR REPLACE SQL SECURITY INVOKER VIEW db3_go_note_search AS
			SELECT note.id, note.owner_id, note.title, entry.model, entry.embedding
			FROM db3_go_notes AS note JOIN db3_go_note_embeddings AS entry ON entry.note_id=note.id
			WHERE entry.input_hash=UNHEX(SHA2(CONCAT(note.title,CHAR(10,10),note.body),256))`,
	},
}}, migrations.RequireTable("db3_go_note_embeddings", "note_id input_hash model embedding"))

var noteSearchModel = defineNoteSearchModel()

// defineNoteSearchModel binds the current-note view to the standard native vector query API.
func defineNoteSearchModel() *db.Model {
	embedding, err := db.Vector("embedding", db.VectorOptions{Dimensions: searchDimensions, Required: true, Hidden: true, Unindexed: true})
	if err != nil {
		panic(err)
	}
	model, err := db.DefineModel(db.ModelOptions{
		Table: "db3_go_note_search", Primary: "id",
		Fields: []db.Field{
			db.ULID("id", "id", false),
			db.Text("owner", db.TextOptions{Column: "owner_id", Required: true}),
			db.Text("title", db.TextOptions{Required: true}),
			db.Text("model", db.TextOptions{Required: true}),
			embedding,
		},
	})
	if err != nil {
		panic(err)
	}
	return model
}

type noteSearchInput struct {
	note   string
	text   string
	model  string
	vector []float32
}

// noteSearchInput authorizes a retained whole-note receipt and normalizes its indexed vector.
func (app *HTTP) noteSearchInput(w http.ResponseWriter, request *http.Request, user auth.User, receipt string) (noteSearchInput, bool) {
	if !db.ValidID(receipt) {
		writeError(w, http.StatusBadRequest, "Invalid embedding request identity.")
		return noteSearchInput{}, false
	}
	note, err := app.notes.Find(request.Context(), user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return noteSearchInput{}, false
	}
	if app.generation == nil || app.generation.embeddingModel == "" {
		writeError(w, http.StatusServiceUnavailable, "Note embeddings are not configured.")
		return noteSearchInput{}, false
	}
	input := app.generation.embeddingInput(note)
	result, err := app.generation.service.RetainedEmbedding(request.Context(), receipt, input, user.ID, note.ID)
	if err != nil {
		reportGeneration(w, err)
		return noteSearchInput{}, false
	}
	vector := searchVector(result.Vector)
	if vector == nil {
		writeError(w, http.StatusUnprocessableEntity, "Search needs a nonzero 1536-component embedding.")
		return noteSearchInput{}, false
	}
	return noteSearchInput{note: note.ID, text: input.Text, model: input.Model, vector: vector}, true
}

// searchVector validates a provider vector against native Notes storage.
func searchVector(input []float64) []float32 {
	if len(input) != searchDimensions {
		return nil
	}
	vector := make([]float32, len(input))
	nonzero := false
	for index, value := range input {
		component := float32(value)
		if math.IsNaN(float64(component)) || math.IsInf(float64(component), 0) {
			return nil
		}
		vector[index] = component
		nonzero = nonzero || component != 0
	}
	if !nonzero {
		return nil
	}
	return vector
}

// indexEmbedding writes the receipt only while the same owner and source text still match.
func (app *HTTP) indexEmbedding(w http.ResponseWriter, request *http.Request, user auth.User) {
	var choice struct {
		RequestID string `json:"requestId"`
	}
	if !decode(w, request, &choice) {
		return
	}
	input, ok := app.noteSearchInput(w, request, user, choice.RequestID)
	if !ok {
		return
	}
	hash := sha256.Sum256([]byte(input.text))
	vector, _ := json.Marshal(input.vector)
	_, err := app.pool.ExecContext(request.Context(), `INSERT INTO db3_go_note_embeddings (note_id,input_hash,model,embedding)
		SELECT id,?,?,VEC_FromText(?) FROM db3_go_notes
		WHERE id=? AND owner_id=? AND UNHEX(SHA2(CONCAT(title,CHAR(10,10),body),256))=?
		ON DUPLICATE KEY UPDATE input_hash=VALUES(input_hash),model=VALUES(model),embedding=VALUES(embedding)`,
		hash[:], input.model, string(vector), input.note, user.ID, hash[:])
	if err != nil {
		report(w, err)
		return
	}
	w.Header().Set("Cache-Control", "private, no-store")
	w.WriteHeader(http.StatusNoContent)
}

// relatedNotes returns bounded current embeddings from this owner's notes and selected model.
func (app *HTTP) relatedNotes(w http.ResponseWriter, request *http.Request, user auth.User) {
	var choice struct {
		RequestID   string   `json:"requestId"`
		Limit       *int     `json:"limit"`
		MaxDistance *float64 `json:"maxDistance"`
	}
	if !decode(w, request, &choice) {
		return
	}
	limit := 10
	if choice.Limit != nil {
		limit = *choice.Limit
	}
	if limit < 1 || limit > 20 || choice.MaxDistance != nil && (*choice.MaxDistance < 0 || *choice.MaxDistance > 2) {
		writeError(w, http.StatusBadRequest, "Invalid related-note search options.")
		return
	}
	input, ok := app.noteSearchInput(w, request, user, choice.RequestID)
	if !ok {
		return
	}
	records, err := noteSearchModel.Query(app.pool).Where("owner", user.ID).Where("model", input.model).WhereNot("id", input.note).
		WhereVectorSimilarTo("embedding", input.vector, db.VectorSimilarityOptions{MaxDistance: choice.MaxDistance}).
		OrderBy("id", false).Limit(limit).Select("id", "title").All(request.Context())
	if err != nil {
		report(w, err)
		return
	}
	notes := make([]map[string]any, 0, len(records))
	for _, record := range records {
		note, _ := record.Value("id")
		title, _ := record.Value("title")
		distance, valid := record.VectorDistance("distance")
		if valid {
			notes = append(notes, map[string]any{"id": note, "title": title, "distance": distance})
		}
	}
	reply(w, http.StatusOK, map[string]any{"notes": notes})
}
