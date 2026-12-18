package notes_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/storage"
	"github.com/go-sql-driver/mysql"
)

type documentConversations struct {
	Note                            notes.Note
	First, Queued, Rotated, Removed conversationCase
	File                            struct{ Name, MimeType, Contents string }
	Image                           noteImageFixture
	RowRead                         struct {
		Input map[string]any
		Want  json.RawMessage
	}
}

type notesDocumentProvider struct {
	fixture              documentConversations
	uploads              [2]atomic.Int32
	models               atomic.Int32
	document, unattached string
}

// RoundTrip simulates a provider at the real multipart and model HTTP boundaries.
func (provider *notesDocumentProvider) RoundTrip(request *http.Request) (*http.Response, error) {
	key := strings.TrimPrefix(request.Header.Get("Authorization"), "Bearer ")
	var account int
	switch key {
	case "fixture-first":
	case "fixture-rotated":
		account = 1
	default:
		return nil, errors.New("unknown synthetic provider key")
	}
	receipt := "file-" + key
	if request.URL.Path == "/v1/files" {
		if err := provider.verifyUpload(request); err != nil {
			return nil, err
		}
		provider.uploads[account].Add(1)
		return documentFixtureResponse(map[string]string{"id": receipt})
	}
	var payload struct {
		Input []struct {
			Role    string
			Content json.RawMessage
			Type    string
			CallID  string `json:"call_id"`
			Output  string
		}
		Messages []struct {
			Role    string
			Content json.RawMessage
		}
		Tools []struct{ Name string }
	}
	raw, err := io.ReadAll(io.LimitReader(request.Body, 1<<20))
	if err != nil || json.Unmarshal(raw, &payload) != nil {
		return nil, errors.New("unexpected model input")
	}
	exchanges := [...]conversationCase{provider.fixture.First, provider.fixture.Queued, provider.fixture.Queued, provider.fixture.Rotated, provider.fixture.Removed}
	index := int(provider.models.Add(1)) - 1
	if index >= len(exchanges) || (index < 3) != (account == 0) {
		return nil, errors.New("unexpected model account or turn")
	}
	wire := string(raw)
	exchange := exchanges[index]
	if index == 4 {
		if request.URL.Path != "/v1/chat/completions" || len(payload.Messages) == 0 ||
			strings.Contains(wire, "file-fixture-") || !strings.Contains(wire, "can no longer be shown") ||
			!strings.Contains(string(payload.Messages[len(payload.Messages)-1].Content), exchange.Message) {
			return nil, errors.New("the deleted document still reached the model")
		}
		return documentFixtureResponse(map[string]any{"choices": []any{map[string]any{"message": map[string]string{"role": "assistant", "content": exchange.Reply}}}})
	}
	var lastUser json.RawMessage
	for _, item := range payload.Input {
		if item.Role == "user" {
			lastUser = item.Content
		}
	}
	if request.URL.Path != "/v1/responses" || len(payload.Input) == 0 ||
		!strings.Contains(string(lastUser), exchange.Message) ||
		!strings.Contains(wire, `"file_id":"`+receipt+`"`) || strings.Contains(wire, "file_data") ||
		strings.Count(wire, "file-fixture-") != 1 ||
		strings.Index(wire, `"type":"input_image"`) <= strings.Index(wire, `"type":"input_file"`) {
		return nil, errors.New("model did not receive the current account's file receipt")
	}
	if index == 1 {
		advertised := false
		for _, tool := range payload.Tools {
			advertised = advertised || tool.Name == "read_attached_rows"
		}
		if !advertised || !strings.Contains(wire, "Call read_attached_rows") {
			return nil, errors.New("provider was not offered the spreadsheet row tool")
		}
		return provider.rowCalls()
	}
	if index == 2 {
		results := map[string]json.RawMessage{}
		for _, item := range payload.Input {
			if item.Type == "function_call_output" {
				results[item.CallID] = json.RawMessage(item.Output)
			}
		}
		if err := provider.verifyRows(results); err != nil {
			return nil, err
		}
	}
	return documentFixtureResponse(map[string]any{
		"status": "completed", "model": "test-model", "output": []any{
			map[string]any{"type": "message", "role": "assistant", "content": []any{map[string]string{"type": "output_text", "text": exchange.Reply}}},
		},
	})
}

// rowCalls asks for both the attached file and a different file in the same authorized note.
func (provider *notesDocumentProvider) rowCalls() (*http.Response, error) {
	var calls []map[string]string
	for key, id := range map[string]string{"attached-rows": provider.document, "unattached-rows": provider.unattached} {
		input := make(map[string]any, len(provider.fixture.RowRead.Input)+1)
		for field, value := range provider.fixture.RowRead.Input {
			input[field] = value
		}
		input["file"] = id
		arguments, err := json.Marshal(input)
		if err != nil {
			return nil, err
		}
		calls = append(calls, map[string]string{"type": "function_call", "call_id": key, "name": "read_attached_rows", "arguments": string(arguments)})
	}
	return documentFixtureResponse(map[string]any{"status": "completed", "model": "test-model", "output": calls})
}

// verifyRows checks the exact page and ensures that merely belonging to the note grants no model access.
func (provider *notesDocumentProvider) verifyRows(results map[string]json.RawMessage) error {
	var wanted, received any
	if json.Unmarshal(provider.fixture.RowRead.Want, &wanted) != nil ||
		json.Unmarshal(results["attached-rows"], &received) != nil || !reflect.DeepEqual(wanted, received) {
		return errors.New("unexpected attached spreadsheet page: " + string(results["attached-rows"]))
	}
	var denied struct{ Error string }
	if json.Unmarshal(results["unattached-rows"], &denied) != nil || denied.Error != "No file with that id is attached to this conversation." {
		return errors.New("model attempted to read an unattached file")
	}
	return nil
}

// verifyUpload checks all multipart parts and reads the test bytes without accessing a real provider.
func (provider *notesDocumentProvider) verifyUpload(request *http.Request) error {
	reader, err := request.MultipartReader()
	if err != nil {
		return err
	}
	purpose, err := reader.NextPart()
	if err != nil {
		return err
	}
	value, err := io.ReadAll(io.LimitReader(purpose, 32))
	if err != nil || purpose.FormName() != "purpose" || string(value) != "user_data" {
		return errors.New("expected user-data upload purpose")
	}
	if err := purpose.Close(); err != nil {
		return err
	}
	file, err := reader.NextPart()
	if err != nil {
		return err
	}
	defer file.Close()
	content, err := io.ReadAll(io.LimitReader(file, 1<<20))
	if err != nil || file.FormName() != "file" || file.FileName() != provider.fixture.File.Name ||
		file.Header.Get("Content-Type") != provider.fixture.File.MimeType || string(content) != provider.fixture.File.Contents {
		return errors.New("provider upload did not receive the exact managed document")
	}
	return nil
}

// documentFixtureResponse returns a small successful API result from the simulated provider.
func documentFixtureResponse(value any) (*http.Response, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return &http.Response{
		StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}},
		Body: io.NopCloser(strings.NewReader(string(data))),
	}, nil
}

// TestNotesDocuments proves durable account-local document reuse through the normal app routes and worker.
func TestNotesDocuments(t *testing.T) {
	dsn, root := os.Getenv("DB3_TEST_DSN"), os.Getenv("DB3_CONTRACTS_DIR")
	if dsn == "" || root == "" {
		t.Skip("set DB3_TEST_DSN and DB3_CONTRACTS_DIR for durable Notes documents")
	}
	connection, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(connection.DBName, "db3_go_test_") {
		t.Fatal("a disposable db3_go_test_ database is required")
	}
	pool, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "notes-documents-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture documentConversations
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	disk, err := storage.OpenLocal(t.TempDir(), notes.MaxAttachmentBytes)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	simulated := &notesDocumentProvider{fixture: fixture}
	// Every host uses a new provider instance over the same storage and the supplied synthetic key.
	open := func(key string) *notes.HTTP {
		provider, failure := ai.NewChatProvider("https://models.example.test/v1", key, &http.Client{Transport: simulated})
		if failure != nil {
			t.Fatal(failure)
		}
		return conversationHost(t, pool, &ai.Agent{Provider: provider, Model: "test-model"}, disk)
	}
	app := open("fixture-first")
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	handler := app.Handler()
	owner := registerAndLogin(t, handler, "documents-owner@example.test")
	noteID := createConversationNote(t, handler, owner, fixture.Note)
	otherID := createConversationNote(t, handler, owner, notes.Note{Title: "Another note", Body: "Separate source."})
	path := "/api/notes/" + noteID + "/conversation"
	// A declared document is adopted through the actual bounded request body parser.
	upload := func(note, mediaType string, want int) string {
		destination := "/api/notes/" + note + "/attachments"
		request := httptest.NewRequest(http.MethodPost, destination, strings.NewReader(fixture.File.Contents))
		request.Header.Set("Origin", "https://notes.example.test")
		request.Header.Set("Content-Type", mediaType)
		request.Header.Set("X-Filename", fixture.File.Name)
		request.AddCookie(owner)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != want {
			t.Fatalf("upload %s = %d, want %d (%s)", mediaType, response.Code, want, response.Body.String())
		}
		if want != 201 {
			return ""
		}
		var result struct{ Attachment struct{ ID string } }
		if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil || !db.ValidID(result.Attachment.ID) {
			t.Fatalf("upload response = %s (%v)", response.Body.String(), err)
		}
		return result.Attachment.ID
	}
	fileID := upload(noteID, fixture.File.MimeType, 201)
	simulated.document = fileID
	simulated.unattached = upload(noteID, fixture.File.MimeType, 201)
	imageID := uploadNoteImage(t, handler, owner, noteID, fixture.Image)
	otherFile := upload(otherID, fixture.File.MimeType, 201)
	upload(noteID, "application/pdf", 400)
	send(t, handler, "POST", path, questionJSON("", fixture.First.Message, otherFile), owner, 404)
	if simulated.models.Load() != 0 || simulated.uploads[0].Load() != 0 {
		t.Fatal("a foreign document reached the provider")
	}
	first := send(t, handler, "POST", path, questionJSON("", fixture.First.Message, fileID, imageID), owner, 200)
	var answer struct{ ConversationID, Text string }
	if err := json.Unmarshal(first.Body.Bytes(), &answer); err != nil || !db.ValidID(answer.ConversationID) || answer.Text != fixture.First.Reply {
		t.Fatalf("document answer = %s (%v)", first.Body.String(), err)
	}
	id := answer.ConversationID
	conversation := path + "/" + id
	if err := app.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	app = open("fixture-first")
	handler = app.Handler()
	queued := sendQueued(t, handler, path+"/queue", owner, "doc-restart", questionJSON(id, fixture.Queued.Message), 202)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	worker := make(chan error, 1)
	go func(workerApp *notes.HTTP) { worker <- workerApp.RunAIWorker(ctx) }(app)
	// Stop the owned worker after reading its terminal receipt, including on assertion failure.
	func() {
		defer func() {
			cancel()
			if failure := <-worker; failure != nil {
				t.Error(failure)
			}
		}()
		settled := waitQueued(t, ctx, handler, conversation+"/runs/"+queued.RequestID, owner)
		if settled.Text == nil || *settled.Text != fixture.Queued.Reply || simulated.uploads[0].Load() != 1 {
			t.Fatalf("queued document = %+v with %d uploads", settled, simulated.uploads[0].Load())
		}
	}()
	if err := app.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	handler = open("fixture-rotated").Handler()
	rotated := send(t, handler, "POST", path, questionJSON(id, fixture.Rotated.Message), owner, 200)
	if err := json.Unmarshal(rotated.Body.Bytes(), &answer); err != nil || answer.Text != fixture.Rotated.Reply {
		t.Fatalf("rotated provider result = %s (%v)", rotated.Body.String(), err)
	}
	var receipts int
	if err := pool.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM db3_go_media_provider_files WHERE file_id=?", fileID).Scan(&receipts); err != nil || receipts != 2 {
		t.Fatalf("stored provider receipts = %d (%v)", receipts, err)
	}
	send(t, handler, "DELETE", "/api/notes/"+noteID+"/attachments/"+fileID, "", owner, 204)
	removed := send(t, handler, "POST", path, questionJSON(id, fixture.Removed.Message), owner, 200)
	if err := json.Unmarshal(removed.Body.Bytes(), &answer); err != nil || answer.Text != fixture.Removed.Reply {
		t.Fatalf("missing document result = %s (%v)", removed.Body.String(), err)
	}
	history := send(t, handler, "GET", conversation, "", owner, 200)
	if !strings.Contains(history.Body.String(), fileID) || strings.Contains(history.Body.String(), "file-fixture-") ||
		simulated.uploads[1].Load() != 1 || simulated.models.Load() != 5 {
		t.Fatalf("unexpected history or calls: %s", history.Body.String())
	}
}
