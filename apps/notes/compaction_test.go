package notes_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/apps/notes"
	"github.com/go-sql-driver/mysql"
)

type notesCompactionFixture struct {
	Model        string
	Threshold    uint32
	WindowTokens uint32
	Note         notes.Note
	First        conversationCase
	Later        conversationCase
	Rotated      conversationCase
	Checkpoint   map[string]any
	Reasoning    map[string]any
	Tool         map[string]any
	Usage        map[string]any
	Context      map[string]ai.ContextState
}

type compactionProvider struct {
	fixture   notesCompactionFixture
	entered   chan struct{}
	release   chan struct{}
	compacted chan struct{}
	resume    chan struct{}
	calls     atomic.Int32
}

// RoundTrip exercises the actual Responses wire builder while the first queued request is active.
func (provider *compactionProvider) RoundTrip(request *http.Request) (*http.Response, error) {
	fixture := provider.fixture
	var body struct {
		Input      []map[string]any
		Model      string
		Store      *bool
		Stream     bool
		Include    []string
		Management []struct {
			Type      string
			Threshold uint32 `json:"compact_threshold"`
		} `json:"context_management"`
	}
	if request.URL.Path != "/v1/responses" || json.NewDecoder(request.Body).Decode(&body) != nil ||
		body.Model != fixture.Model || body.Store == nil || *body.Store || !body.Stream || !reflect.DeepEqual(body.Include, []string{"reasoning.encrypted_content"}) || len(body.Management) != 1 ||
		body.Management[0].Type != "compaction" || body.Management[0].Threshold != fixture.Threshold || len(body.Input) == 0 {
		return nil, errors.New("invalid Responses compaction request")
	}
	encoded, _ := json.Marshal(body.Input)
	wire := string(encoded)
	checkpoint := fixture.Checkpoint["encrypted_content"].(string)
	index := provider.calls.Add(1) - 1
	var reply string
	var usage map[string]any
	switch index {
	case 0:
		if !strings.Contains(wire, fixture.First.Message) || strings.Contains(wire, fixture.Later.Message) ||
			strings.Contains(wire, checkpoint) {
			return nil, errors.New("initial input has the wrong context")
		}
		started := compactionFrame(map[string]any{"type": "response.output_item.added", "item": fixture.Checkpoint})
		terminal := compactionFrame(map[string]any{"type": "response.completed", "response": map[string]any{
			"status": "completed", "usage": fixture.Usage, "output": []any{fixture.Checkpoint, fixture.Reasoning, fixture.Tool},
		}})
		paused := &pausedCompaction{ctx: request.Context(), entered: provider.entered, release: provider.release, remainder: strings.NewReader(terminal)}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}},
			Body: io.NopCloser(io.MultiReader(strings.NewReader(started), paused))}, nil
	case 1, 2:
		if len(body.Input) < 3 || !reflect.DeepEqual(body.Input[0], fixture.Checkpoint) ||
			!reflect.DeepEqual(body.Input[1], fixture.Reasoning) || !reflect.DeepEqual(body.Input[2], fixture.Tool) || strings.Contains(wire, fixture.First.Message) ||
			strings.Count(wire, "function_call_output") != 1 || !strings.Contains(wire, fixture.Note.Body) ||
			strings.Count(wire, checkpoint) != 1 {
			return nil, errors.New("compaction lost its tool exchange or repeated covered history")
		}
		if index == 1 {
			if strings.Contains(wire, fixture.Later.Message) {
				return nil, errors.New("an unprocessed follow-up entered the compacting turn")
			}
			close(provider.compacted)
			select {
			case <-provider.resume:
			case <-request.Context().Done():
				return nil, request.Context().Err()
			}
			reply = fixture.First.Reply
			usage = map[string]any{"input_tokens": fixture.Context["first"].InputTokens}
		} else {
			if strings.Count(wire, fixture.Later.Message) != 1 || !strings.Contains(wire, fixture.First.Reply) {
				return nil, errors.New("the new worker lost the saved answer or queued question")
			}
			reply = fixture.Later.Reply
			usage = map[string]any{"input_tokens": fixture.Context["later"].InputTokens}
		}
	case 3:
		if request.Header.Get("Authorization") != "Bearer context-fixture-rotated" || strings.Contains(wire, checkpoint) ||
			strings.Contains(wire, fixture.Reasoning["encrypted_content"].(string)) ||
			!strings.Contains(wire, fixture.First.Message) || !strings.Contains(wire, fixture.Later.Reply) {
			return nil, errors.New("the rotated account received an old checkpoint or incomplete ordinary history")
		}
		reply = fixture.Rotated.Reply
	default:
		return nil, errors.New("unexpected compaction provider call")
	}
	return documentFixtureResponse(map[string]any{"status": "completed", "usage": usage, "output": []any{map[string]any{
		"type": "message", "role": "assistant", "content": []any{map[string]string{"type": "output_text", "text": reply}},
	}}})
}

// compactionFrame encodes one complete Responses event with no external transport.
func compactionFrame(event map[string]any) string {
	value, err := json.Marshal(event)
	if err != nil {
		panic(err)
	}
	return "data: " + string(value) + "\n\n"
}

type pausedCompaction struct {
	ctx       context.Context
	entered   chan struct{}
	release   <-chan struct{}
	remainder *strings.Reader
}

// Read pauses the terminal frame after the runtime has consumed the first compaction event.
func (response *pausedCompaction) Read(data []byte) (int, error) {
	if response.entered != nil {
		close(response.entered)
		response.entered = nil
	}
	select {
	case <-response.release:
		return response.remainder.Read(data)
	case <-response.ctx.Done():
		return 0, response.ctx.Err()
	}
}

// TestNotesCompaction verifies the provider's private context across a real Notes queue, host replacement and account rotation.
func TestNotesCompaction(t *testing.T) {
	dsn, root := os.Getenv("DB3_TEST_DSN"), os.Getenv("DB3_CONTRACTS_DIR")
	if dsn == "" || root == "" {
		t.Skip("set DB3_TEST_DSN and DB3_CONTRACTS_DIR for durable Notes compaction")
	}
	database, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(database.DBName, "db3_go_test_") {
		t.Fatal("a disposable db3_go_test_ database is required")
	}
	pool, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	var fixture notesCompactionFixture
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "notes-compaction-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	simulated := &compactionProvider{fixture: fixture, entered: make(chan struct{}), release: make(chan struct{}),
		compacted: make(chan struct{}), resume: make(chan struct{})}
	// Recreates the app with the requested synthetic credential and the same persistent queue.
	open := func(key string) *notes.HTTP {
		provider, failure := ai.NewChatProvider("https://models.example.test/v1", key, &http.Client{Transport: simulated})
		if failure != nil {
			t.Fatal(failure)
		}
		window := fixture.WindowTokens
		if key == "context-fixture-rotated" {
			window = 0
		}
		return conversationHost(t, pool, &ai.Agent{Provider: provider, Model: fixture.Model, CompactAfterTokens: fixture.Threshold, ContextWindowTokens: window})
	}
	app := open("context-fixture-original")
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	handler := app.Handler()
	owner := registerAndLogin(t, handler, "compaction-owner@example.test")
	stranger := registerAndLogin(t, handler, "compaction-stranger@example.test")
	note := createConversationNote(t, handler, owner, fixture.Note)
	path := "/api/notes/" + note + "/conversation"
	first := sendQueued(t, handler, path+"/queue", owner, "compact-first", questionJSON("", fixture.First.Message), 202)
	laterPath := path + "/" + first.ConversationID
	// Reads the contract through the ordinary authenticated snapshot route.
	assertContext := func(handler http.Handler, want *ai.ContextState) {
		t.Helper()
		response := send(t, handler, "GET", laterPath, "", owner, 200)
		var snapshot struct {
			Context *ai.ContextState `json:"context"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &snapshot); err != nil || !reflect.DeepEqual(snapshot.Context, want) {
			t.Fatalf("context %s, want %+v (%v)", response.Body.String(), want, err)
		}
	}
	assertContext(handler, nil)
	// Stops the owned worker even when a conformance assertion fails.
	run := func(host *notes.HTTP, accept func(context.Context)) {
		work, stop := context.WithTimeout(t.Context(), 12*time.Second)
		done := make(chan error, 1)
		go func() { done <- host.RunAIWorker(work) }()
		defer func() {
			stop()
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}()
		accept(work)
	}
	var later ai.QueuedTurnReceipt
	run(app, func(ctx context.Context) {
		select {
		case <-simulated.entered:
		case <-ctx.Done():
			t.Fatal("the compacting model call did not start")
		}
		compacting := fixture.Context["compacting"]
		assertContext(handler, &compacting)
		later = sendQueued(t, handler, path+"/queue", owner, "compact-pending", questionJSON(first.ConversationID, fixture.Later.Message), 202)
		// Hold only this fixture delivery so the replacement worker is responsible for it.
		if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET available_at=TIMESTAMPADD(MINUTE,1,UTC_TIMESTAMP(6)) WHERE id=?", later.JobID); err != nil {
			t.Fatal(err)
		}
		close(simulated.release)
		select {
		case <-simulated.compacted:
		case <-ctx.Done():
			t.Fatal("the post-compaction model call did not start")
		}
		compacted := fixture.Context["compacted"]
		assertContext(handler, &compacted)
		close(simulated.resume)
		if completed := waitQueued(t, ctx, handler, laterPath+"/runs/"+first.RequestID, owner); completed.Text == nil || *completed.Text != fixture.First.Reply {
			t.Fatalf("first result = %+v", completed)
		}
	})
	firstContext := fixture.Context["first"]
	assertContext(handler, &firstContext)
	if err := app.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	app = open("context-fixture-original")
	handler = app.Handler()
	assertContext(handler, &firstContext)
	if _, err := pool.ExecContext(t.Context(), "UPDATE db3_go_jobs SET available_at=UTC_TIMESTAMP(6) WHERE id=?", later.JobID); err != nil {
		t.Fatal(err)
	}
	run(app, func(ctx context.Context) {
		if completed := waitQueued(t, ctx, handler, laterPath+"/runs/"+later.RequestID, owner); completed.Text == nil || *completed.Text != fixture.Later.Reply {
			t.Fatalf("replacement result = %+v", completed)
		}
	})
	history := send(t, handler, "GET", laterPath, "", owner, 200).Body.String()
	laterContext := fixture.Context["later"]
	assertContext(handler, &laterContext)
	for _, text := range []string{fixture.First.Message, fixture.First.Reply, fixture.Later.Message, fixture.Later.Reply} {
		if strings.Count(history, text) != 1 {
			t.Fatalf("history lost or repeated %q: %s", text, history)
		}
	}
	if strings.Contains(history, fixture.Checkpoint["encrypted_content"].(string)) ||
		strings.Contains(history, fixture.Reasoning["encrypted_content"].(string)) {
		t.Fatal("the private provider item appeared in the transcript")
	}
	send(t, handler, "GET", laterPath, "", stranger, 404)
	if err := app.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	rotated := open("context-fixture-rotated")
	response := send(t, rotated.Handler(), "POST", path, questionJSON(first.ConversationID, fixture.Rotated.Message), owner, 200)
	if !strings.Contains(response.Body.String(), fixture.Rotated.Reply) || simulated.calls.Load() != 4 {
		t.Fatalf("rotated result = %s after %d provider calls", response.Body.String(), simulated.calls.Load())
	}
	rotatedContext := fixture.Context["rotated"]
	assertContext(rotated.Handler(), &rotatedContext)
}
