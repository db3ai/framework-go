package notes_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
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

type conversationCase struct {
	Message string
	Reply   string
}

type noteConversations struct {
	Note      notes.Note
	OtherNote notes.Note
	First     conversationCase
	Failure   conversationCase
	Followup  conversationCase
	Usage     conversationUsage
	Queued    struct{ First, Followup conversationCase }
	Stop      struct {
		Active, Pending, LateReply string
		Resume                     conversationCase
	}
	Steering steeringCase
}

type conversationUsage struct {
	Model                             string
	Price                             ai.TextPrice
	Tokens                            ai.TokenUsage
	Empty, Failed, One, Two, Unpriced ai.RunUsage
}

// observed prices only the provider calls selected by the shared scenario.
func (fixture conversationUsage) observed(priced bool) *ai.TokenUsage {
	usage := fixture.Tokens
	if priced {
		usage.CostUSD = fixture.Price.Estimate(usage)
	}
	return &usage
}

type steeringCase struct {
	Prompt, Inline, Late, Answer, FollowupReply string
	Image, LateImage                            noteImageFixture
}

type noteImageFixture struct {
	Name, MimeType string
	Bytes          []byte
}

type noteProvider struct {
	fixture noteConversations
	calls   int
}

// Complete uses the real provider request and checks the earlier successful
// answer and the failed turn before returning the follow-up reply.
func (provider *noteProvider) Complete(_ context.Context, request ai.Request) (ai.Message, error) {
	provider.calls++
	fixture := provider.fixture
	if !strings.Contains(request.Messages[0].Text, fixture.Note.Title) || !strings.Contains(request.Messages[0].Text, fixture.Note.Body) {
		return ai.Message{}, errors.New("missing private note context")
	}
	switch request.Messages[len(request.Messages)-1].Text {
	case fixture.First.Message:
		if !hasModelImage(request.Messages[len(request.Messages)-1]) {
			return ai.Message{}, errors.New("direct turn did not receive the saved image")
		}
		return ai.Message{Role: "assistant", Text: fixture.First.Reply, Usage: fixture.Usage.observed(true)}, nil
	case fixture.Failure.Message:
		return ai.Message{}, errors.New("simulated provider refusal")
	case fixture.Followup.Message:
		var prior, failed, restoredImage bool
		for _, message := range request.Messages {
			prior = prior || message.Role == "assistant" && message.Text == fixture.First.Reply
			failed = failed || message.Role == "user" && message.Text == fixture.Failure.Message
			restoredImage = restoredImage || message.Text == fixture.First.Message && hasModelImage(message)
		}
		if prior && failed && restoredImage {
			return ai.Message{Role: "assistant", Text: fixture.Followup.Reply, Usage: fixture.Usage.observed(false)}, nil
		}
	}
	return ai.Message{}, errors.New("missing resumed conversation history")
}

// TestNotesConversations proves the shared owner, history and restart contract
// through normal routes backed by a disposable database.
func TestNotesConversations(t *testing.T) {
	dsn, root := os.Getenv("DB3_TEST_DSN"), os.Getenv("DB3_CONTRACTS_DIR")
	if dsn == "" || root == "" {
		t.Skip("set DB3_TEST_DSN and DB3_CONTRACTS_DIR for durable Notes conversations")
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
	var fixture noteConversations
	source, err := os.ReadFile(filepath.Join(root, "fixtures", "notes-conversations.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(source, &fixture); err != nil {
		t.Fatal(err)
	}
	provider := &noteProvider{fixture: fixture}
	agent := &ai.Agent{Provider: provider, Model: fixture.Usage.Model}
	disk, err := storage.OpenLocal(t.TempDir(), notes.MaxAttachmentBytes)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	app := conversationHost(t, pool, agent, disk)
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	handler := app.Handler()
	owner := registerAndLogin(t, handler, "conversation-owner@example.test")
	stranger := registerAndLogin(t, handler, "conversation-stranger@example.test")
	note := createConversationNote(t, handler, owner, fixture.Note)
	other := createConversationNote(t, handler, owner, fixture.OtherNote)
	path := "/api/notes/" + note + "/conversation"
	otherPath := "/api/notes/" + other + "/conversation"
	image := uploadNoteImage(t, handler, owner, note, fixture.Steering.Image)
	first := send(t, handler, "POST", path, questionJSON("", fixture.First.Message, image), owner, 200)
	var result struct{ ConversationID, RequestID, Text string }
	if err := json.Unmarshal(first.Body.Bytes(), &result); err != nil || !db.ValidID(result.ConversationID) ||
		!db.ValidID(result.RequestID) || result.Text != fixture.First.Reply {
		t.Fatalf("initial turn = %+v (%v)", result, err)
	}
	var status string
	if err := pool.QueryRowContext(t.Context(), "SELECT status FROM db3_go_ai_requests WHERE id=? AND conversation_id=?",
		result.RequestID, result.ConversationID).Scan(&status); err != nil || status != "completed" {
		t.Fatalf("accepted turn = %q (%v)", status, err)
	}
	history := path + "/" + result.ConversationID
	checkUsage(t, handler, history, owner, result.RequestID, fixture.Usage.One)
	usagePath := history + "/runs/" + result.RequestID + "/usage"
	send(t, handler, "GET", usagePath, "", nil, 401)
	send(t, handler, "GET", usagePath, "", stranger, 404)
	send(t, handler, "GET", otherPath+"/"+result.ConversationID+"/runs/"+result.RequestID+"/usage", "", owner, 404)
	failure := questionJSON(result.ConversationID, fixture.Failure.Message)
	send(t, handler, "GET", history, "", nil, 401)
	send(t, handler, "GET", history, "", stranger, 404)
	send(t, handler, "GET", otherPath+"/"+result.ConversationID, "", owner, 404)
	send(t, handler, "POST", otherPath, failure, owner, 404)
	send(t, handler, "POST", path, failure, stranger, 404)
	if provider.calls != 1 {
		t.Fatal("a refused request reached the provider")
	}
	send(t, handler, "POST", path, failure, owner, 502)
	var failed string
	if err := pool.QueryRowContext(t.Context(), "SELECT id FROM db3_go_ai_requests WHERE conversation_id=? AND status='failed'",
		result.ConversationID).Scan(&failed); err != nil {
		t.Fatalf("failed request = %q (%v)", failed, err)
	}
	checkUsage(t, handler, history, owner, failed, fixture.Usage.Failed)
	if err := app.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	handler = conversationHost(t, pool, agent, disk).Handler()
	checkUsage(t, handler, history, owner, result.RequestID, fixture.Usage.One)
	resumed := send(t, handler, "POST", path, questionJSON(result.ConversationID, fixture.Followup.Message), owner, 200)
	var next struct{ ConversationID, RequestID, Text string }
	if err := json.Unmarshal(resumed.Body.Bytes(), &next); err != nil ||
		next.ConversationID != result.ConversationID || !db.ValidID(next.RequestID) ||
		next.RequestID == result.RequestID || next.Text != fixture.Followup.Reply {
		t.Fatalf("resumed turn = %+v (%v)", next, err)
	}
	checkUsage(t, handler, history, owner, next.RequestID, fixture.Usage.Unpriced)
	type message struct {
		Role, Text string
		Files      []string
	}
	var payload struct {
		ConversationID string
		Messages       []message
	}
	response := send(t, handler, "GET", history, "", owner, 200)
	expected := []message{
		{"user", fixture.First.Message, []string{image}}, {"assistant", fixture.First.Reply, nil},
		{"user", fixture.Failure.Message, nil}, {"user", fixture.Followup.Message, nil}, {"assistant", fixture.Followup.Reply, nil},
	}
	if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil ||
		payload.ConversationID != result.ConversationID || !reflect.DeepEqual(payload.Messages, expected) || provider.calls != 3 {
		t.Fatalf("conversation history = %+v (%v)", payload, err)
	}
	t.Run("queued acceptance, restart and FIFO", func(t *testing.T) {
		verifyQueuedNotes(t, pool, owner, stranger, note, other, fixture)
	})
	t.Run("stop active and pending turns", func(t *testing.T) {
		verifyStoppedNotes(t, pool, owner, stranger, note, other, fixture)
	})
	t.Run("steer a running conversation", func(t *testing.T) {
		verifySteeredNotes(t, pool, disk, owner, stranger, note, other, fixture)
	})
}

// checkUsage compares the complete private accounting response with the language-neutral case.
func checkUsage(t *testing.T, handler http.Handler, conversation string, owner *http.Cookie, requestID string, expected ai.RunUsage) {
	t.Helper()
	response := send(t, handler, "GET", conversation+"/runs/"+requestID+"/usage", "", owner, 200)
	var actual ai.RunUsage
	expected.RequestID = requestID
	if err := json.Unmarshal(response.Body.Bytes(), &actual); err != nil || !reflect.DeepEqual(actual, expected) {
		t.Fatalf("usage = %s, expected %+v (%v)", response.Body, expected, err)
	}
}

type queuedNoteProvider struct {
	fixture noteConversations
	calls   atomic.Int32
	started chan struct{}
	stopped chan struct{}
}

// Complete checks a fresh note source and distinguishes prior from future turns.
func (provider *queuedNoteProvider) Complete(ctx context.Context, request ai.Request) (ai.Message, error) {
	provider.calls.Add(1)
	fixture := provider.fixture
	if !strings.Contains(request.Messages[0].Text, fixture.Note.Body) {
		return ai.Message{}, errors.New("queued note source is missing")
	}
	var firstAnswered, laterPrompt bool
	for _, message := range request.Messages {
		firstAnswered = firstAnswered || message.Role == "assistant" && message.Text == fixture.Queued.First.Reply
		laterPrompt = laterPrompt || message.Role == "user" && message.Text == fixture.Queued.Followup.Message
	}
	switch request.Messages[len(request.Messages)-1].Text {
	case fixture.Queued.First.Message:
		if !laterPrompt {
			return ai.Message{Role: "assistant", Text: fixture.Queued.First.Reply}, nil
		}
	case fixture.Queued.Followup.Message:
		if firstAnswered {
			return ai.Message{Role: "assistant", Text: fixture.Queued.Followup.Reply}, nil
		}
	case fixture.Stop.Active:
		close(provider.started)
		<-ctx.Done()
		if errors.Is(context.Cause(ctx), ai.ErrConversationStopped) {
			close(provider.stopped)
		}
		return ai.Message{Role: "assistant", Text: fixture.Stop.LateReply}, nil
	case fixture.Stop.Resume.Message:
		for _, message := range request.Messages {
			if message.Text == fixture.Stop.LateReply {
				return ai.Message{}, errors.New("a late reply entered history")
			}
		}
		return ai.Message{Role: "assistant", Text: fixture.Stop.Resume.Reply}, nil
	}
	return ai.Message{}, errors.New("wrong history at queued provider call")
}

// verifyQueuedNotes accepts both turns, replaces the producer host, and uses the installed worker.
func verifyQueuedNotes(t *testing.T, pool *sql.DB, owner, stranger *http.Cookie, note, other string, fixture noteConversations) {
	t.Helper()
	provider := &queuedNoteProvider{fixture: fixture}
	agent := &ai.Agent{Provider: provider, Model: "fixture"}
	producer := conversationHost(t, pool, agent)
	handler := producer.Handler()
	prefix := "/api/notes/" + note + "/conversation"
	firstQuestion := questionJSON("", fixture.Queued.First.Message)
	first := sendQueued(t, handler, prefix+"/queue", owner, "notes-first", firstQuestion, 202)
	repeated := sendQueued(t, handler, prefix+"/queue", owner, "notes-first", firstQuestion, 202)
	if first != repeated {
		t.Fatalf("repeat = %+v, want %+v", repeated, first)
	}
	sendQueued(t, handler, prefix+"/queue", owner, "notes-first", questionJSON("", fixture.Queued.Followup.Message), 409)
	follow := sendQueued(t, handler, prefix+"/queue", owner, "notes-followup", questionJSON(first.ConversationID, fixture.Queued.Followup.Message), 202)
	if follow.ConversationID != first.ConversationID || follow.JobID == first.JobID || follow.RequestID == first.RequestID {
		t.Fatalf("bad follower receipt: %+v then %+v", first, follow)
	}
	statusPath := func(receipt ai.QueuedTurnReceipt) string {
		return prefix + "/" + receipt.ConversationID + "/runs/" + receipt.RequestID
	}
	status := readQueued(t, handler, statusPath(first), owner)
	if status.Status != "queued" || status.Text != nil || provider.calls.Load() != 0 {
		t.Fatalf("acceptance ran the provider: %+v", status)
	}
	send(t, handler, "GET", statusPath(first), "", stranger, 404)
	checkUsage(t, handler, prefix+"/"+first.ConversationID, owner, first.RequestID, fixture.Usage.Empty)
	send(t, handler, "GET", "/api/notes/"+other+"/conversation/"+first.ConversationID+"/runs/"+first.RequestID, "", owner, 404)
	if err := producer.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	worker := conversationHost(t, pool, agent)
	workerHandler := worker.Handler()
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	finished := make(chan error, 1)
	go func() { finished <- worker.RunAIWorker(ctx) }()
	defer func() {
		stop()
		if err := <-finished; err != nil {
			t.Errorf("Notes worker: %v", err)
		}
	}()
	last := waitQueued(t, ctx, workerHandler, statusPath(follow), owner)
	head := readQueued(t, workerHandler, statusPath(first), owner)
	if head.Text == nil || *head.Text != fixture.Queued.First.Reply || last.Text == nil ||
		*last.Text != fixture.Queued.Followup.Reply || provider.calls.Load() != 2 {
		t.Fatalf("FIFO replies = %+v, %+v", head, last)
	}
}

// verifyStoppedNotes cancels an actual running provider and its persisted follower.
func verifyStoppedNotes(t *testing.T, pool *sql.DB, owner, stranger *http.Cookie, note, other string, fixture noteConversations) {
	t.Helper()
	provider := &queuedNoteProvider{fixture: fixture, started: make(chan struct{}), stopped: make(chan struct{})}
	app := conversationHost(t, pool, &ai.Agent{Provider: provider, Model: "fixture"})
	handler := app.Handler()
	prefix := "/api/notes/" + note + "/conversation"
	firstQuestion := questionJSON("", fixture.Stop.Active)
	active := sendQueued(t, handler, prefix+"/queue", owner, "stop-first", firstQuestion, 202)
	pending := sendQueued(t, handler, prefix+"/queue", owner, "stop-followup", questionJSON(active.ConversationID, fixture.Stop.Pending), 202)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	worker := make(chan error, 1)
	go func() { worker <- app.RunAIWorker(ctx) }()
	defer func() {
		cancel()
		if err := <-worker; err != nil {
			t.Errorf("Notes worker: %v", err)
		}
	}()
	select {
	case <-provider.started:
	case <-ctx.Done():
		t.Fatal("provider did not start")
	}
	stop := prefix + "/" + active.ConversationID + "/stop"
	send(t, handler, "POST", stop, "", stranger, 404)
	send(t, handler, "POST", "/api/notes/"+other+"/conversation/"+active.ConversationID+"/stop", "", owner, 404)
	for range 2 {
		response := send(t, handler, "POST", stop, "", owner, 204)
		if response.Body.Len() != 0 {
			t.Fatalf("unexpected stop response: %s", response.Body.String())
		}
	}
	select {
	case <-provider.stopped:
	case <-ctx.Done():
		t.Fatal("provider did not receive the stop signal")
	}
	statePath := func(receipt ai.QueuedTurnReceipt) string {
		return prefix + "/" + receipt.ConversationID + "/runs/" + receipt.RequestID
	}
	for _, receipt := range []ai.QueuedTurnReceipt{active, pending} {
		run := readQueued(t, handler, statePath(receipt), owner)
		if run.Status != "cancelled" || run.Text != nil {
			t.Fatalf("cancelled run = %+v", run)
		}
	}
	if repeated := sendQueued(t, handler, prefix+"/queue", owner, "stop-first", firstQuestion, 202); repeated != active {
		t.Fatalf("retry received %+v, want %+v", repeated, active)
	}
	fresh := sendQueued(t, handler, prefix+"/queue", owner, "stop-resume", questionJSON(active.ConversationID, fixture.Stop.Resume.Message), 202)
	run := waitQueued(t, ctx, handler, statePath(fresh), owner)
	if run.Text == nil || *run.Text != fixture.Stop.Resume.Reply || provider.calls.Load() != 2 {
		t.Fatalf("fresh turn = %+v, provider calls %d", run, provider.calls.Load())
	}
	var history struct{ Messages []struct{ Role, Text string } }
	response := send(t, handler, "GET", prefix+"/"+active.ConversationID, "", owner, 200)
	if err := json.Unmarshal(response.Body.Bytes(), &history); err != nil {
		t.Fatal(err)
	}
	expected := []struct{ Role, Text string }{
		{"user", fixture.Stop.Active}, {"user", fixture.Stop.Pending}, {"user", fixture.Stop.Resume.Message}, {"assistant", fixture.Stop.Resume.Reply},
	}
	if !reflect.DeepEqual(history.Messages, expected) {
		t.Fatalf("stopped conversation history = %+v", history.Messages)
	}
}

type steeringProvider struct {
	fixture                    noteConversations
	calls                      atomic.Int32
	tool, answer               chan struct{}
	releaseTool, releaseAnswer chan struct{}
}

// Complete checks tool output, live steering and late follow-up in the model's actual input.
func (provider *steeringProvider) Complete(ctx context.Context, request ai.Request) (ai.Message, error) {
	data := provider.fixture.Steering
	last := request.Messages[len(request.Messages)-1]
	if !hasModelImage(last) {
		return ai.Message{}, errors.New("the steering scenario did not receive the saved image")
	}
	switch provider.calls.Add(1) {
	case 1:
		if last.Role != "user" || last.Text != data.Prompt {
			break
		}
		close(provider.tool)
		select {
		case <-ctx.Done():
			return ai.Message{}, ctx.Err()
		case <-provider.releaseTool:
			return ai.Message{Role: "assistant", Usage: provider.fixture.Usage.observed(true), Calls: []ai.ToolCall{{
				ID: "read-note", Name: "read_saved_note", Argument: json.RawMessage(`{}`),
			}}}, nil
		}
	case 2:
		if last.Role != "user" || last.Text != data.Inline || len(request.Messages) < 2 {
			break
		}
		previous := request.Messages[len(request.Messages)-2]
		if previous.Role != "tool" || !strings.Contains(previous.Text, provider.fixture.Note.Body) {
			break
		}
		count := 0
		for _, message := range request.Messages {
			if message.Role == "user" && message.Text == data.Inline {
				count++
			}
			if message.Text == data.Late {
				return ai.Message{}, errors.New("late steering entered the active model call")
			}
		}
		if count != 1 {
			break
		}
		close(provider.answer)
		select {
		case <-ctx.Done():
			return ai.Message{}, ctx.Err()
		case <-provider.releaseAnswer:
			return ai.Message{Role: "assistant", Text: data.Answer, Usage: provider.fixture.Usage.observed(true)}, nil
		}
	case 3:
		if last.Role != "user" || last.Text != data.Late {
			break
		}
		for _, message := range request.Messages {
			if message.Role == "assistant" && message.Text == data.Answer {
				return ai.Message{Role: "assistant", Text: data.FollowupReply}, nil
			}
		}
	}
	return ai.Message{}, errors.New("unexpected model input for steering")
}

// hasModelImage verifies that an authorized PNG reached the model as actual bytes.
func hasModelImage(message ai.Message) bool {
	return len(message.Images) == 1 && message.Images[0].MediaType == "image/png" &&
		len(message.Images[0].Bytes) > 16 && http.DetectContentType(message.Images[0].Bytes) == "image/png"
}

// verifySteeredNotes proves exact-once delivery and attachment identity through the real HTTP host.
func verifySteeredNotes(t *testing.T, pool *sql.DB, disk *storage.Local, owner, stranger *http.Cookie, note, other string, fixture noteConversations) {
	t.Helper()
	data := fixture.Steering
	provider := &steeringProvider{fixture: fixture, tool: make(chan struct{}), answer: make(chan struct{}),
		releaseTool: make(chan struct{}), releaseAnswer: make(chan struct{})}
	app := conversationHost(t, pool, &ai.Agent{Provider: provider, Model: "fixture"}, disk)
	handler := app.Handler()
	image := uploadNoteImage(t, handler, owner, note, data.Image)
	lateImage := uploadNoteImage(t, handler, owner, note, data.LateImage)
	otherImage := uploadNoteImage(t, handler, owner, other, data.Image)
	prefix := "/api/notes/" + note + "/conversation"
	active := sendQueued(t, handler, prefix+"/queue", owner, "steering-root", questionJSON("", data.Prompt, image), 202)
	conversation := prefix + "/" + active.ConversationID
	path := conversation + "/steer"
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	worker := make(chan error, 1)
	go func() { worker <- app.RunAIWorker(ctx) }()
	defer func() {
		cancel()
		if err := <-worker; err != nil {
			t.Errorf("Notes worker: %v", err)
		}
	}()
	select {
	case <-provider.tool:
	case <-ctx.Done():
		t.Fatal("first model call did not start")
	}
	inline := questionJSON("", data.Inline, image)
	late := questionJSON("", data.Late, lateImage)
	sendSteering(t, handler, path, stranger, "inline", inline, 404)
	sendSteering(t, handler, "/api/notes/"+other+"/conversation/"+active.ConversationID+"/steer", owner, "inline", inline, 404)
	sendSteering(t, handler, path, owner, "other-file", questionJSON("", data.Inline, otherImage), 404)
	sendSteering(t, handler, path, owner, "null-files", `{"message":"malformed","files":null}`, 400)
	sendSteering(t, handler, path, owner, "", inline, 400)
	// Every retry of an accepted key keeps the first message for that running turn.
	expect := func(key, message string) {
		t.Helper()
		receipt := sendSteering(t, handler, path, owner, key, message, 200)
		if !receipt.Accepted || receipt.RequestID == nil || *receipt.RequestID != active.RequestID {
			t.Fatalf("steering receipt = %+v", receipt)
		}
	}
	expect("inline", inline)
	expect("inline", late)
	close(provider.releaseTool)
	select {
	case <-provider.answer:
	case <-ctx.Done():
		t.Fatal("model did not receive steering after the tool")
	}
	expect("inline", inline)
	expect("late", late)
	expect("late", late)
	close(provider.releaseAnswer)
	first := waitQueued(t, ctx, handler, conversation+"/runs/"+active.RequestID, owner)
	checkUsage(t, handler, conversation, owner, active.RequestID, fixture.Usage.Two)
	var followup string
	if err := pool.QueryRowContext(ctx, "SELECT followup_id FROM db3_go_ai_steering WHERE request_id=? AND submission_key=?",
		active.RequestID, "late").Scan(&followup); err != nil {
		t.Fatal(err)
	}
	last := waitQueued(t, ctx, handler, conversation+"/runs/"+followup, owner)
	if first.Text == nil || *first.Text != data.Answer || last.Text == nil || *last.Text != data.FollowupReply || provider.calls.Load() != 3 {
		t.Fatalf("steered replies = %+v, %+v", first, last)
	}
	if receipt := sendSteering(t, handler, path, owner, "idle", inline, 200); receipt.Accepted || receipt.RequestID != nil {
		t.Fatalf("idle steering receipt = %+v", receipt)
	}
	type message struct {
		Role, Text string
		Files      []string
	}
	var history struct{ Messages []message }
	response := send(t, handler, "GET", conversation, "", owner, 200)
	if err := json.Unmarshal(response.Body.Bytes(), &history); err != nil {
		t.Fatal(err)
	}
	want := []message{{"user", data.Prompt, []string{image}}, {"user", data.Inline, []string{image}}, {"assistant", data.Answer, nil},
		{"user", data.Late, []string{lateImage}}, {"assistant", data.FollowupReply, nil}}
	if !reflect.DeepEqual(history.Messages, want) {
		t.Fatalf("steered Notes history = %+v", history.Messages)
	}
}

// sendSteering posts a bounded owner-scoped message with its transport idempotency key.
func sendSteering(t *testing.T, handler http.Handler, path string, actor *http.Cookie, key, payload string, want int) ai.SteeringReceipt {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(payload))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Origin", "https://notes.example.test")
	request.Header.Set("Idempotency-Key", key)
	request.AddCookie(actor)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != want {
		t.Fatalf("steer %s = %d, want %d (%s)", path, response.Code, want, response.Body.String())
	}
	var receipt ai.SteeringReceipt
	if want == 200 {
		if err := json.Unmarshal(response.Body.Bytes(), &receipt); err != nil {
			t.Fatal(err)
		}
	}
	return receipt
}

// waitQueued waits for a completed test delivery through the normal status route.
func waitQueued(t *testing.T, ctx context.Context, handler http.Handler, path string, owner *http.Cookie) ai.QueuedTurn {
	t.Helper()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		run := readQueued(t, handler, path, owner)
		switch run.Status {
		case "failed", "cancelled":
			t.Fatalf("delivery did not complete: %+v", run)
		case "completed":
			return run
		}
		select {
		case <-ctx.Done():
			t.Fatalf("queued worker did not finish: %+v", run)
		case <-ticker.C:
		}
	}
}

// sendQueued issues one real authenticated queue submission with its retry key.
func sendQueued(t *testing.T, handler http.Handler, path string, cookie *http.Cookie, key, payload string, want int) ai.QueuedTurnReceipt {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(payload))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Origin", "https://notes.example.test")
	request.Header.Set("Idempotency-Key", key)
	request.AddCookie(cookie)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != want {
		t.Fatalf("queue %s = %d, want %d (%s)", path, response.Code, want, response.Body.String())
	}
	var receipt ai.QueuedTurnReceipt
	if want == 202 {
		if err := json.Unmarshal(response.Body.Bytes(), &receipt); err != nil || !db.ValidID(receipt.JobID) ||
			!db.ValidID(receipt.RequestID) || !db.ValidID(receipt.ConversationID) {
			t.Fatalf("queue receipt = %+v (%v)", receipt, err)
		}
	}
	return receipt
}

// readQueued decodes the persisted state at the owner-authorized read route.
func readQueued(t *testing.T, handler http.Handler, path string, cookie *http.Cookie) ai.QueuedTurn {
	t.Helper()
	response := send(t, handler, "GET", path, "", cookie, 200)
	var run ai.QueuedTurn
	if err := json.Unmarshal(response.Body.Bytes(), &run); err != nil {
		t.Fatal(err)
	}
	return run
}

// conversationHost constructs a new host using the same isolated database.
func conversationHost(t *testing.T, pool *sql.DB, agent *ai.Agent, disks ...*storage.Local) *notes.HTTP {
	t.Helper()
	app, err := notes.NewHTTP(pool, agent, "https://notes.example.test")
	if err != nil {
		t.Fatal(err)
	}
	if len(disks) > 0 {
		app, err = app.WithAttachments(disks[0])
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := app.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return app
}

// createConversationNote saves only fixture input through the owned HTTP endpoint.
func createConversationNote(t *testing.T, handler http.Handler, cookie *http.Cookie, source notes.Note) string {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"title": source.Title, "body": source.Body})
	response := send(t, handler, "POST", "/api/notes", string(body), cookie, 201)
	var payload struct{ Note notes.Note }
	if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil || !db.ValidID(payload.Note.ID) {
		t.Fatalf("note creation = %+v (%v)", payload, err)
	}
	return payload.Note.ID
}

// uploadNoteImage adopts fixture bytes through the Notes attachment route.
func uploadNoteImage(t *testing.T, handler http.Handler, owner *http.Cookie, note string, image noteImageFixture) string {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, "/api/notes/"+note+"/attachments", bytes.NewReader(image.Bytes))
	request.Header.Set("Content-Type", image.MimeType)
	request.Header.Set("Origin", "https://notes.example.test")
	request.Header.Set("X-Filename", image.Name)
	request.AddCookie(owner)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	var data struct{ Attachment struct{ ID string } }
	err := json.Unmarshal(response.Body.Bytes(), &data)
	if response.Code != 201 || err != nil || !db.ValidID(data.Attachment.ID) {
		t.Fatalf("image upload = %d (%s, %v)", response.Code, response.Body.String(), err)
	}
	return data.Attachment.ID
}

// questionJSON encodes only public turn parameters.
func questionJSON(id, message string, files ...string) string {
	payload := map[string]any{"message": message}
	if id != "" {
		payload["conversationId"] = id
	}
	if len(files) > 0 {
		payload["files"] = files
	}
	body, _ := json.Marshal(payload)
	return string(body)
}
