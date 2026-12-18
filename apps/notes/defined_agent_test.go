package notes_test

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/apps/notes"
	"github.com/go-sql-driver/mysql"
)

type definedAgentFixture struct {
	Name string
	Run  struct {
		Model, ReasoningEffort, Prompt, Tool, Reply, Instructions, ExtraTool, OverlaySuffix string
		EditedInstructions                                                                  string
		MaxTurns                                                                            int
		Context                                                                             map[string]any
		Arguments, Result                                                                   json.RawMessage
	}
	Overrides struct {
		Alias, Title, FixedInstructions, Model, Standalone, Missing, AbsentSource string
		MaxTurns                                                                  int
	}
	Template struct {
		Input, Output string
		Context       map[string]any
	}
	Format []struct {
		Definition   json.RawMessage
		Instructions string
		Formatted    ai.FormattedAgentFiles
	}
	Invalid []string
}

// TestDefinedAgentOverridesContract checks standalone code, a shared base, and explicit empty overrides.
func TestDefinedAgentOverridesContract(t *testing.T) {
	fixture := agentContract(t)
	overrides := fixture.Overrides
	store := ai.NewFileAgentStore("../../db3/agents")
	configured := notes.NoteReviewSpec()
	configured.Model = &overrides.Model
	alias := ai.AgentSpec{
		Name: overrides.Alias, From: fixture.Name, Title: &overrides.Title,
		Instructions: &overrides.FixedInstructions, MaxTurns: &overrides.MaxTurns,
		Tools: []ai.Tool{}, Context: []ai.AgentContextField{},
	}
	standalone := ai.AgentSpec{Name: overrides.Standalone, Instructions: &overrides.FixedInstructions}
	missing := ai.AgentSpec{Name: overrides.Missing, From: overrides.AbsentSource}
	entries, err := store.DescribeAgents(alias, configured, standalone, missing)
	if err != nil || len(entries) != 4 {
		t.Fatalf("catalogue = %+v, %v", entries, err)
	}
	byName := make(map[string]ai.AgentDescription, len(entries))
	for _, entry := range entries {
		byName[entry.Name] = entry
	}
	base, err := store.Read(fixture.Name)
	if err != nil || base == nil {
		t.Fatalf("read source: %v", err)
	}
	main := byName[fixture.Name]
	if main.Kind != "files+code" || main.Instructions != nil || main.Model == nil || *main.Model != overrides.Model ||
		!reflect.DeepEqual(main.Overrides, []string{"model", "instructions", "tools"}) ||
		!reflect.DeepEqual(main.Tools, []string{fixture.Run.Tool}) || !reflect.DeepEqual(main.Context, base.Definition.Context) {
		t.Fatalf("configured catalogue entry = %+v", main)
	}
	brief := byName[alias.Name]
	if brief.Kind != "files+code" || brief.Revision == nil || *brief.Revision != base.Revision || brief.Model != nil ||
		brief.Instructions == nil || *brief.Instructions != overrides.FixedInstructions ||
		brief.Title == nil || *brief.Title != overrides.Title || brief.MaxTurns == nil || *brief.MaxTurns != overrides.MaxTurns ||
		!reflect.DeepEqual(brief.Overrides, []string{"title", "maxTurns", "context", "instructions", "tools"}) ||
		!reflect.DeepEqual(brief.Tools, []string{}) || !reflect.DeepEqual(brief.Context, []ai.AgentContextField{}) {
		t.Fatalf("alias catalogue entry = %+v", brief)
	}
	if entry := byName[standalone.Name]; entry.Kind != "code" || entry.Path != nil || entry.Instructions == nil {
		t.Fatalf("standalone catalogue entry = %+v", entry)
	}
	if entry := byName[missing.Name]; entry.Kind != "files+code" || entry.Path != nil || entry.Revision != nil {
		t.Fatalf("pending source catalogue entry = %+v", entry)
	}
	if _, err := missing.Bind(t.Context(), store, nil, "default", nil, nil); err == nil {
		t.Fatal("binding succeeded without the source files")
	}
	bound, err := alias.Bind(t.Context(), store, nil, "default", fixture.Run.Context, nil)
	if err != nil || bound.Model != "default" || bound.MaxRequests != overrides.MaxTurns || len(bound.Tools) != 0 ||
		bound.Instructions != ai.RenderAgentInstructions(overrides.FixedInstructions, fixture.Run.Context) {
		t.Fatalf("fixed alias = %+v, %v", bound, err)
	}
}

// agentContract reads the shared fixture from the runner's test checkout.
func agentContract(t *testing.T) definedAgentFixture {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR to run the shared file agent cases")
	}
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "defined-agents-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture definedAgentFixture
	if err = json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

// TestDefinedAgentFilesContract checks the same raw definition and template cases as TypeScript.
func TestDefinedAgentFilesContract(t *testing.T) {
	fixture := agentContract(t)
	store := ai.NewFileAgentStore("../../db3/agents")
	stored, err := store.Read(fixture.Name)
	if err != nil || stored == nil {
		t.Fatalf("read defined agent: %v", err)
	}
	agents, err := store.List()
	if err != nil || len(agents) != 1 || agents[0].Revision != stored.Revision {
		t.Fatalf("list defined agents: %v", err)
	}
	if text := ai.RenderAgentInstructions(stored.Instructions, fixture.Run.Context); strings.TrimRight(text, "\n") != fixture.Run.Instructions {
		t.Fatalf("rendered instructions = %q", text)
	}
	if text := ai.RenderAgentInstructions(fixture.Template.Input, fixture.Template.Context); text != fixture.Template.Output {
		t.Fatalf("rendered placeholders = %q", text)
	}
	if _, err := ai.ParseAgentDefinition([]byte(`{"version":1.0,"name":"example","maxTurns":8.0}`)); err != nil {
		t.Fatal(err)
	}
	for _, input := range fixture.Invalid {
		if _, err := ai.ParseAgentDefinition([]byte(input)); err == nil {
			t.Fatalf("accepted invalid definition: %s", input)
		}
	}
	for _, example := range fixture.Format {
		files, err := ai.FormatAgentFiles(example.Definition, example.Instructions)
		if err != nil {
			t.Fatal(err)
		}
		if files != example.Formatted {
			t.Fatalf("formatted agent = %#v, want %#v", files, example.Formatted)
		}
		definition, err := ai.ParseAgentDefinition(example.Definition)
		if err != nil {
			t.Fatal(err)
		}
		reloaded, err := ai.AgentFromFiles(definition.Name, []byte(files.JSON), []byte(files.Instructions))
		if err != nil || reloaded.Revision != files.Revision {
			t.Fatalf("read formatted agent with the same revision: %v", err)
		}
	}
}

// definedAgentTransport replaces only the external model HTTP connection.
type definedAgentTransport func(*http.Request) (*http.Response, error)

// RoundTrip handles one real Chat Completions adapter request.
func (transport definedAgentTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

// TestDefinedNotesAgent binds the app override, executes its tool and verifies durable ownership.
func TestDefinedNotesAgent(t *testing.T) {
	fixture := agentContract(t)
	dsn := os.Getenv("DB3_TEST_DSN")
	if dsn == "" {
		t.Skip("set DB3_TEST_DSN for the durable file agent case")
	}
	dbConfig, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(dbConfig.DBName, "db3_go_test_") {
		t.Fatal("a disposable db3_go_test_ database is required")
	}
	host, _, err := net.SplitHostPort(dbConfig.Addr)
	if err != nil || dbConfig.Net != "tcp" || !net.ParseIP(host).IsLoopback() {
		t.Fatal("a loopback MariaDB listener is required")
	}
	pool, err := sql.Open("mysql", dbConfig.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	conversations, err := ai.NewConversationStore(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err = conversations.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	sample, err := ai.NewFileAgentStore("../../db3/agents").Read(fixture.Name)
	if err != nil || sample == nil {
		t.Fatalf("read sample agent: %v", err)
	}
	definition := sample.Definition
	definition.Model, definition.ReasoningEffort, definition.MaxTurns = &fixture.Run.Model, &fixture.Run.ReasoningEffort, &fixture.Run.MaxTurns
	definition.Tools = append([]ai.AgentToolReference{{Kind: "function", Name: fixture.Run.ExtraTool}}, definition.Tools...)
	encoded, err := json.Marshal(definition)
	if err != nil {
		t.Fatal(err)
	}
	store := ai.NewFileAgentStore(t.TempDir())
	written, err := store.Write(encoded, sample.Instructions, nil)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := store.Read(fixture.Name)
	if err != nil || stored == nil || stored.Revision != written.Revision {
		t.Fatalf("read configured agent: %v", err)
	}
	calls := 0
	provider, err := ai.NewChatProvider("https://file-agent.example.test/v1", "fixture-key", &http.Client{
		Transport: definedAgentTransport(func(request *http.Request) (*http.Response, error) {
			calls++
			var body struct {
				Model           string
				ReasoningEffort string `json:"reasoning_effort"`
				Messages        []struct{ Role, Content string }
				Tools           []struct{ Function ai.ToolDefinition }
			}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				return nil, err
			}
			if body.Model != fixture.Run.Model || body.ReasoningEffort != fixture.Run.ReasoningEffort ||
				len(body.Tools) != 1 || body.Tools[0].Function.Name != fixture.Run.Tool ||
				len(body.Messages) < 2 || body.Messages[0].Content != fixture.Run.Instructions+fixture.Run.OverlaySuffix {
				return nil, fmt.Errorf("unexpected file-agent provider request: %+v", body)
			}
			var response string
			switch calls {
			case 1:
				if body.Messages[1].Content != fixture.Run.Prompt {
					return nil, fmt.Errorf("unexpected user prompt %q", body.Messages[1].Content)
				}
				response = fmt.Sprintf(`{"choices":[{"message":{"role":"assistant","tool_calls":[{"type":"function","id":"word-count","function":{"name":%q,"arguments":%q}}]}}]}`, fixture.Run.Tool, string(fixture.Run.Arguments))
			case 2:
				last := body.Messages[len(body.Messages)-1]
				var actual, expected map[string]int
				if last.Role != "tool" || json.Unmarshal([]byte(last.Content), &actual) != nil ||
					json.Unmarshal(fixture.Run.Result, &expected) != nil || !reflect.DeepEqual(actual, expected) {
					return nil, fmt.Errorf("unexpected tool result: %q", last.Content)
				}
				response = fmt.Sprintf(`{"choices":[{"message":{"role":"assistant","content":%q}}]}`, fixture.Run.Reply)
			default:
				return nil, fmt.Errorf("unexpected provider request %d", calls)
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(response))}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stored.Bind(provider, "default", fixture.Run.Context, nil); err == nil {
		t.Fatal("the file selected a tool without application registration")
	}
	tool := notes.NoteWordCountTool()
	extra := tool
	extra.Name = fixture.Run.ExtraTool
	registered := map[string]ai.Tool{tool.Name: tool, extra.Name: extra}
	spec := notes.NoteReviewSpec()
	agent, err := spec.Bind(t.Context(), store, provider, "default", fixture.Run.Context, registered)
	if err != nil || agent.MaxRequests != fixture.Run.MaxTurns {
		t.Fatalf("bind Notes code override: %v", err)
	}
	scope := ai.ConversationScope{User: "fixture-owner", Scope: "file-note-review", Agent: spec.Name}
	result, err := conversations.Run(t.Context(), agent, scope, "", fixture.Run.Prompt)
	if err != nil || result.Text != fixture.Run.Reply || calls != 2 {
		t.Fatalf("defined-agent run = %+v, calls = %d, err = %v", result, calls, err)
	}
	history, err := conversations.Messages(t.Context(), scope, result.ConversationID, 0, 100)
	if err != nil || len(history) == 0 || history[len(history)-1].Message.Text != fixture.Run.Reply {
		t.Fatalf("stored history = %+v, err = %v", history, err)
	}
	scope.User = "stranger"
	if _, err := conversations.Messages(t.Context(), scope, result.ConversationID, 0, 100); err == nil {
		t.Fatal("another user could read a file-agent conversation")
	}
	if _, err := store.Write(encoded, fixture.Run.EditedInstructions, &stored.Revision); err != nil {
		t.Fatal(err)
	}
	reloaded, err := store.Read(fixture.Name)
	if err != nil || reloaded == nil || reloaded.Revision == stored.Revision || reloaded.Instructions != fixture.Run.EditedInstructions+"\n" {
		t.Fatalf("the next agent read did not see edited source: %v", err)
	}
	rebound, err := spec.Bind(t.Context(), store, provider, "default", fixture.Run.Context, registered)
	if err != nil || rebound.Instructions != fixture.Run.EditedInstructions+fixture.Run.OverlaySuffix || agent.Instructions != fixture.Run.Instructions+fixture.Run.OverlaySuffix {
		t.Fatalf("bind after replacing the source: %v", err)
	}
}
