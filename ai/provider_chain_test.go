package ai

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// TestProviderSelectionPreservesDefaults checks pin precedence and the explicit OpenAI reset.
func TestProviderSelectionPreservesDefaults(t *testing.T) {
	openAI, err := NewChatProvider("https://primary.example.test/v1", "fixture-key", nil)
	if err != nil {
		t.Fatal(err)
	}
	openRouter, err := NewChatProvider("https://backup.example.test/v1", "fixture-key", nil)
	if err != nil {
		t.Fatal(err)
	}
	defaults := ProviderSelection{{Provider: "openai"}, {Provider: "openrouter"}}
	chain, err := NewProviderChainWithDefaults([]ProviderRoute{
		{Name: "openai", Model: "openai-default", Connection: openAI},
		{Name: "openrouter", Connection: openRouter},
	}, defaults, nil)
	if err != nil {
		t.Fatal(err)
	}
	pinned := ProviderSelection{
		{Provider: "deepseek", Model: "unconfigured-model"},
		{Provider: "openrouter", Model: "pinned-backup"},
		{Provider: "openai", Model: "pinned-openai"},
	}
	attempts, err := chain.directRoutes(TextInput{Model: "call-model", Providers: pinned})
	if err != nil || len(attempts) != 2 || attempts[0].Name != "openrouter" || attempts[0].Model != "pinned-backup" ||
		attempts[1].Name != "openai" || attempts[1].Model != "pinned-openai" {
		t.Fatalf("explicit request routes = %+v, %v", attempts, err)
	}
	scoped, err := chain.WithSelection(pinned)
	if err != nil {
		t.Fatal(err)
	}
	if account, model := compactionTarget(bindProviderRun(scoped), "call-model"); account == "" || model != "pinned-openai" {
		t.Fatalf("compaction resolved account %q with model %q", account, model)
	}
	reset, err := scoped.directRoutes(TextInput{Model: "call-model", Providers: ProviderSelection{}})
	if err != nil || len(reset) != 1 || reset[0].Name != "openai" || reset[0].Model != "call-model" {
		t.Fatalf("OpenAI reset routes = %+v, %v", reset, err)
	}
	inherited, err := chain.directRoutes(TextInput{})
	if err != nil || len(inherited) != 1 || inherited[0].Name != "openai" || inherited[0].Model != "openai-default" {
		t.Fatalf("original routes = %+v, %v", inherited, err)
	}
}

// TestProviderChainPreservesVisibleOutput verifies that a retryable stream error cannot start a backup after publication.
func TestProviderChainPreservesVisibleOutput(t *testing.T) {
	dsn := os.Getenv("DB3_TEST_DSN")
	if dsn == "" {
		t.Skip("set DB3_TEST_DSN for the durable provider stream test")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(config.DBName, "db3_go_test_") {
		t.Fatal("a disposable db3_go_test_ database is required")
	}
	pool, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	store, err := NewConversationStore(pool)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err = store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	var backups atomic.Int32
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if strings.HasPrefix(request.URL.Path, "/backup/") {
			backups.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Visible fragment\"}}]}\n\n")
		_, _ = io.WriteString(w, "data: {\"error\":{\"code\":\"service_unavailable\"},\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2,\"total_tokens\":5}}\n\n")
	}))
	t.Cleanup(upstream.Close)
	primary, err := NewChatProvider(upstream.URL+"/primary", "only-for-this-test-primary", upstream.Client())
	if err != nil {
		t.Fatal(err)
	}
	backup, err := NewChatProvider(upstream.URL+"/backup", "only-for-this-test-backup", upstream.Client())
	if err != nil {
		t.Fatal(err)
	}
	chain, err := NewProviderChain([]ProviderRoute{
		{Name: "openai", Model: "primary-fixture", Connection: primary},
		{Name: "openrouter", Model: "backup-fixture", Connection: backup},
	}, primary)
	if err != nil {
		t.Fatal(err)
	}
	var observed strings.Builder
	scope := ConversationScope{User: "owner", Scope: "note", Agent: "provider stream fixture"}
	result, err := store.Stream(ctx, Agent{Provider: chain, Model: "primary-fixture"}, scope, "", "Summarise this saved note",
		func(event AgentStreamEvent) error {
			if event["type"] == "text.delta" {
				observed.WriteString(event["delta"].(string))
			}
			return nil
		})
	var failure *ProviderHTTPError
	if !errors.As(err, &failure) || failure.Code != "service_unavailable" || observed.String() != "Visible fragment" || backups.Load() != 0 {
		t.Fatalf("failed visible stream observed %q with error %v and %d backup calls", observed.String(), err, backups.Load())
	}
	usage, err := store.Usage(ctx, scope, result.ConversationID, result.RequestID)
	if err != nil || usage.ProviderRequestCount != 1 || usage.TotalTokens != 5 {
		t.Fatalf("provider usage = %+v, %v", usage, err)
	}
	history, err := store.Messages(ctx, scope, result.ConversationID, 0, 10)
	if err != nil || len(history) != 1 || history[0].Message.Role != "user" {
		t.Fatalf("failed visible stream saved %v, %v", history, err)
	}
}
