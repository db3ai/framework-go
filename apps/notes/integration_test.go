package notes_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/db"
	"github.com/go-sql-driver/mysql"
)

type simulatedProvider struct{ calls int }

// Complete supplies a stable result while counting authorized model calls.
func (provider *simulatedProvider) Complete(_ context.Context, request ai.Request) (ai.Message, error) {
	provider.calls++
	if request.Messages[len(request.Messages)-1].Text == "provider unavailable" {
		return ai.Message{}, errors.New("fixture response unavailable")
	}
	return ai.Message{Role: "assistant", Text: request.Messages[len(request.Messages)-1].Text + " summarized"}, nil
}

// TestOwnedNotes exercises the normal HTTP entry point with an isolated MariaDB.
func TestOwnedNotes(t *testing.T) {
	dsn := os.Getenv("DB3_TEST_DSN")
	if dsn == "" {
		t.Skip("set DB3_TEST_DSN for disposable MariaDB integration tests")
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
	provider := &simulatedProvider{}
	app, err := notes.NewHTTP(pool, &ai.Agent{Provider: provider, Model: "fixture"}, "https://notes.example.test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := app.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if root := os.Getenv("DB3_CONTRACTS_DIR"); root != "" {
		source, err := os.ReadFile(filepath.Join(root, "fixtures", "note-intake.flow.json"))
		if err != nil {
			t.Fatal(err)
		}
		configured, err := app.WithWorkflowWebhooks(source, func(name string) string {
			if name == "NOTE_INTAKE_TOKEN" {
				return "notes-test-hook"
			}
			return ""
		})
		if err != nil {
			t.Fatal(err)
		}
		app = configured
	}
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	handler := app.Handler()

	alice := registerAndLogin(t, handler, "Alice@example.test")
	bob := registerAndLogin(t, handler, "bob@example.test")
	assertNoteCount(t, handler, alice, 0)
	created := send(t, handler, "POST", "/api/notes", `{"title":"Private","body":"Original note"}`, alice, 201)
	var payload struct{ Note notes.Note }
	if err := json.Unmarshal(created.Body.Bytes(), &payload); err != nil || payload.Note.ID == "" {
		t.Fatalf("note creation returned invalid data: %v", err)
	}
	route := "/api/notes/" + payload.Note.ID
	if _, err := pool.ExecContext(t.Context(),
		"UPDATE db3_go_notes SET created_at=?,body=? WHERE id=? AND owner_id=?",
		"2026-01-02 03:04:05.006", "  older stored text  ", payload.Note.ID, payload.Note.Owner,
	); err != nil {
		t.Fatal(err)
	}
	legacy := send(t, handler, "GET", route, "", alice, 200)
	if err := json.Unmarshal(legacy.Body.Bytes(), &payload); err != nil ||
		payload.Note.CreatedAt != "2026-01-02T03:04:05.006Z" || payload.Note.Body != "  older stored text  " {
		t.Fatalf("the record projection changed persisted Notes values: %v", err)
	}
	assertNoteCount(t, handler, alice, 1)
	assertNoteCount(t, handler, bob, 0)
	send(t, handler, "GET", "/api/notes/stats", "", nil, 401)
	send(t, handler, "GET", route, "", bob, 404)
	send(t, handler, "POST", route+"/summarise", "", bob, 404)
	send(t, handler, "PATCH", route, `{"title":null}`, alice, 400)
	updated := send(t, handler, "PATCH", route, `{"body":"Updated note"}`, alice, 200)
	if err := json.Unmarshal(updated.Body.Bytes(), &payload); err != nil ||
		payload.Note.Title != "Private" || payload.Note.CreatedAt != "2026-01-02T03:04:05.006Z" {
		t.Fatal("partial update changed the omitted title")
	}
	summary := send(t, handler, "POST", route+"/summarise", "", alice, 200)
	if provider.calls != 1 || !strings.Contains(summary.Body.String(), "Updated note summarized") || !strings.Contains(summary.Body.String(), `"text":`) {
		t.Fatal("summarization did not use the authorized stored note")
	}
	if os.Getenv("DB3_CONTRACTS_DIR") != "" {
		t.Run("shared Notes workflow preview", func(t *testing.T) {
			verifyWorkflowPreview(t, handler, provider, route, alice, bob)
		})
		t.Run("accepted workflow triggers wake the Notes worker", func(t *testing.T) {
			verifyNotesTriggers(t, app, handler, pool)
		})
	}
	send(t, handler, "DELETE", route, "", alice, 200)
	assertNoteCount(t, handler, alice, 0)
	send(t, handler, "POST", "/api/logout", "", alice, 200)
	send(t, handler, "GET", route, "", alice, 401)
}

// verifyNotesTriggers checks the app's public trigger routes and running worker.
func verifyNotesTriggers(t *testing.T, app *notes.HTTP, handler http.Handler, pool *sql.DB) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	worker := make(chan error, 1)
	go func() { worker <- app.RunWorkflowWorker(ctx, nil) }()
	defer func() {
		stop()
		if err := <-worker; err != nil {
			t.Errorf("Notes worker failed: %v", err)
		}
	}()
	key, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	var accepted struct{ RunID string }
	for _, token := range []string{"", "notes-test-hook"} {
		request := httptest.NewRequest("POST", "/_db3/flows/note-intake/web", strings.NewReader(`{"body":"  inbound memo  "}`))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Idempotency-Key", key)
		if token != "" {
			request.Header.Set("Authorization", "Bearer "+token)
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if token == "" {
			if response.Code != http.StatusUnauthorized {
				t.Fatalf("uncredentialed webhook got %d", response.Code)
			}
			continue
		}
		if err := json.Unmarshal(response.Body.Bytes(), &accepted); response.Code != http.StatusAccepted || err != nil || !db.ValidID(accepted.RunID) {
			t.Fatalf("invalid webhook acceptance %d: %s (%v)", response.Code, response.Body, err)
		}
	}
	const formRoute = "/_db3/flows/note-intake/intake/form"
	page := httptest.NewRecorder()
	handler.ServeHTTP(page, httptest.NewRequest("GET", formRoute, nil))
	if page.Code != 200 || page.Header().Get("X-Frame-Options") != "" ||
		!strings.Contains(page.Header().Get("Content-Security-Policy"), "frame-ancestors *") ||
		!strings.Contains(page.Body.String(), "<h1>Add note</h1>") {
		t.Fatalf("the configured form did not render with its framing policy: %d %v", page.Code, page.Header())
	}
	memo := "Form note " + key
	submission := httptest.NewRequest("POST", formRoute, strings.NewReader("body="+url.QueryEscape(memo)))
	submission.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	submission.Header.Set("Origin", "https://notes-embed.example.test")
	public := httptest.NewRecorder()
	handler.ServeHTTP(public, submission)
	if public.Code != 200 || !strings.Contains(public.Body.String(), "Thank you. We have your message.") {
		t.Fatalf("configured form failed: %d %s", public.Code, public.Body.String())
	}
	wait := time.NewTicker(20 * time.Millisecond)
	defer wait.Stop()
	for {
		var status string
		var saved sql.NullString
		err := pool.QueryRowContext(ctx, `SELECT status,JSON_UNQUOTE(JSON_EXTRACT(output,'$.saved'))
			FROM db3_go_flow_runs WHERE id=?`, accepted.RunID).Scan(&status, &saved)
		if err != nil {
			t.Fatal(err)
		}
		var formStatus string
		var formSaved sql.NullString
		err = pool.QueryRowContext(ctx, `SELECT status,JSON_UNQUOTE(JSON_EXTRACT(output,'$.saved'))
			FROM db3_go_flow_runs WHERE JSON_UNQUOTE(JSON_EXTRACT(input,'$.body'))=?`, memo).Scan(&formStatus, &formSaved)
		if err != nil {
			t.Fatal(err)
		}
		if status == "completed" && formStatus == "completed" {
			if saved.String != "stored inbound memo" || formSaved.String != "stored "+memo {
				t.Fatalf("wrong executed workflow outputs: %s and %s", saved.String, formSaved.String)
			}
			var occurrences int
			err := pool.QueryRowContext(ctx, `SELECT COUNT(*) FROM db3_go_flow_schedules receipt
				JOIN db3_go_jobs job ON job.id=receipt.job_id
				WHERE JSON_UNQUOTE(JSON_EXTRACT(job.payload,'$.schedule'))=?`,
				"flows.note-intake.daily").Scan(&occurrences)
			if err != nil || occurrences == 0 {
				t.Fatalf("the Notes worker did not seed its daily workflow: %d, %v", occurrences, err)
			}
			return
		}
		select {
		case <-wait.C:
		case <-ctx.Done():
			t.Fatalf("trigger runs did not finish: webhook %s, form %s", status, formStatus)
		}
	}
}

// assertNoteCount exercises the cached projection after a real note write.
func assertNoteCount(t *testing.T, handler http.Handler, cookie *http.Cookie, want int) {
	t.Helper()
	response := send(t, handler, "GET", "/api/notes/stats", "", cookie, 200)
	var value struct{ Count *int }
	if err := json.Unmarshal(response.Body.Bytes(), &value); err != nil || value.Count == nil || *value.Count != want {
		t.Fatalf("note count = %s, want %d", response.Body.String(), want)
	}
}

// verifyWorkflowPreview checks owner authorization and branch effects through
// the app's real JSON, session, data and flow boundaries.
func verifyWorkflowPreview(t *testing.T, handler http.Handler, provider *simulatedProvider, route string, alice, bob *http.Cookie) {
	t.Helper()
	preview := route + "/workflow-preview"
	calls := provider.calls
	send(t, handler, "POST", preview, `{"visibility":"summary"}`, nil, 401)
	send(t, handler, "POST", preview, `{"visibility":"summary"}`, bob, 404)
	send(t, handler, "POST", preview, `{"body":"client replacement"}`, alice, 400)
	private := send(t, handler, "POST", preview, `{}`, alice, 200)
	if provider.calls != calls || !strings.Contains(private.Body.String(), `"summary":null`) {
		t.Fatal("private preview did not skip the provider")
	}
	requested := send(t, handler, "POST", preview, `{"visibility":"summary"}`, alice, 200)
	if provider.calls != calls+1 || !strings.Contains(requested.Body.String(), `"summary":"Updated note summarized"`) {
		t.Fatal("preview did not summarize the owned, saved note")
	}
	send(t, handler, "PATCH", route, `{"body":"provider unavailable"}`, alice, 200)
	failure := send(t, handler, "POST", preview, `{"visibility":"summary"}`, alice, 200)
	if !strings.Contains(failure.Body.String(), `"review":"review: Provider unavailable."`) || strings.Contains(failure.Body.String(), "fixture response") {
		t.Fatal("preview did not route a safe review message")
	}
}

// registerAndLogin checks the public account response and session cookie.
func registerAndLogin(t *testing.T, handler http.Handler, email string) *http.Cookie {
	t.Helper()
	response := send(t, handler, "POST", "/api/register", `{"name":"Fixture","email":"`+email+`","password":"fixture password 123"}`, nil, 201)
	first := response.Result().Cookies()
	if len(first) != 1 {
		t.Fatal("registration did not establish a session")
	}
	projection := send(t, handler, "GET", "/api/me", "", first[0], 200)
	if strings.Contains(projection.Body.String(), "password") || !strings.Contains(projection.Body.String(), strings.ToLower(email)) {
		t.Fatal("account projection was unsafe or unnormalized")
	}
	credentials := `{"email":"` + email + `","password":"fixture password 123"}`
	login := send(t, handler, "POST", "/api/login", credentials, nil, 200)
	cookies := login.Result().Cookies()
	if len(cookies) != 1 || !cookies[0].HttpOnly || !cookies[0].Secure {
		t.Fatal("session cookie has unexpected permissions")
	}
	return cookies[0]
}

// send exercises real routing and verifies the resulting status code.
func send(t *testing.T, handler http.Handler, method, path, body string, cookie *http.Cookie, status int) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, "https://notes.example.test"+path, strings.NewReader(body))
	request.Header.Set("Origin", "https://notes.example.test")
	if cookie != nil {
		request.AddCookie(cookie)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != status {
		t.Fatalf("%s %s got %d want %d, %s", method, path, recorder.Code, status, recorder.Body.String())
	}
	return recorder
}
