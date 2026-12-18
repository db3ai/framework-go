package flows

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/db"
)

// formFixture describes the shared browser response and persisted outcomes.
type formFixture struct {
	Definition         Definition
	Settings           map[string]string
	Pages, Submissions []fixtureForm
	ExpectedChallenges []string
	RemoteIP           string
}

// fixtureForm retains the exact body and HTML landmarks for a request.
type fixtureForm struct {
	Name, Flow, Trigger, Body, ContentType, FrameAncestors, Output string
	Includes, Excludes, FieldOrder                                 []string
	LargeBody                                                      bool
	Status                                                         int
}

// verifyHostedForms exercises the native form handler and installed durable worker.
func verifyHostedForms(t *testing.T, pool *sql.DB, compiler *Compiler) {
	t.Helper()
	ctx := t.Context()
	source, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "notes-forms.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture formFixture
	if err := json.Unmarshal(source, &fixture); err != nil {
		t.Fatal(err)
	}
	definition := fixture.Definition
	definition.ID, err = db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	worker, err := NewDurable(pool, compiler, DurableOptions{
		Queue: "flow-forms",
		ResolveFlow: func(_ context.Context, key string) (Definition, error) {
			if key == definition.Name || key == definition.ID {
				return definition, nil
			}
			return Definition{}, errors.New("unknown fixture flow")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var challenges []string
	form := worker.FormHandler(FormOptions{
		Setting: func(key string) string { return fixture.Settings[key] },
		VerifyTurnstile: func(_ context.Context, request TurnstileVerification) bool {
			if request.Secret != fixture.Settings["NOTES_CHALLENGE_SECRET"] || request.RemoteIP.String() != fixture.RemoteIP {
				t.Error("invalid challenge secret or peer address")
			}
			challenges = append(challenges, request.Response)
			return request.Response == "fixture-pass"
		},
	})
	mux := http.NewServeMux()
	pattern := WebhookPrefix + "/{flow}/{trigger}/form"
	mux.Handle("GET "+pattern, form)
	mux.Handle("POST "+pattern, form)
	for _, page := range fixture.Pages {
		t.Run(page.Name, func(t *testing.T) {
			checkFormResponse(t, formRequest(mux, "GET", definition.Name, fixture.RemoteIP, page), page)
		})
	}
	var expected []string
	for _, submission := range fixture.Submissions {
		t.Run(submission.Name, func(t *testing.T) {
			checkFormResponse(t, formRequest(mux, "POST", definition.Name, fixture.RemoteIP, submission), submission)
			if submission.Output != "" {
				expected = append(expected, submission.Output)
			}
		})
	}
	if !slices.Equal(challenges, fixture.ExpectedChallenges) {
		t.Fatalf("challenge calls = %v, want %v", challenges, fixture.ExpectedChallenges)
	}
	drainSteps(t, worker)
	rows, err := pool.QueryContext(ctx, `SELECT status, JSON_UNQUOTE(JSON_EXTRACT(output,'$.saved'))
		FROM db3_go_flow_runs WHERE flow_id=?`, definition.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var actual []string
	for rows.Next() {
		var status string
		var saved sql.NullString
		if err := rows.Scan(&status, &saved); err != nil || status != "completed" || !saved.Valid {
			t.Fatalf("unexpected hosted run %s (%v)", status, err)
		}
		actual = append(actual, saved.String)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	slices.Sort(actual)
	slices.Sort(expected)
	if !slices.Equal(actual, expected) {
		t.Fatalf("hosted form outputs = %v, want %v", actual, expected)
	}
}

// formRequest sends the exact form body through the app's named route.
func formRequest(mux *http.ServeMux, method, flow, peer string, fixture fixtureForm) *httptest.ResponseRecorder {
	if fixture.Flow != "" {
		flow = fixture.Flow
	}
	body := fixture.Body
	if fixture.LargeBody {
		body = "body=" + strings.Repeat("a", 64*1024)
	}
	request := httptest.NewRequest(method, WebhookPrefix+"/"+flow+"/"+fixture.Trigger+"/form?campaign=fixture", strings.NewReader(body))
	request.RemoteAddr = peer + ":1234"
	contentType := fixture.ContentType
	if contentType == "" {
		contentType = "application/x-www-form-urlencoded"
	}
	if method == "POST" {
		request.Header.Set("Content-Type", contentType)
	}
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	return response
}

// checkFormResponse checks the public response without pinning incidental styling.
func checkFormResponse(t *testing.T, response *httptest.ResponseRecorder, fixture fixtureForm) {
	t.Helper()
	if response.Code != fixture.Status {
		t.Fatalf("status %d, want %d: %s", response.Code, fixture.Status, response.Body.String())
	}
	if fixture.FrameAncestors != "" &&
		(!strings.Contains(response.Header().Get("Content-Security-Policy"), "frame-ancestors "+fixture.FrameAncestors) ||
			response.Header().Get("Cache-Control") != "no-store") {
		t.Fatalf("invalid form headers %v", response.Header())
	}
	html := response.Body.String()
	for _, text := range fixture.Includes {
		if !strings.Contains(html, text) {
			t.Errorf("missing form text %q", text)
		}
	}
	for _, text := range fixture.Excludes {
		if strings.Contains(html, text) {
			t.Errorf("unexpected form text %q", text)
		}
	}
	position := -1
	for _, name := range fixture.FieldOrder {
		next := strings.Index(html, `name="`+name+`"`)
		if next <= position {
			t.Fatalf("form field %q is missing or out of order", name)
		}
		position = next
	}
}
