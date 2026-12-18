package notes_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/go-sql-driver/mysql"
)

const providerRoute = "/api/auth/providers"
const providerOrigin = "http://127.0.0.1:3000"

type providerScenario struct {
	Name                                    string `json:"provider"`
	NewPassword, ForeignOrigin, AbsentProof string
	Owner, Peer                             struct{ Name, Email, Password string }
	Proofs                                  map[string]auth.ProviderProfile
	StaleMinutes                            int
	Responses                               map[string]map[string]string
}

// Provider returns the registered fixture namespace.
func (scenario providerScenario) Provider() string { return scenario.Name }

// Verify simulates external proof verification using a fixed, trusted credential table.
func (scenario providerScenario) Verify(_ context.Context, input json.RawMessage) (*auth.ProviderProfile, error) {
	var submitted struct{ Credential string }
	if err := json.Unmarshal(input, &submitted); err != nil {
		return nil, nil
	}
	profile, found := scenario.Proofs[submitted.Credential]
	if !found {
		return nil, nil
	}
	return &profile, nil
}

// TestAuthProviders exercises provider ownership and last-method protection through Notes HTTP.
func TestAuthProviders(t *testing.T) {
	dsn, contracts := os.Getenv("DB3_TEST_DSN"), os.Getenv("DB3_CONTRACTS_DIR")
	if dsn == "" || contracts == "" {
		t.Skip("requires the disposable MariaDB and provider fixture")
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
	data, err := os.ReadFile(filepath.Join(contracts, "fixtures", "notes-providers.json"))
	if err != nil {
		t.Fatal(err)
	}
	var scenario providerScenario
	if err := json.Unmarshal(data, &scenario); err != nil {
		t.Fatal(err)
	}
	key, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	// Keeps all fixture addresses unique when a test database is reused.
	address := func(email string) string { return strings.Replace(email, "@", "-"+strings.ToLower(key)+"@", 1) }
	scenario.Owner.Email = address(scenario.Owner.Email)
	scenario.Peer.Email = address(scenario.Peer.Email)
	for proof, profile := range scenario.Proofs {
		profile.Email = address(profile.Email)
		profile.Subject += key
		scenario.Proofs[proof] = profile
	}
	ctx := t.Context()
	app, err := notes.NewHTTP(pool, nil, providerOrigin)
	if err != nil {
		t.Fatal(err)
	}
	app, err = app.WithProvider(scenario)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Close(context.Background()) })
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	service, err := auth.New(pool, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := service.Register(ctx, scenario.Owner.Name, scenario.Owner.Email, scenario.Owner.Password)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := service.Register(ctx, scenario.Peer.Name, scenario.Peer.Email, scenario.Peer.Password)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte(owner.Token))
	if _, err := pool.ExecContext(ctx, `UPDATE db3_go_sessions SET issued_at=TIMESTAMPADD(MINUTE, ?, UTC_TIMESTAMP(6)) WHERE token_digest=?`, -scenario.StaleMinutes, digest[:]); err != nil {
		t.Fatal(err)
	}
	verifyProviders(t, app.Handler(), scenario, owner.Token, peer.Token)
	if _, err := pool.ExecContext(ctx, `UPDATE db3_go_sessions SET issued_at=NULL WHERE token_digest=?`, digest[:]); err != nil {
		t.Fatal(err)
	}
	legacy := providerRequest(ctx, app.Handler(), "GET", providerRoute, owner.Token, providerOrigin, nil)
	if legacy.Code != 200 {
		t.Fatal("legacy session lost ordinary account access")
	}
	blocked := providerRequest(ctx, app.Handler(), "POST", providerRoute+"/"+scenario.Name, owner.Token, providerOrigin,
		map[string]string{"credential": "owner-proof"})
	if blocked.Code != 401 {
		t.Fatal("a session without an issuance timestamp authorized a provider change")
	}
}

// verifyProviders runs the shared case against the normal Notes router and cookie checks.
func verifyProviders(t *testing.T, handler http.Handler, scenario providerScenario, stale, peer string) {
	t.Helper()
	external, signIn := providerRoute+"/"+scenario.Name, "/api/auth/sign-in/"+scenario.Name
	// Validates the status and cache policy before handing the response to the scenario.
	call := func(method, route, cookie string, data map[string]string, status int) *httptest.ResponseRecorder {
		t.Helper()
		response := providerRequest(t.Context(), handler, method, route, cookie, providerOrigin, data)
		if response.Code != status || response.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s returned %d, expected %d and a private response", method, route, response.Code, status)
		}
		return response
	}
	// Verifies the error envelope without printing any submitted credentials.
	message := func(response *httptest.ResponseRecorder, name string) {
		t.Helper()
		var body map[string]string
		if json.Unmarshal(response.Body.Bytes(), &body) != nil || body["message"] != scenario.Responses[name]["message"] || len(body) != 1 {
			t.Fatalf("unexpected provider response for %s", name)
		}
	}
	// Collects a signed-in account's safe summaries.
	list := func(cookie string) []auth.ProviderSummary {
		t.Helper()
		return decodeProviderResponse[struct{ Providers []auth.ProviderSummary }](t, call("GET", providerRoute, cookie, nil, 200)).Providers
	}
	// Submits only the signed provider credential given by the fixture.
	proof := func(value string) map[string]string { return map[string]string{"credential": value} }
	ownerProof := proof("owner-proof")
	call("GET", providerRoute, "", nil, 401)
	conflict := call("POST", signIn, "", ownerProof, 409)
	message(conflict, "conflict")
	if conflict.Header().Get("Set-Cookie") != "" || len(list(stale)) != 1 {
		t.Fatal("unlinked sign-in changed bearer state")
	}
	message(call("POST", external, stale, ownerProof, 401), "stale")
	owner := providerCookie(t, call("POST", "/api/login", "", map[string]string{"email": scenario.Owner.Email, "password": scenario.Owner.Password}, 200))
	foreign := providerRequest(t.Context(), handler, "POST", external, owner, scenario.ForeignOrigin, ownerProof)
	if foreign.Code != 403 {
		t.Fatal("cross-origin provider link was accepted")
	}
	call("POST", external, owner, proof(scenario.AbsentProof), 401)
	// Records the settings-safe projection returned by a successful link.
	link := func() auth.ProviderSummary {
		t.Helper()
		response := call("POST", external, owner, ownerProof, 200)
		return decodeProviderResponse[struct{ Provider auth.ProviderSummary }](t, response).Provider
	}
	first, duplicate := link(), link()
	if first.ID == "" || first.Provider != scenario.Name || first.Email == nil || *first.Email != scenario.Owner.Email || duplicate.ID != first.ID {
		t.Fatal("provider linking did not preserve its public identity on replay")
	}
	message(call("POST", external, peer, ownerProof, 409), "conflict")
	message(call("POST", external, owner, proof("second-subject-proof"), 409), "conflict")
	message(call("DELETE", providerRoute+"/"+first.ID, peer, nil, 404), "missing")
	call("POST", signIn, "", proof("colliding-email-proof"), 409)
	updated := providerCookie(t, call("POST", signIn, "", proof("updated-proof"), 200))
	settings := list(updated)
	if len(settings) != 2 || settings[0].ID != first.ID || settings[0].Email == nil || *settings[0].Email != scenario.Peer.Email ||
		settings[1].Provider != "password" || settings[1].Email == nil || *settings[1].Email != scenario.Owner.Email {
		t.Fatal("the verified subject did not reach the original account after its provider email changed")
	}
	call("DELETE", providerRoute+"/"+first.ID, owner, nil, 200)
	call("POST", signIn, "", ownerProof, 409)
	restored := link()
	removals := make(chan *httptest.ResponseRecorder, 2)
	for _, id := range []string{"password", restored.ID} {
		go func() {
			removals <- providerRequest(t.Context(), handler, "DELETE", providerRoute+"/"+id, owner, providerOrigin, nil)
		}()
	}
	codes := make([]int, 0, 2)
	for range 2 {
		response := <-removals
		codes = append(codes, response.Code)
		if response.Code == 409 {
			message(response, "last")
		}
	}
	slices.Sort(codes)
	if !slices.Equal(codes, []int{200, 409}) || len(list(owner)) != 1 {
		t.Fatalf("competing removals did not preserve one sign-in method: %v", codes)
	}
	registrations := make(chan *httptest.ResponseRecorder, 2)
	for range 2 {
		go func() {
			registrations <- providerRequest(t.Context(), handler, "POST", signIn, "", providerOrigin, proof("new-subject-proof"))
		}()
	}
	incoming := providerCookie(t, <-registrations)
	other := providerCookie(t, <-registrations)
	settings, second := list(incoming), list(other)
	if len(settings) != 1 || len(second) != 1 || settings[0].ID != second[0].ID {
		t.Fatal("concurrent external registration did not converge on the same account")
	}
	message(call("DELETE", providerRoute+"/"+settings[0].ID, incoming, nil, 409), "last")
	call("POST", providerRoute+"/password", incoming, map[string]string{"password": scenario.NewPassword}, 200)
	call("POST", providerRoute+"/password", incoming, map[string]string{"password": scenario.Owner.Password}, 409)
	call("POST", "/api/login", "", map[string]string{"email": scenario.Proofs["new-subject-proof"].Email, "password": scenario.NewPassword}, 200)
}

// providerRequest drives the real HTTP handler with a selected origin and opaque session.
func providerRequest(ctx context.Context, handler http.Handler, method, route, token, origin string, body map[string]string) *httptest.ResponseRecorder {
	payload, _ := json.Marshal(body)
	request := httptest.NewRequest(method, providerOrigin+route, strings.NewReader(string(payload))).WithContext(ctx)
	request.Header.Set("Origin", origin)
	request.Header.Set("Content-Type", "application/json")
	if token != "" {
		request.AddCookie(&http.Cookie{Name: "db3_session", Value: token})
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

// providerCookie checks that the associated sign-in issued a cookie.
func providerCookie(t *testing.T, response *httptest.ResponseRecorder) string {
	t.Helper()
	cookies := response.Result().Cookies()
	if response.Code != 200 || len(cookies) != 1 || !cookies[0].HttpOnly {
		t.Fatalf("provider sign-in returned %d without a valid cookie", response.Code)
	}
	return cookies[0].Value
}

// decodeProviderResponse decodes a settings response without logging its private fields.
func decodeProviderResponse[T any](t *testing.T, response *httptest.ResponseRecorder) T {
	t.Helper()
	var body T
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	return body
}
