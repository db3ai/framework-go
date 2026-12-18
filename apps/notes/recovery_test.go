package notes_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/go-sql-driver/mysql"
)

const recoveryRoute = "/api/password/reset"
const recoveryOrigin = "https://localhost:3000"
const forgotRoute = "/api/password/forgot"

type recoveryAccount struct {
	Name     string
	Email    string
	Password string
}

// TestPasswordRecovery requests, privately delivers and redeems a recovery proof through Notes.
func TestPasswordRecovery(t *testing.T) {
	dsn, root := os.Getenv("DB3_TEST_DSN"), os.Getenv("DB3_CONTRACTS_DIR")
	if dsn == "" || root == "" {
		t.Skip("set the disposable database and shared contract directory")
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
	var scenario struct {
		Owner, Peer                          recoveryAccount
		ReplacementPassword, InvalidPassword string
		UnknownEmail, InvalidEmail           string
		AcceptedRequest                      map[string]bool
		UntrustedOrigin                      string
		InvalidProof                         map[string]string
	}
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "password-recovery.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &scenario); err != nil {
		t.Fatal(err)
	}
	key, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	scenario.Owner.Email = strings.Replace(scenario.Owner.Email, "@", "-"+strings.ToLower(key)+"@", 1)
	scenario.Peer.Email = strings.Replace(scenario.Peer.Email, "@", "-"+strings.ToLower(key)+"@", 1)
	scenario.UnknownEmail = strings.Replace(scenario.UnknownEmail, "@", "-"+strings.ToLower(key)+"@", 1)
	ctx := t.Context()
	app, err := notes.NewHTTP(pool, nil, recoveryOrigin)
	if err != nil {
		t.Fatal(err)
	}
	outbox := filepath.Join(t.TempDir(), "outbox")
	app, err = app.WithRecoveryOutbox(outbox)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := app.Close(cleanup); err != nil {
			t.Error(err)
		}
	})
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	users, err := auth.New(pool, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := users.Register(ctx, scenario.Owner.Name, scenario.Owner.Email, scenario.Owner.Password)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := users.Register(ctx, scenario.Peer.Name, scenario.Peer.Email, scenario.Peer.Password); err != nil {
		t.Fatal(err)
	}
	handler := app.Handler()
	// Send a request through the Notes router with the test's trusted origin and cookie.
	send := func(method, path, payload string, cookie *http.Cookie, status int) *httptest.ResponseRecorder {
		t.Helper()
		response := callRecovery(ctx, handler, method, path, payload, recoveryOrigin, cookie)
		if response.Code != status {
			t.Fatalf("%s %s returned %d, expected %d", method, path, response.Code, status)
		}
		return response
	}
	// Sign in through the normal app route with separate client cookies.
	login := func(account recoveryAccount, password string, status int) *http.Cookie {
		t.Helper()
		response := send("POST", "/api/login",
			recoveryBody(map[string]string{"email": account.Email, "password": password}), nil, status)
		if status != 200 {
			return nil
		}
		return response.Result().Cookies()[0]
	}
	firstSession := login(scenario.Owner, scenario.Owner.Password, 200)
	secondSession := login(scenario.Owner, scenario.Owner.Password, 200)
	peerSession := login(scenario.Peer, scenario.Peer.Password, 200)
	account, found, err := users.FindByEmail(ctx, strings.ToUpper(scenario.Owner.Email))
	if err != nil || !found || account.ID != owner.User.ID {
		t.Fatalf("canonical recovery account was not resolved: %v", err)
	}

	// Issue test proofs through the framework API used by an application's recovery channel.
	issue := func() string {
		t.Helper()
		result, err := users.CreatePasswordResetToken(ctx, account)
		if err != nil {
			t.Fatal(err)
		}
		return result.Token
	}
	expired := issue()
	if _, err := pool.ExecContext(ctx, "UPDATE db3_go_password_reset_tokens SET expires_at=UTC_TIMESTAMP(6) WHERE user_id=?", owner.User.ID); err != nil {
		t.Fatal(err)
	}
	left := deliverRequestedProof(t, app, handler, outbox, scenario.Owner.Email, scenario.UnknownEmail,
		scenario.InvalidEmail, scenario.UntrustedOrigin, scenario.AcceptedRequest)
	right := issue()
	expiredBody := recoveryBody(map[string]string{"token": expired, "password": scenario.ReplacementPassword})
	assertInvalidProof(t, send("POST", recoveryRoute, expiredBody, nil, 400), scenario.InvalidProof)
	wrongAccount := recoveryBody(map[string]string{
		"token": left, "email": scenario.Peer.Email, "password": scenario.ReplacementPassword,
	})
	assertInvalidProof(t, send("POST", recoveryRoute, wrongAccount, nil, 400), scenario.InvalidProof)
	short := recoveryBody(map[string]string{"token": left, "password": scenario.InvalidPassword})
	send("POST", recoveryRoute, short, nil, 400)
	valid := recoveryBody(map[string]string{
		"token": left, "email": strings.ToUpper(scenario.Owner.Email), "password": scenario.ReplacementPassword,
	})
	blocked := httptest.NewRequest("POST", recoveryRoute, strings.NewReader(valid)).WithContext(ctx)
	blocked.Header.Set("Origin", scenario.UntrustedOrigin)
	rejected := httptest.NewRecorder()
	handler.ServeHTTP(rejected, blocked)
	if rejected.Code != 403 {
		t.Fatalf("untrusted origin got status %d", rejected.Code)
	}
	// Fail the last write of the reset transaction. Both issued proofs and
	// sessions must still be usable after SQL rolls the whole operation back.
	trigger := "test_reset_" + strings.ToLower(key)
	statement := "CREATE TRIGGER " + trigger + " BEFORE UPDATE ON db3_go_sessions FOR EACH ROW " +
		"BEGIN IF OLD.user_id='" + owner.User.ID + "' AND OLD.revoked_at IS NULL AND NEW.revoked_at IS NOT NULL THEN " +
		"SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='test session revocation failure'; END IF; END"
	if _, err := pool.ExecContext(ctx, statement); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, err := pool.ExecContext(cleanup, "DROP TRIGGER IF EXISTS "+trigger); err != nil {
			t.Error(err)
		}
	})
	send("POST", recoveryRoute, valid, nil, 500)
	if _, err := pool.ExecContext(ctx, "DROP TRIGGER "+trigger); err != nil {
		t.Fatal(err)
	}
	afterRollback := login(scenario.Owner, scenario.Owner.Password, 200)
	for _, cookie := range []*http.Cookie{firstSession, secondSession, afterRollback, peerSession} {
		send("GET", "/api/notes/stats", "", cookie, 200)
	}
	other := recoveryBody(map[string]string{"token": right, "password": scenario.ReplacementPassword})
	results := make(chan *httptest.ResponseRecorder, 2)
	for _, payload := range []string{valid, other} {
		go func() {
			request := httptest.NewRequest("POST", recoveryRoute, strings.NewReader(payload)).WithContext(ctx)
			request.Header.Set("Origin", recoveryOrigin)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			results <- response
		}()
	}
	succeeded := 0
	for range 2 {
		result := <-results
		if result.Header().Get("Set-Cookie") != "" || result.Header().Get("Cache-Control") != "no-store" {
			t.Fatal("recovery response granted a session or allowed caching")
		}
		if result.Code == 200 {
			succeeded++
			if strings.TrimSpace(result.Body.String()) != `{"ok":true}` {
				t.Fatal("reset success leaked account data")
			}
		} else {
			assertInvalidProof(t, result, scenario.InvalidProof)
		}
	}
	if succeeded != 1 {
		t.Fatalf("competing reset attempts succeeded %d times", succeeded)
	}
	for _, payload := range []string{valid, other} {
		assertInvalidProof(t, send("POST", recoveryRoute, payload, nil, 400), scenario.InvalidProof)
	}
	send("GET", "/api/notes/stats", "", firstSession, 401)
	send("GET", "/api/notes/stats", "", secondSession, 401)
	send("GET", "/api/notes/stats", "", afterRollback, 401)
	send("GET", "/api/notes/stats", "", peerSession, 200)
	login(scenario.Owner, scenario.Owner.Password, 401)
	recovered := login(scenario.Owner, scenario.ReplacementPassword, 200)
	send("GET", "/api/notes/stats", "", recovered, 200)
}

// deliverRequestedProof exercises account-neutral acceptance and the real private delivery worker.
func deliverRequestedProof(t *testing.T, app *notes.HTTP, handler http.Handler, outbox, known, unknown, invalid, untrusted string, accepted map[string]bool) string {
	t.Helper()
	ctx := t.Context()
	// Post an address without attaching an authenticated session.
	request := func(email, origin string) *httptest.ResponseRecorder {
		return callRecovery(ctx, handler, "POST", forgotRoute, recoveryBody(map[string]string{"email": email}), origin, nil)
	}
	if request(known, untrusted).Code != 403 || request(invalid, recoveryOrigin).Code != 400 {
		t.Fatal("the recovery request did not enforce the origin and address boundaries")
	}
	responses := make(chan *httptest.ResponseRecorder, 3)
	for _, email := range []string{known, "  " + strings.ToUpper(known) + "  ", unknown} {
		go func() { responses <- request(email, recoveryOrigin) }()
	}
	for range 3 {
		response := <-responses
		var result map[string]bool
		if response.Code != 202 || json.Unmarshal(response.Body.Bytes(), &result) != nil || !reflect.DeepEqual(result, accepted) ||
			response.Header().Get("Set-Cookie") != "" || response.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("unexpected recovery acknowledgement with status %d", response.Code)
		}
	}
	if files, err := os.ReadDir(outbox); err != nil || len(files) != 0 {
		t.Fatal("receipt appeared before the worker processed a request")
	}
	for range 2 {
		if processed, err := app.WorkRecoveryJob(ctx); err != nil || !processed {
			t.Fatalf("expected one admitted job per canonical address: %v", err)
		}
	}
	if processed, err := app.WorkRecoveryJob(ctx); err != nil || processed {
		t.Fatalf("the duplicate request enqueued a third delivery: %v", err)
	}
	files, err := os.ReadDir(outbox)
	if err != nil || len(files) != 1 {
		t.Fatal("expected one private delivery")
	}
	info, err := files[0].Info()
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatal("the recovery proof was not stored privately")
	}
	data, err := os.ReadFile(filepath.Join(outbox, files[0].Name()))
	var message struct {
		To, Token string
		ExpiresAt int64
	}
	if err != nil || json.Unmarshal(data, &message) != nil || message.To != known || message.Token == "" || message.ExpiresAt <= time.Now().UnixMilli() {
		t.Fatal("the private receipt did not contain the expected audience and expiry")
	}
	return message.Token
}

// callRecovery dispatches an owned test request through the same router as the running application.
func callRecovery(ctx context.Context, handler http.Handler, method, path, payload, origin string, cookie *http.Cookie) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, recoveryOrigin+path, strings.NewReader(payload)).WithContext(ctx)
	request.Header.Set("Origin", origin)
	if cookie != nil {
		request.AddCookie(cookie)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder
}

// assertInvalidProof ensures the HTTP boundary reports the same message for all unavailable tokens.
func assertInvalidProof(t *testing.T, response *httptest.ResponseRecorder, expected map[string]string) {
	t.Helper()
	var actual map[string]string
	if response.Code != 400 || json.Unmarshal(response.Body.Bytes(), &actual) != nil || !reflect.DeepEqual(actual, expected) {
		t.Fatalf("unavailable recovery returned %d or an unexpected error envelope", response.Code)
	}
}

// recoveryBody encodes the fixture's string-valued request fields.
func recoveryBody(fields map[string]string) string {
	data, _ := json.Marshal(fields)
	return string(data)
}
