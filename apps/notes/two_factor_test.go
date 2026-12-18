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
	"github.com/db3ai/framework-go/security"
	"github.com/go-sql-driver/mysql"
)

const factorSettings = "/api/account/two-factor"
const factorCompletion = "/api/login/two-factor"

type factorCase struct {
	Account                            struct{ Name, Email, Password string }
	Provider                           struct{ Name, Credential, Subject string }
	ReplacementPassword, ForeignOrigin string
	WrongCode                          string
	RecoveryCodes, MaxFailedAttempts   int
	Messages                           struct{ Expired, Limited string }
}

// TestTwoFactor exercises authenticator setup and real bearer issuance through local Notes routes.
func TestTwoFactor(t *testing.T) {
	dsn, contracts := os.Getenv("DB3_TEST_DSN"), os.Getenv("DB3_CONTRACTS_DIR")
	if dsn == "" || contracts == "" {
		t.Skip("requires a disposable database and the shared fixture")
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
	fixture := readFactorCase(t, contracts)
	ctx := t.Context()
	app, err := notes.NewHTTP(pool, nil, providerOrigin)
	if err != nil {
		t.Fatal(err)
	}
	key, err := security.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	cipher, err := security.EncryptionFromKey(key)
	if err != nil {
		t.Fatal(err)
	}
	app, err = app.WithTwoFactor(cipher).WithProvider(providerScenario{
		Name:   fixture.Provider.Name,
		Proofs: map[string]auth.ProviderProfile{fixture.Provider.Credential: {Subject: fixture.Provider.Subject, Email: fixture.Account.Email}},
	})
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
	owner, err := service.Register(ctx, fixture.Account.Name, fixture.Account.Email, fixture.Account.Password)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte(owner.Token))
	if _, err := pool.ExecContext(ctx, `UPDATE db3_go_sessions SET issued_at=TIMESTAMPADD(MINUTE,-16,UTC_TIMESTAMP(6)) WHERE token_digest=?`, digest[:]); err != nil {
		t.Fatal(err)
	}
	// Issues the same private credential the normal password-recovery service delivers.
	resetProof := func() string {
		t.Helper()
		proof, err := service.CreatePasswordResetToken(ctx, owner.User)
		if err != nil {
			t.Fatal(err)
		}
		return proof.Token
	}
	verifyFactor(t, app.Handler(), fixture, owner.Token, resetProof)
	var sealed, hashes string
	if err := pool.QueryRowContext(ctx, `SELECT secret,recovery_codes FROM db3_go_two_factor WHERE user_id=?`, owner.User.ID).Scan(&sealed, &hashes); err != nil {
		t.Fatal(err)
	}
	assertStoredFactor(t, sealed, hashes, fixture.RecoveryCodes)
}

// readFactorCase isolates fixture identities so repeated runs can reuse a disposable schema.
func readFactorCase(t *testing.T, directory string) factorCase {
	t.Helper()
	var fixture factorCase
	data, err := os.ReadFile(filepath.Join(directory, "fixtures", "two-factor-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	suffix, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	fixture.Account.Email = strings.Replace(fixture.Account.Email, "@", "-"+strings.ToLower(suffix)+"@", 1)
	fixture.Provider.Subject += suffix
	return fixture
}

// verifyFactor drives the same one-time authenticator and recovery case as the other editions.
func verifyFactor(t *testing.T, handler http.Handler, fixture factorCase, stale string, resetProof func() string) {
	t.Helper()
	ctx := t.Context()
	// Dispatches a private Notes request and verifies its expected status.
	call := func(method, route string, status int, session string, body map[string]string) *httptest.ResponseRecorder {
		t.Helper()
		reply := providerRequest(ctx, handler, method, route, session, providerOrigin, body)
		if reply.Code != status || reply.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s returned %d, want %d and no-store", method, route, reply.Code, status)
		}
		return reply
	}
	password := map[string]string{"email": fixture.Account.Email, "password": fixture.Account.Password}
	replacement := map[string]string{"email": fixture.Account.Email, "password": fixture.ReplacementPassword}
	external := map[string]string{"credential": fixture.Provider.Credential}
	providerLogin := "/api/auth/sign-in/" + fixture.Provider.Name
	// Extracts the sealed continuation and verifies that primary proof alone did not mint a cookie.
	pending := func(route string, primary map[string]string) string {
		t.Helper()
		reply := call("POST", route, 200, "", primary)
		if reply.Header().Get("Set-Cookie") != "" {
			t.Fatal("primary proof released a session before factor verification")
		}
		challenge := decodeProviderResponse[struct{ TwoFactor string }](t, reply).TwoFactor
		if !strings.HasPrefix(challenge, "security:1:aes-256-gcm:") {
			t.Fatal("expected a sealed pending sign-in")
		}
		return challenge
	}
	// Starts enrollment and checks the standard scanner address.
	enroll := func(session string) string {
		t.Helper()
		setup := decodeProviderResponse[auth.TwoFactorSetup](t, call("POST", factorSettings+"/start", 200, session, nil))
		if len(setup.Secret) != 32 || !strings.HasPrefix(setup.URI, "otpauth://totp/db3%20Notes%3A") || !strings.Contains(setup.URI, "?secret="+setup.Secret+"&issuer=db3%20Notes&algorithm=SHA1&digits=6&period=30") {
			t.Fatal("invalid authenticator settings")
		}
		return setup.Secret
	}
	// Produces the independent client code for the current or adjacent time step.
	codeAt := func(seed string, offset int64) string {
		t.Helper()
		code, err := auth.TOTPCode(seed, time.Now().Unix()/30+offset)
		if err != nil {
			t.Fatal(err)
		}
		return code
	}
	// Supplies the exact second-factor redemption payload.
	complete := func(challenge, code string) map[string]string {
		return map[string]string{"challenge": challenge, "code": code}
	}
	call("GET", factorSettings, 401, "", nil)
	call("POST", factorSettings+"/start", 401, stale, nil)
	owner := providerCookie(t, call("POST", "/api/login", 200, "", password))
	if providerRequest(ctx, handler, "POST", factorSettings+"/start", owner, fixture.ForeignOrigin, nil).Code != 403 {
		t.Fatal("a foreign origin was allowed to start enrollment")
	}
	call("POST", providerRoute+"/"+fixture.Provider.Name, 200, owner, external)
	seed := enroll(owner)
	status := decodeProviderResponse[auth.TwoFactorStatus](t, call("GET", factorSettings, 200, owner, nil))
	if status.Enabled || status.RecoveryCodesLeft != 0 {
		t.Fatal("an unconfirmed setup changed sign-in policy")
	}
	providerCookie(t, call("POST", "/api/login", 200, "", password))
	call("POST", factorSettings+"/confirm", 400, owner, map[string]string{"code": fixture.WrongCode})
	setupCode := map[string]string{"code": codeAt(seed, 0)}
	confirmed, _ := raceFactor(t, handler, factorSettings+"/confirm", owner, setupCode, setupCode, 400)
	initial := decodeProviderResponse[struct{ RecoveryCodes []string }](t, confirmed).RecoveryCodes
	assertFactorCodes(t, initial, fixture.RecoveryCodes)
	call("POST", factorSettings+"/start", 409, owner, nil)
	first, second := pending("/api/login", password), pending(providerLogin, external)
	authenticator := codeAt(seed, 1)
	redemption, rejected := raceFactor(t, handler, factorCompletion, "", complete(first, authenticator), complete(first, authenticator), 401)
	assertFactorMessage(t, rejected, fixture.Messages.Expired)
	current := providerCookie(t, redemption)
	call("GET", "/api/notes/stats", 200, current, nil)
	call("POST", factorCompletion, 401, "", complete(second, authenticator))
	third := pending("/api/login", password)
	recovery := strings.ReplaceAll(strings.ToUpper(initial[0]), "-", " ")
	raceFactor(t, handler, factorCompletion, "", complete(second, recovery), complete(third, recovery), 401)
	status = decodeProviderResponse[auth.TwoFactorStatus](t, call("GET", factorSettings, 200, current, nil))
	if !status.Enabled || status.RecoveryCodesLeft != fixture.RecoveryCodes-1 {
		t.Fatal("one recovery code must be consumed across competing challenges")
	}
	rotated := decodeProviderResponse[struct{ RecoveryCodes []string }](t, call("POST", factorSettings+"/recovery-codes", 200, current, map[string]string{"code": initial[1]})).RecoveryCodes
	assertFactorCodes(t, rotated, fixture.RecoveryCodes)
	call("POST", factorSettings+"/disable", 400, owner, map[string]string{"code": initial[2]})
	beforeUnlink := pending(providerLogin, external)
	call("DELETE", providerRoute+"/"+fixture.Provider.Name, 200, current, nil)
	assertFactorMessage(t, call("POST", factorCompletion, 401, "", complete(beforeUnlink, rotated[0])), fixture.Messages.Expired)
	call("POST", providerRoute+"/"+fixture.Provider.Name, 200, current, external)
	beforeReset := pending("/api/login", password)
	call("POST", "/api/password/reset", 200, "", map[string]string{"token": resetProof(), "password": fixture.ReplacementPassword})
	assertFactorMessage(t, call("POST", factorCompletion, 401, "", complete(beforeReset, rotated[0])), fixture.Messages.Expired)
	call("GET", factorSettings, 401, current, nil)
	afterReset := pending("/api/login", replacement)
	active := providerCookie(t, call("POST", factorCompletion, 200, "", complete(afterReset, rotated[0])))
	beforeDisable := pending(providerLogin, external)
	call("POST", factorSettings+"/disable", 200, active, map[string]string{"code": rotated[1]})
	assertFactorMessage(t, call("POST", factorCompletion, 401, "", complete(beforeDisable, rotated[2])), fixture.Messages.Expired)
	fresh := providerCookie(t, call("POST", "/api/login", 200, "", replacement))
	seed = enroll(fresh)
	activeCodes := decodeProviderResponse[struct{ RecoveryCodes []string }](t, call("POST", factorSettings+"/confirm", 200, fresh, map[string]string{"code": codeAt(seed, 0)})).RecoveryCodes
	guess := pending("/api/login", replacement)
	for range fixture.MaxFailedAttempts {
		call("POST", factorCompletion, 401, "", complete(guess, fixture.WrongCode))
	}
	retried := pending(providerLogin, external)
	assertFactorMessage(t, call("POST", factorCompletion, 429, "", complete(retried, activeCodes[0])), fixture.Messages.Limited)
}

// raceFactor captures two genuinely concurrent requests and checks that only one commits.
func raceFactor(t *testing.T, handler http.Handler, route, session string, first, second map[string]string, rejection int) (*httptest.ResponseRecorder, *httptest.ResponseRecorder) {
	t.Helper()
	replies := make(chan *httptest.ResponseRecorder, 2)
	for _, fields := range []map[string]string{first, second} {
		go func() {
			replies <- providerRequest(t.Context(), handler, "POST", route, session, providerOrigin, fields)
		}()
	}
	accepted, rejected := <-replies, <-replies
	if rejected.Code == 200 {
		accepted, rejected = rejected, accepted
	}
	if accepted.Code != 200 || rejected.Code != rejection || rejected.Header().Get("Set-Cookie") != "" {
		t.Fatalf("expected one factor success and one refusal, got %d and %d", accepted.Code, rejected.Code)
	}
	return accepted, rejected
}

// assertFactorMessage checks the public reason without printing the credential.
func assertFactorMessage(t *testing.T, response *httptest.ResponseRecorder, message string) {
	t.Helper()
	if decodeProviderResponse[struct{ Message string }](t, response).Message != message {
		t.Fatal("unexpected public refusal for a two-factor request")
	}
}

// assertFactorCodes checks the distinct 80-bit recovery encodings.
func assertFactorCodes(t *testing.T, codes []string, count int) {
	t.Helper()
	ordered := slices.Clone(codes)
	slices.Sort(ordered)
	if len(codes) != count || len(slices.Compact(ordered)) != count {
		t.Fatal("expected distinct recovery codes")
	}
	for _, code := range codes {
		if len(code) != 19 || strings.Count(code, "-") != 3 {
			t.Fatal("invalid recovery-code encoding")
		}
	}
}

// assertStoredFactor checks that the seed is sealed and only recovery hashes are persisted.
func assertStoredFactor(t *testing.T, sealed, encoded string, count int) {
	t.Helper()
	var hashes []string
	if !strings.HasPrefix(sealed, "security:1:aes-256-gcm:") || json.Unmarshal([]byte(encoded), &hashes) != nil || len(hashes) != count {
		t.Fatal("invalid persisted authenticator storage")
	}
	for _, hash := range hashes {
		if len(hash) != 64 {
			t.Fatal("a recovery credential was not hashed")
		}
	}
}
