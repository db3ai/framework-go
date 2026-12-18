package auth

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/internal/testdb"
)

// TestSharedSessionDeadlines verifies the same persisted bearer expiry cases as the other editions.
func TestSharedSessionDeadlines(t *testing.T) {
	contracts := os.Getenv("DB3_CONTRACTS_DIR")
	if contracts == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared session expiry case")
	}
	var fixture struct {
		Version    int       `json:"version"`
		RelativeMS int64     `json:"relativeMs"`
		AbsoluteAt time.Time `json:"absoluteAt"`
		ExpiredAt  time.Time `json:"expiredAt"`
	}
	raw, err := os.ReadFile(filepath.Join(contracts, "fixtures", "session-expiry-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &fixture); err != nil || fixture.Version != 1 {
		t.Fatalf("load the version 1 session expiry fixture: %v", err)
	}
	ctx := t.Context()
	service, err := New(testdb.Open(t, "auth_deadlines"), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	owner, err := service.Register(ctx, "Session fixture owner", "session-deadline@example.test", "Session deadline fixture password!")
	if err != nil {
		t.Fatal(err)
	}
	lifetime := time.Duration(fixture.RelativeMS) * time.Millisecond
	fixed, err := service.CreateToken(WithSessionOptions(ctx, SessionOptions{ExpiresAt: &fixture.AbsoluteAt, ExpiresIn: &lifetime}), owner.User)
	if err != nil || !fixed.ExpiresAt.Equal(fixture.AbsoluteAt) {
		t.Fatalf("the absolute deadline must override the lifetime: %v", err)
	}
	start := time.Now().Truncate(time.Microsecond)
	relative, err := service.CreateToken(WithSessionOptions(ctx, SessionOptions{ExpiresIn: &lifetime}), owner.User)
	if err != nil || relative.ExpiresAt.Before(start.Add(lifetime)) || relative.ExpiresAt.After(time.Now().Add(lifetime)) {
		t.Fatalf("the requested lifetime must determine expiry: %v", err)
	}
	timeless, err := service.CreateToken(WithSessionOptions(ctx, SessionOptions{ExpiresAt: &time.Time{}, ExpiresIn: &lifetime}), owner.User)
	if err != nil || !timeless.ExpiresAt.IsZero() {
		t.Fatalf("explicit absence of expiry must override the lifetime: %v", err)
	}
	expired, err := service.CreateToken(WithSessionOptions(ctx, SessionOptions{ExpiresAt: &fixture.ExpiredAt}), owner.User)
	if err != nil {
		t.Fatal(err)
	}
	for _, session := range []Session{fixed, relative, timeless} {
		if account, err := service.Authenticate(ctx, session.Token); err != nil || account.ID != owner.User.ID {
			t.Fatalf("the active bearer must resolve its owner: %v", err)
		}
	}
	if _, err := service.Authenticate(ctx, expired.Token); !errors.Is(err, ErrSession) {
		t.Fatalf("the expired bearer must be refused: %v", err)
	}
	sessions, err := service.TokensFor(ctx, owner.User)
	if err != nil {
		t.Fatal(err)
	}
	deadlines := make(map[string]*string, len(sessions))
	for _, session := range sessions {
		deadlines[session.ID] = session.ExpiresAt
	}
	if textOrEmpty(deadlines[fixed.ID]) != fixture.AbsoluteAt.UTC().Format("2006-01-02T15:04:05.000Z") {
		t.Fatal("the device inventory must report the stored fixed deadline in UTC")
	}
	if deadline, active := deadlines[timeless.ID]; !active || deadline != nil {
		t.Fatal("the device inventory must report the active session without an expiry")
	}
	if _, active := deadlines[expired.ID]; active {
		t.Fatal("the device inventory must exclude the expired session")
	}
	if revoked, err := service.RevokeToken(ctx, owner.User, timeless.ID); err != nil || !revoked {
		t.Fatalf("the session without expiry must still be revocable: %v", err)
	}
	if _, err := service.Authenticate(ctx, timeless.Token); !errors.Is(err, ErrSession) {
		t.Fatalf("the revoked bearer must be refused: %v", err)
	}
}

// TestTrustedSessionIssuance exercises the explicit session policy through the real Auth store.
func TestTrustedSessionIssuance(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t, "auth_issuer")
	service, err := New(pool, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	const password = "Fixture trusted issuance password!"
	first, err := service.Register(ctx, "Trusted fixture identity", "auth-issuer@example.test", password)
	if err != nil {
		t.Fatal(err)
	}
	relative := 5 * time.Minute
	deadline := time.Now().Add(time.Hour).In(time.FixedZone("fixture", 2*60*60)).Truncate(time.Millisecond)
	options := SessionOptions{ExpiresAt: &deadline, ExpiresIn: &relative, Name: "Trusted device", UserAgent: "iPhone Safari/605.1"}
	issued, err := service.CreateToken(WithSessionOptions(ctx, options), User{ID: first.User.ID})
	if err != nil || !issued.ExpiresAt.Equal(deadline) || issued.User != first.User || issued.ID == first.ID || !issued.NewDevice {
		t.Fatalf("issuance must reload the account and apply the current device and deadline: %v", err)
	}
	digest := sha256.Sum256([]byte(issued.Token))
	var saved []byte
	if err := pool.QueryRowContext(ctx, "SELECT token_digest FROM db3_go_sessions WHERE session_id=?", issued.ID).Scan(&saved); err != nil || string(saved) != string(digest[:]) {
		t.Fatalf("the bearer must be stored as a digest: %v", err)
	}
	options.ExpiresAt = nil
	begin := time.Now().UTC().Truncate(time.Microsecond)
	relativeSession, err := service.CreateToken(WithSessionOptions(ctx, options), first.User)
	if err != nil || relativeSession.NewDevice || relativeSession.ExpiresAt.Before(begin.Add(relative)) ||
		relativeSession.ExpiresAt.After(time.Now().Add(relative)) {
		t.Fatalf("the requested lifetime and known device must be retained: %v", err)
	}
	options.ExpiresAt = &time.Time{}
	longLived, err := service.CreateToken(WithSessionOptions(ctx, options), first.User)
	if err != nil || !longLived.ExpiresAt.IsZero() {
		t.Fatalf("an explicit absence of expiry must be retained: %v", err)
	}
	if account, err := service.Authenticate(ctx, longLived.Token); err != nil || account.ID != first.User.ID {
		t.Fatalf("the non-expiring session must authenticate the owner: %v", err)
	}
	list, err := service.TokensFor(ctx, first.User)
	if err != nil || len(list) != 4 {
		t.Fatalf("the active sessions must include the trusted issuances: %v", err)
	}
	for _, session := range list {
		if session.ID == longLived.ID && session.ExpiresAt != nil {
			t.Fatal("device settings must report an absent expiry")
		}
		if session.ID == issued.ID && (textOrEmpty(session.Name) != options.Name ||
			textOrEmpty(session.Browser) != "Safari" || textOrEmpty(session.OperatingSystem) != "iOS") {
			t.Fatal("device settings must include issued metadata")
		}
	}
	if revoked, err := service.RevokeToken(ctx, first.User, longLived.ID); err != nil || !revoked {
		t.Fatalf("the non-expiring session must be revocable: %v", err)
	}
	var legacyActive bool
	err = pool.QueryRowContext(ctx, "SELECT expires_at > UTC_TIMESTAMP(6) FROM db3_go_sessions WHERE session_id=?", longLived.ID).Scan(&legacyActive)
	if err != nil || legacyActive {
		t.Fatalf("the legacy expiry check must also reject the revoked token: %v", err)
	}
	caller := AuthenticatedSession{User: first.User, ID: longLived.ID}
	if _, changed, err := service.ChangePasswordAndCreateToken(ctx, caller, password, "Refused replacement credential!"); !errors.Is(err, ErrSession) || changed {
		t.Fatalf("a revoked device must be refused before any replacement: %v", err)
	}
	if _, err := service.Login(ctx, first.User.Email, password); err != nil {
		t.Fatalf("the previous credential must still work: %v", err)
	}
	missing, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.CreateToken(ctx, User{ID: missing}); !errors.Is(err, ErrSession) {
		t.Fatalf("issuance must reject a missing account: %v", err)
	}
}

// TestSessionDeviceHistory checks first, familiar, and new devices across revocation.
func TestSessionDeviceHistory(t *testing.T) {
	ctx := t.Context()
	service, err := New(testdb.Open(t, "auth_devices"), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	const email = "devices@example.test"
	const password = "Fixture device history password!"
	laptop := WithSessionOptions(ctx, SessionOptions{UserAgent: "Macintosh Chrome/142.0 Safari/537.36"})
	mobile := WithSessionOptions(ctx, SessionOptions{UserAgent: "iPhone Safari/605.1"})
	first, err := service.Register(laptop, "A Notes account", email, password)
	if err != nil || first.NewDevice {
		t.Fatalf("the first session establishes the initial device: %v", err)
	}
	repeated, err := service.Login(laptop, email, password)
	if err != nil || repeated.NewDevice {
		t.Fatalf("the same browser and device are familiar: %v", err)
	}
	phone, err := service.Login(mobile, email, password)
	if err != nil || !phone.NewDevice {
		t.Fatalf("the first mobile session is a new device: %v", err)
	}
	if ended, err := service.RevokeToken(ctx, first.User, phone.ID); err != nil || !ended {
		t.Fatalf("the mobile session must be revocable: %v", err)
	}
	returning, err := service.Login(mobile, email, password)
	if err != nil || returning.NewDevice {
		t.Fatalf("device history includes revoked sessions: %v", err)
	}
}
