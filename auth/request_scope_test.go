package auth

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/go-sql-driver/mysql"
)

// TestSharedAuthRequestScope verifies bearer reuse and revocation on the real account store.
func TestSharedAuthRequestScope(t *testing.T) {
	contracts := os.Getenv("DB3_CONTRACTS_DIR")
	if contracts == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared authentication request case")
	}
	var fixture struct {
		Version                                           int
		Owner, Peer, UnissuedBearer                       string
		InitialAddress, RepeatAddress, NextRequestAddress string
	}
	raw, err := os.ReadFile(filepath.Join(contracts, "fixtures", "auth-request-scope-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &fixture); err != nil || fixture.Version != 1 {
		t.Fatalf("load the version 1 authentication scope fixture: %v", err)
	}
	ctx := t.Context()
	pool := testdb.Open(t, "auth_request_scope")
	service, err := New(pool, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	const password = "Shared request scope password!"
	owner, err := service.Register(ctx, "Request owner", fixture.Owner, password)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := service.Register(ctx, "Request peer", fixture.Peer, password)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, `CREATE TABLE scope_verifications (session_id VARCHAR(26) NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, `CREATE TRIGGER observe_scope_verification AFTER UPDATE ON db3_go_sessions
		FOR EACH ROW INSERT INTO scope_verifications (session_id) VALUES (NEW.session_id)`); err != nil {
		t.Fatal(err)
	}

	scope := service.WithRequestScope(ctx)
	var pending sync.WaitGroup
	for range 2 {
		pending.Go(func() {
			result, err := service.AuthenticateSession(WithSessionOptions(scope, SessionOptions{IPAddress: fixture.InitialAddress}), owner.Token)
			if err != nil || result.User.ID != owner.User.ID || result.ID != owner.ID {
				t.Errorf("concurrent bearer check did not return the owner and session: %v", err)
			}
		})
	}
	pending.Wait()
	expectScopedSession(t, service, scope, peer, fixture.InitialAddress)
	expectScopedSession(t, service, scope, owner, fixture.RepeatAddress)
	expectScopedSessionAddress(t, service, ctx, owner, fixture.InitialAddress)
	var recorded int
	if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM scope_verifications WHERE session_id=?", owner.ID).Scan(&recorded); err != nil || recorded != 1 {
		t.Fatalf("ordinary concurrent and repeated checks should refresh activity once: %d, %v", recorded, err)
	}

	nextScope := service.WithRequestScope(scope)
	expectScopedSession(t, service, nextScope, owner, fixture.NextRequestAddress)
	expectScopedSession(t, service, scope, owner, fixture.RepeatAddress)
	expectScopedSessionAddress(t, service, ctx, owner, fixture.NextRequestAddress)

	recoveryScope := service.WithRequestScope(scope)
	if _, err := service.AuthenticateSession(recoveryScope, fixture.UnissuedBearer); !errors.Is(err, ErrSession) {
		t.Fatalf("an unissued bearer should have no session: %v", err)
	}
	if _, err := pool.ExecContext(ctx, "RENAME TABLE db3_go_sessions TO scope_auth_tokens_paused"); err != nil {
		t.Fatal(err)
	}
	_, repeatedMiss := service.AuthenticateSession(recoveryScope, fixture.UnissuedBearer)
	_, storageFailure := service.AuthenticateSession(recoveryScope, owner.Token)
	if _, err := pool.ExecContext(ctx, "RENAME TABLE scope_auth_tokens_paused TO db3_go_sessions"); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(repeatedMiss, ErrSession) {
		t.Fatalf("a remembered miss should be returned while storage is unavailable: %v", repeatedMiss)
	}
	var missingTable *mysql.MySQLError
	if !errors.As(storageFailure, &missingTable) || missingTable.Number != 1146 {
		t.Fatalf("a new bearer check should report the storage failure: %v", storageFailure)
	}
	expectScopedSession(t, service, recoveryScope, owner, fixture.NextRequestAddress)

	if _, err := pool.ExecContext(ctx, "UPDATE db3_go_sessions SET issued_at=UTC_TIMESTAMP(6)-INTERVAL 2 HOUR WHERE session_id=?", owner.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := service.AuthenticateRecent(scope, owner.Token, time.Minute); !errors.Is(err, ErrSessionStale) {
		t.Fatalf("an ordinary cached result must not bypass the issuance window: %v", err)
	}
	expectScopedSession(t, service, scope, owner, fixture.RepeatAddress)

	if revoked, err := service.RevokeToken(scope, owner.User, owner.ID); err != nil || !revoked {
		t.Fatalf("revoke the verified session: %v", err)
	}
	if _, err := service.AuthenticateSession(scope, owner.Token); !errors.Is(err, ErrSession) {
		t.Fatalf("the current request must refresh the revoked bearer: %v", err)
	}
	expectScopedSession(t, service, scope, peer, fixture.InitialAddress)
	if count, err := service.RevokeAllTokens(scope, peer.User); err != nil || count != 1 {
		t.Fatalf("revoke the peer account's sessions: %d, %v", count, err)
	}
	if _, err := service.AuthenticateSession(scope, peer.Token); !errors.Is(err, ErrSession) {
		t.Fatalf("the request must refresh after account-wide revocation: %v", err)
	}
	for _, revoked := range []Session{owner, peer} {
		if _, err := service.AuthenticateSession(service.WithRequestScope(ctx), revoked.Token); !errors.Is(err, ErrSession) {
			t.Fatalf("a new request must reject the revoked bearer: %v", err)
		}
	}
}

// expectScopedSession confirms that each bearer resolves its own account and public session together.
func expectScopedSession(t *testing.T, service *Service, scope context.Context, expected Session, address string) {
	t.Helper()
	result, err := service.AuthenticateSession(WithSessionOptions(scope, SessionOptions{IPAddress: address}), expected.Token)
	if err != nil || result.User.ID != expected.User.ID || result.ID != expected.ID {
		t.Fatalf("wrong bearer identity or session at %s: %v", address, err)
	}
}

// expectScopedSessionAddress reads the durable device metadata written by bearer verification.
func expectScopedSessionAddress(t *testing.T, service *Service, ctx context.Context, expected Session, address string) {
	t.Helper()
	sessions, err := service.TokensFor(ctx, expected.User)
	if err != nil {
		t.Fatal(err)
	}
	for _, session := range sessions {
		if session.ID == expected.ID && textOrEmpty(session.IPAddress) == address {
			return
		}
	}
	t.Fatalf("expected verification to record %s on the selected session", address)
}
