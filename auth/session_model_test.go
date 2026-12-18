package auth

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/internal/testdb"
)

// TestSharedAuthSessionModel covers private app fields and failures in Auth's session writes.
func TestSharedAuthSessionModel(t *testing.T) {
	contracts := os.Getenv("DB3_CONTRACTS_DIR")
	if contracts == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared session model fixture")
	}
	body, err := os.ReadFile(filepath.Join(contracts, "fixtures", "auth-session-model-v1.json"))
	authPersistenceCheck(t, err)
	var fixture struct {
		Version       int
		Table         string
		Identity      struct{ Name, Email, Password string }
		Label         struct{ OnIssue, OnUsage string }
		Device        struct{ Name, RejectedName, AcceptedIP, RejectedIP string }
		OtherIdentity string
	}
	authPersistenceCheck(t, json.Unmarshal(body, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unknown session model fixture")
	}
	ctx := t.Context()
	pool := testdb.Open(t, "auth_session_model")
	rejected := errors.New("Notes session model rejected the write")
	model, err := DefineSessionModel(SessionModelOptions{
		Table: fixture.Table,
		Fields: []db.Field{db.Text("auditLabel", db.TextOptions{
			Column: "audit_label", Required: true, Trim: true, Max: 64,
		}).Hidden()},
		BeforeSave: func(_ context.Context, record *db.Record) error {
			lastUsed, _ := record.Value("lastUsedAt")
			label := fixture.Label.OnIssue
			if lastUsed != nil {
				label = fixture.Label.OnUsage
			}
			if err := record.Set("auditLabel", label); err != nil {
				return err
			}
			name, _ := record.Value("name")
			ip, _ := record.Value("ipAddress")
			if name == fixture.Device.RejectedName || ip == fixture.Device.RejectedIP {
				return rejected
			}
			return nil
		},
	})
	authPersistenceCheck(t, err)
	open := func() *Service {
		t.Helper()
		service, err := New(pool, time.Hour)
		authPersistenceCheck(t, err)
		service, err = service.WithPersistenceTables(PersistenceTables{Sessions: fixture.Table})
		authPersistenceCheck(t, err)
		service, err = service.WithSessionModel(model)
		authPersistenceCheck(t, err)
		return service
	}
	auth := open()
	authPersistenceCheck(t, auth.Migrate(ctx))
	_, err = pool.ExecContext(ctx, "ALTER TABLE "+authRelation(fixture.Table)+" ADD COLUMN audit_label VARCHAR(64) NOT NULL")
	authPersistenceCheck(t, err)
	never := time.Time{}
	issued, err := auth.Register(WithSessionOptions(ctx, SessionOptions{Name: fixture.Device.Name, ExpiresAt: &never}),
		fixture.Identity.Name, fixture.Identity.Email, fixture.Identity.Password)
	authPersistenceCheck(t, err)
	read := func() *db.Record {
		t.Helper()
		record, err := auth.SessionRecord(ctx, issued.User, issued.ID)
		authPersistenceCheck(t, err)
		return record
	}
	initial := read()
	label, _ := initial.Value("auditLabel")
	lastUsed, _ := initial.Value("lastUsedAt")
	expiresAt, _ := initial.Value("expiresAt")
	if label != strings.TrimSpace(fixture.Label.OnIssue) || lastUsed != nil || expiresAt != nil || !issued.ExpiresAt.IsZero() {
		t.Fatal("issuance did not save the normalized app field and expected session state")
	}
	projection := initial.Project()
	for _, name := range []string{"auditLabel", "tokenHash", "userAgent"} {
		if _, exposed := projection[name]; exposed {
			t.Fatalf("session projection exposes %s", name)
		}
	}
	_, err = auth.CreateToken(WithSessionOptions(ctx, SessionOptions{Name: fixture.Device.RejectedName}), issued.User)
	if !errors.Is(err, rejected) {
		t.Fatalf("app rejection did not cancel issuance: %v", err)
	}
	sessions, err := auth.TokensFor(ctx, issued.User)
	authPersistenceCheck(t, err)
	if len(sessions) != 1 || sessions[0].ExpiresAt != nil {
		t.Fatal("rejected issuance changed the account's active sessions")
	}

	auth = open()
	_, err = auth.SessionRecord(ctx, User{ID: fixture.OtherIdentity}, issued.ID)
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("app record lookup must be account-scoped: %v", err)
	}
	_, err = auth.Authenticate(WithSessionOptions(ctx, SessionOptions{IPAddress: fixture.Device.RejectedIP}), issued.Token)
	if !errors.Is(err, rejected) {
		t.Fatalf("app rejection did not cancel the usage write: %v", err)
	}
	refused := read()
	label, _ = refused.Value("auditLabel")
	lastUsed, _ = refused.Value("lastUsedAt")
	ip, _ := refused.Value("ipAddress")
	if label != strings.TrimSpace(fixture.Label.OnIssue) || lastUsed != nil || ip != nil {
		t.Fatal("refused use changed the saved session")
	}

	user, err := auth.Authenticate(WithSessionOptions(ctx, SessionOptions{IPAddress: fixture.Device.AcceptedIP}), issued.Token)
	authPersistenceCheck(t, err)
	used := read()
	label, _ = used.Value("auditLabel")
	lastUsed, _ = used.Value("lastUsedAt")
	ip, _ = used.Value("ipAddress")
	if user.ID != issued.User.ID || label != strings.TrimSpace(fixture.Label.OnUsage) || lastUsed == nil || ip != fixture.Device.AcceptedIP {
		t.Fatal("usage did not save the normalized app field and expected session state")
	}
	revoked, err := auth.RevokeToken(ctx, issued.User, issued.ID)
	authPersistenceCheck(t, err)
	if !revoked {
		t.Fatal("expected the modeled session to be revoked")
	}
	_, err = auth.Authenticate(ctx, issued.Token)
	if !errors.Is(err, ErrSession) {
		t.Fatalf("revoked session was accepted: %v", err)
	}
}
