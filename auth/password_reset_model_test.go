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

// TestSharedAuthRecoveryModel verifies modeled proof issuance, rollback, and single-use recovery.
func TestSharedAuthRecoveryModel(t *testing.T) {
	contracts := os.Getenv("DB3_CONTRACTS_DIR")
	if contracts == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared recovery model fixture")
	}
	body, err := os.ReadFile(filepath.Join(contracts, "fixtures", "auth-recovery-model-v1.json"))
	authPersistenceCheck(t, err)
	var fixture struct {
		Version                                             int
		Table                                               string
		Identity                                            struct{ Name, Email, Password string }
		ReplacementPassword, OtherIdentity, Label, Deadline string
	}
	authPersistenceCheck(t, json.Unmarshal(body, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unknown recovery model fixture")
	}
	deadline, err := time.Parse(time.RFC3339Nano, fixture.Deadline)
	authPersistenceCheck(t, err)
	ctx := t.Context()
	pool := testdb.Open(t, "auth_reset_model")
	refused := errors.New("Notes recovery model rejected creation")
	rejectCreation := false
	model, err := DefinePasswordResetModel(PasswordResetModelOptions{
		Table: fixture.Table,
		Fields: []db.Field{db.Text("auditLabel", db.TextOptions{
			Column: "audit_label", Max: 64, Required: true, Trim: true,
		}).Hidden()},
		BeforeCreate: func(_ context.Context, record *db.Record) error {
			if rejectCreation {
				return refused
			}
			return record.Set("auditLabel", fixture.Label)
		},
	})
	authPersistenceCheck(t, err)
	open := func() *Service {
		t.Helper()
		service, err := New(pool, time.Hour)
		authPersistenceCheck(t, err)
		service, err = service.WithPersistenceTables(PersistenceTables{PasswordResets: fixture.Table})
		authPersistenceCheck(t, err)
		service, err = service.WithPasswordResetModel(model)
		authPersistenceCheck(t, err)
		return service
	}
	service := open()
	authPersistenceCheck(t, service.Migrate(ctx))
	_, err = pool.ExecContext(ctx, "ALTER TABLE "+authRelation(fixture.Table)+" ADD COLUMN audit_label VARCHAR(64) NOT NULL")
	authPersistenceCheck(t, err)
	original, err := service.Register(ctx, fixture.Identity.Name, fixture.Identity.Email, fixture.Identity.Password)
	authPersistenceCheck(t, err)
	options := PasswordResetTokenOptions{ExpiresAt: &deadline}
	rejectCreation = true
	_, err = service.CreatePasswordResetTokenWithOptions(ctx, original.User, options)
	if !errors.Is(err, refused) {
		t.Fatalf("expected the app's issuance refusal: %v", err)
	}
	rejectCreation = false
	var count int
	authPersistenceCheck(t, pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+authRelation(fixture.Table)+" WHERE user_id=?", original.User.ID).Scan(&count))
	if count != 0 {
		t.Fatal("refused issuance wrote a proof")
	}

	// Model the owning delivery transaction and roll it back after proof creation.
	tx, err := pool.BeginTx(ctx, nil)
	authPersistenceCheck(t, err)
	defer tx.Rollback()
	rolledBack, err := service.CreatePasswordResetTokenInTransactionWithOptions(ctx, tx, original.User, options)
	authPersistenceCheck(t, err)
	authPersistenceCheck(t, tx.Rollback())
	_, err = service.PasswordResetRecord(ctx, original.User, rolledBack.Token)
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("delivery rollback left a proof row: %v", err)
	}
	usable, err := service.IsPasswordResetTokenUsable(ctx, original.User, rolledBack.Token)
	authPersistenceCheck(t, err)
	if usable {
		t.Fatal("a rolled-back proof can still be redeemed")
	}

	proof, err := service.CreatePasswordResetTokenWithOptions(ctx, original.User, options)
	authPersistenceCheck(t, err)
	if !proof.ExpiresAt.Equal(deadline) {
		t.Fatal("issuance changed the caller's deadline")
	}
	unrelated := original.User
	unrelated.ID = fixture.OtherIdentity
	_, err = service.PasswordResetRecord(ctx, unrelated, proof.Token)
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("proof lookup must be account scoped: %v", err)
	}
	service = open()
	saved, err := service.PasswordResetRecord(ctx, original.User, proof.Token)
	authPersistenceCheck(t, err)
	label, _ := saved.Value("auditLabel")
	expires, _ := saved.Value("expiresAt")
	storedDeadline, _ := expires.(time.Time)
	used, _ := saved.Value("usedAt")
	if label != strings.TrimSpace(fixture.Label) || !storedDeadline.Equal(deadline) || used != nil {
		t.Fatal("reopened proof lacks its normalized app label or original deadline")
	}
	for _, field := range []string{"auditLabel", "tokenHash"} {
		if _, exposed := saved.Project()[field]; exposed {
			t.Fatalf("proof projection exposed %s", field)
		}
	}
	usable, err = service.IsPasswordResetTokenUsable(ctx, original.User, proof.Token)
	authPersistenceCheck(t, err)
	if !usable {
		t.Fatal("modeled proof cannot be redeemed after reopening")
	}
	request := ResetPasswordInput{Token: proof.Token, Password: fixture.ReplacementPassword}
	recovered, err := service.ResetPassword(ctx, request)
	authPersistenceCheck(t, err)
	if recovered.ID != original.User.ID {
		t.Fatal("proof recovered the wrong account")
	}
	_, err = service.ResetPassword(ctx, request)
	if !errors.Is(err, ErrPasswordReset) {
		t.Fatalf("a consumed proof was accepted: %v", err)
	}
	_, err = service.Authenticate(ctx, original.Token)
	if !errors.Is(err, ErrSession) {
		t.Fatalf("recovery left the old session active: %v", err)
	}
	consumed, err := service.PasswordResetRecord(ctx, recovered, proof.Token)
	authPersistenceCheck(t, err)
	audit, _ := consumed.Value("auditLabel")
	used, _ = consumed.Value("usedAt")
	if audit != label || used == nil {
		t.Fatal("redemption lost the app field or failed to consume the modeled proof")
	}
}
