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
	"github.com/db3ai/framework-go/security"
)

// TestSharedAuthTwoFactorModel exercises modeled enrollment, proof writes, and removal on disposable MariaDB.
func TestSharedAuthTwoFactorModel(t *testing.T) {
	contracts := os.Getenv("DB3_CONTRACTS_DIR")
	if contracts == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared two-factor model fixture")
	}
	body, err := os.ReadFile(filepath.Join(contracts, "fixtures", "auth-two-factor-model-v1.json"))
	authPersistenceCheck(t, err)
	var fixture struct {
		Version, RecoveryCodeCount               int
		Table, OtherIdentity, Issuer, WrongProof string
		Identity                                 struct{ Name, Email, Password string }
		Labels                                   struct{ Pending, Confirmed string }
	}
	authPersistenceCheck(t, json.Unmarshal(body, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unknown two-factor model fixture")
	}
	ctx := t.Context()
	pool := testdb.Open(t, "auth_factor")
	key, err := security.GenerateKey()
	authPersistenceCheck(t, err)
	cipher, err := security.EncryptionFromKey(key)
	authPersistenceCheck(t, err)
	refused := errors.New("Notes two-factor model rejected the transition")
	refusal := ""
	deleteCalls := 0
	model, err := DefineTwoFactorModel(TwoFactorModelOptions{
		Table: fixture.Table,
		Fields: []db.Field{
			db.Text("auditLabel", db.TextOptions{Column: "audit_label", Max: 64, Required: true, Trim: true}).Hidden(),
			db.Integer("auditWrites", db.IntegerOptions{Column: "audit_writes", Required: true}).Hidden(),
		},
		BeforeSave: func(_ context.Context, record *db.Record) error {
			confirmed, _ := record.Value("confirmed")
			label := fixture.Labels.Pending
			if confirmed == true {
				label = fixture.Labels.Confirmed
			}
			if err := record.Set("auditLabel", label); err != nil {
				return err
			}
			writes, _ := record.Value("auditWrites")
			count, _ := writes.(int64)
			if err := record.Set("auditWrites", count+1); err != nil {
				return err
			}
			if refusal == "save" {
				return refused
			}
			return nil
		},
		BeforeDelete: func(_ context.Context, record *db.Record) error {
			published, _ := record.Value("recoveryCodes")
			document, _ := published.(json.RawMessage)
			var digests []string
			if err := json.Unmarshal(document, &digests); err != nil {
				return err
			}
			if len(digests) != fixture.RecoveryCodeCount-1 {
				return errors.New("removal hook did not observe the accepted proof")
			}
			deleteCalls++
			if refusal == "delete" {
				return refused
			}
			return nil
		},
	})
	authPersistenceCheck(t, err)
	// Open the same enrollment table with a fresh auth instance and the retained key.
	open := func(modeled bool) *Service {
		t.Helper()
		service, err := New(pool, time.Hour)
		authPersistenceCheck(t, err)
		service, err = service.WithPersistenceTables(PersistenceTables{SecondFactors: fixture.Table})
		authPersistenceCheck(t, err)
		if modeled {
			service, err = service.WithTwoFactorModel(model)
			authPersistenceCheck(t, err)
		}
		return service.WithTwoFactor(cipher)
	}
	legacy := open(false)
	authPersistenceCheck(t, legacy.Migrate(ctx))
	legacyEmail := "legacy-" + fixture.Identity.Email
	legacySession, err := legacy.Register(ctx, fixture.Identity.Name, legacyEmail, fixture.Identity.Password)
	authPersistenceCheck(t, err)
	legacySetup, err := legacy.StartTwoFactor(ctx, legacySession.User, fixture.Issuer)
	authPersistenceCheck(t, err)
	legacyCode, err := TOTPCode(legacySetup.Secret, time.Now().Unix()/30)
	authPersistenceCheck(t, err)
	legacyCodes, err := legacy.ConfirmTwoFactor(ctx, legacySession.User, legacyCode)
	authPersistenceCheck(t, err)

	// Backfill app-owned columns before enforcing requirements on an existing enrollment.
	table := authRelation(fixture.Table)
	_, err = pool.ExecContext(ctx, "ALTER TABLE "+table+" ADD COLUMN audit_label VARCHAR(64) NULL, ADD COLUMN audit_writes INT NULL")
	authPersistenceCheck(t, err)
	_, err = pool.ExecContext(ctx, "UPDATE "+table+" SET audit_label=?, audit_writes=0 WHERE user_id=?", strings.TrimSpace(fixture.Labels.Confirmed), legacySession.User.ID)
	authPersistenceCheck(t, err)
	_, err = pool.ExecContext(ctx, "ALTER TABLE "+table+" MODIFY COLUMN audit_label VARCHAR(64) NOT NULL, MODIFY COLUMN audit_writes INT NOT NULL")
	authPersistenceCheck(t, err)
	service := open(true)
	original, err := service.Register(ctx, fixture.Identity.Name, fixture.Identity.Email, fixture.Identity.Password)
	authPersistenceCheck(t, err)
	user := original.User
	// Read saved metadata independently of the hooks and make sure it stays private in normal projections.
	auditRecord := func(count int64, confirmed bool) *db.Record {
		t.Helper()
		record, err := service.TwoFactorRecord(ctx, user)
		authPersistenceCheck(t, err)
		writes, _ := record.Value("auditWrites")
		label, _ := record.Value("auditLabel")
		created, _ := record.Value("createdAt")
		confirmedAt, _ := record.Value("confirmedAt")
		expected := fixture.Labels.Pending
		if confirmed {
			expected = fixture.Labels.Confirmed
		}
		if writes != count || label != strings.TrimSpace(expected) || created == nil || (confirmedAt != nil) != confirmed {
			t.Fatalf("unexpected app factor metadata: count %v, label %v, confirmed %t", writes, label, confirmedAt != nil)
		}
		projection := record.Project()
		for _, field := range []string{"auditLabel", "auditWrites", "secret", "recoveryCodes"} {
			if _, exposed := projection[field]; exposed {
				t.Fatalf("factor projection exposed %s", field)
			}
		}
		return record
	}
	// Count this user's bearer sessions without consulting application scope.
	sessions := func() int {
		t.Helper()
		var count int
		authPersistenceCheck(t, pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+authRelation(service.persistence.tables.Sessions)+" WHERE user_id=?", user.ID).Scan(&count))
		return count
	}
	// Read the synthetic enrollment's persisted counter with the fixture key.
	failures := func(record *db.Record) int {
		t.Helper()
		sealed, _ := record.Value("secret")
		state := factorSecret{}
		authPersistenceCheck(t, cipher.DecryptJSON(sealed.(string), service.factorContext(user.ID), &state))
		return state.Failures
	}
	setup, err := service.StartTwoFactor(ctx, user, fixture.Issuer)
	authPersistenceCheck(t, err)
	pendingID, _ := auditRecord(1, false).Value("id")
	if !db.ValidID(pendingID.(string)) {
		t.Fatal("the modeled enrollment has no durable id")
	}
	_, err = service.TwoFactorRecord(ctx, User{ID: fixture.OtherIdentity})
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("unrelated account found the enrollment: %v", err)
	}
	refusal = "save"
	_, err = service.StartTwoFactor(ctx, user, fixture.Issuer)
	if !errors.Is(err, refused) {
		t.Fatalf("expected app refusal of replacement setup: %v", err)
	}
	if currentID, _ := auditRecord(1, false).Value("id"); currentID != pendingID || deleteCalls != 0 {
		t.Fatal("rejected setup replaced the existing enrollment or called the removal hook")
	}
	refusal = ""
	code, err := TOTPCode(setup.Secret, time.Now().Unix()/30)
	authPersistenceCheck(t, err)
	codes, err := service.ConfirmTwoFactor(ctx, user, code)
	authPersistenceCheck(t, err)
	if len(codes) != fixture.RecoveryCodeCount {
		t.Fatal("confirmation returned the wrong number of recovery codes")
	}
	confirmed := auditRecord(2, true)
	confirmedAt, _ := confirmed.Value("confirmedAt")
	if confirmedID, _ := confirmed.Value("id"); confirmedID != pendingID {
		t.Fatal("confirmation replaced the enrollment identity")
	}
	initialSessions := sessions()
	_, err = service.Login(ctx, fixture.Identity.Email, fixture.Identity.Password)
	var challenge *TwoFactorRequired
	if !errors.As(err, &challenge) {
		t.Fatalf("expected a second-factor challenge: %v", err)
	}
	auditRecord(3, true)
	_, err = service.CompleteTwoFactor(ctx, challenge.Challenge, fixture.WrongProof)
	if !errors.Is(err, ErrTwoFactorCode) || failures(auditRecord(4, true)) != 1 || sessions() != initialSessions {
		t.Fatalf("invalid proof did not retain failure accounting without issuing a session: %v", err)
	}
	service = open(true)
	refusal = "save"
	_, err = service.CompleteTwoFactor(ctx, challenge.Challenge, codes[0])
	if !errors.Is(err, refused) || failures(auditRecord(4, true)) != 1 || sessions() != initialSessions {
		t.Fatalf("rejected save did not roll back challenge consumption and session issuance: %v", err)
	}
	status, err := service.TwoFactorStatus(ctx, user)
	authPersistenceCheck(t, err)
	if status.RecoveryCodesLeft != fixture.RecoveryCodeCount {
		t.Fatal("a refused save consumed a recovery code")
	}
	refusal = ""
	session, err := service.CompleteTwoFactor(ctx, challenge.Challenge, codes[0])
	authPersistenceCheck(t, err)
	accepted, err := service.Authenticate(ctx, session.Token)
	authPersistenceCheck(t, err)
	if accepted.ID != user.ID || sessions() != initialSessions+1 {
		t.Fatal("accepted proof did not issue the account's session")
	}
	_, err = service.CompleteTwoFactor(ctx, challenge.Challenge, codes[1])
	if !errors.Is(err, ErrTwoFactorExpired) {
		t.Fatalf("a consumed challenge could be reused: %v", err)
	}
	auditRecord(5, true)
	status, err = service.TwoFactorStatus(ctx, user)
	authPersistenceCheck(t, err)
	if status.RecoveryCodesLeft != fixture.RecoveryCodeCount-1 {
		t.Fatal("accepted proof did not consume exactly one recovery code")
	}
	replacement, err := service.RegenerateRecoveryCodes(ctx, user, codes[1])
	authPersistenceCheck(t, err)
	if refreshed, _ := auditRecord(6, true).Value("confirmedAt"); refreshed != confirmedAt || len(replacement) != fixture.RecoveryCodeCount {
		t.Fatal("regeneration changed the enrollment or returned the wrong number of recovery codes")
	}
	refusal = "delete"
	if err := service.DisableTwoFactor(ctx, user, replacement[0]); !errors.Is(err, refused) {
		t.Fatalf("expected app refusal of removal: %v", err)
	}
	auditRecord(6, true)
	status, err = service.TwoFactorStatus(ctx, user)
	authPersistenceCheck(t, err)
	if status.RecoveryCodesLeft != fixture.RecoveryCodeCount {
		t.Fatal("refused removal consumed its proof")
	}
	refusal = ""
	authPersistenceCheck(t, service.DisableTwoFactor(ctx, user, replacement[0]))
	_, err = service.TwoFactorRecord(ctx, user)
	if deleteCalls != 2 || !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("the application removal hook did not remove the factor: %v", err)
	}
	passwordSession, err := service.Login(ctx, fixture.Identity.Email, fixture.Identity.Password)
	authPersistenceCheck(t, err)
	if passwordSession.User.ID != user.ID {
		t.Fatal("removed enrollment still affects password sign-in")
	}

	// A legacy confirmed enrollment should continue to sign in once an app model is bound.
	before, err := service.TwoFactorRecord(ctx, legacySession.User)
	authPersistenceCheck(t, err)
	if id, _ := before.Value("id"); id != nil {
		t.Fatal("the older path unexpectedly supplied a modeled identity")
	}
	_, err = service.Login(ctx, legacyEmail, fixture.Identity.Password)
	if !errors.As(err, &challenge) {
		t.Fatalf("the enrolled account lost its factor after model adoption: %v", err)
	}
	adopted, err := service.CompleteTwoFactor(ctx, challenge.Challenge, legacyCodes[0])
	authPersistenceCheck(t, err)
	if adopted.User.ID != legacySession.User.ID {
		t.Fatal("model adoption issued the wrong account's session")
	}
	after, err := service.TwoFactorRecord(ctx, legacySession.User)
	authPersistenceCheck(t, err)
	id, _ := after.Value("id")
	createdAt, _ := after.Value("createdAt")
	legacyConfirmedAt, _ := after.Value("confirmedAt")
	writes, _ := after.Value("auditWrites")
	if text, _ := id.(string); !db.ValidID(text) || createdAt != nil || legacyConfirmedAt != nil || writes != int64(2) {
		t.Fatal("model adoption did not write app fields while preserving unknown historical timestamps")
	}
}
