package auth

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/db3ai/framework-go/security"
	"github.com/go-sql-driver/mysql"
)

// notesPersistenceProvider simulates external proof verification for the shared account.
type notesPersistenceProvider struct{ Name, Subject, Proof string }

// Provider identifies the fixture namespace through the normal driver entry point.
func (provider notesPersistenceProvider) Provider() string { return provider.Name }

// Verify returns the known fixture identity after accepting its synthetic proof.
func (provider notesPersistenceProvider) Verify(_ context.Context, input json.RawMessage) (*ProviderProfile, error) {
	var proof string
	if json.Unmarshal(input, &proof) != nil || proof != provider.Proof {
		return nil, nil
	}
	return &ProviderProfile{Subject: provider.Subject}, nil
}

// TestSharedAuthPersistence proves the host's four configured relations through regular Auth operations.
func TestSharedAuthPersistence(t *testing.T) {
	contracts := os.Getenv("DB3_CONTRACTS_DIR")
	if contracts == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared persistence fixture")
	}
	body, err := os.ReadFile(filepath.Join(contracts, "fixtures", "auth-persistence-v1.json"))
	authPersistenceCheck(t, err)
	var fixture struct {
		Version             int
		Identity            struct{ Name, Email, Password string }
		Provider            notesPersistenceProvider
		Tables              struct{ Providers, Sessions, Recovery, SecondFactors string }
		RecordPurpose       struct{ Initial, Updated string }
		ReplacementPassword string
	}
	authPersistenceCheck(t, json.Unmarshal(body, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unknown Auth persistence fixture")
	}
	ctx := t.Context()
	pool := testdb.Open(t, "auth_records")
	key, err := security.GenerateKey()
	authPersistenceCheck(t, err)
	cipher, err := security.EncryptionFromKey(key)
	authPersistenceCheck(t, err)

	// open configures a new Auth instance with the host's selected relations and cipher.
	open := func(database *sql.DB) *Service {
		t.Helper()
		service, err := New(database, time.Hour)
		authPersistenceCheck(t, err)
		service, err = service.WithPersistenceTables(PersistenceTables{
			Providers: fixture.Tables.Providers, Sessions: fixture.Tables.Sessions,
			PasswordResets: fixture.Tables.Recovery, SecondFactors: fixture.Tables.SecondFactors,
		})
		authPersistenceCheck(t, err)
		service, err = service.WithProvider(fixture.Provider)
		authPersistenceCheck(t, err)
		return service.WithTwoFactor(cipher)
	}
	service := open(pool)
	authPersistenceCheck(t, service.Migrate(ctx))
	tables := []string{fixture.Tables.Providers, fixture.Tables.Sessions, fixture.Tables.Recovery, fixture.Tables.SecondFactors}
	for _, table := range tables {
		_, err := pool.ExecContext(ctx, "ALTER TABLE "+authRelation(table)+
			" ADD COLUMN record_purpose VARCHAR(32) NOT NULL DEFAULT ?", fixture.RecordPurpose.Initial)
		authPersistenceCheck(t, err)
	}
	session, err := service.Register(ctx, fixture.Identity.Name, fixture.Identity.Email, fixture.Identity.Password)
	authPersistenceCheck(t, err)
	proof, err := json.Marshal(fixture.Provider.Proof)
	authPersistenceCheck(t, err)
	_, err = service.LinkProvider(ctx, session.User, fixture.Provider.Name, proof)
	authPersistenceCheck(t, err)
	retired, err := service.CreateToken(ctx, session.User)
	authPersistenceCheck(t, err)
	setup, err := service.StartTwoFactor(ctx, session.User, "Notes fixture")
	authPersistenceCheck(t, err)
	code, err := TOTPCode(setup.Secret, time.Now().Unix()/30-1)
	authPersistenceCheck(t, err)
	codes, err := service.ConfirmTwoFactor(ctx, session.User, code)
	authPersistenceCheck(t, err)
	reset, err := service.CreatePasswordResetToken(ctx, session.User)
	authPersistenceCheck(t, err)
	for _, table := range tables {
		var records, matching int
		err := pool.QueryRowContext(ctx, "SELECT COUNT(*),COALESCE(SUM(record_purpose=?),0) FROM "+
			authRelation(table)+" WHERE user_id=?", fixture.RecordPurpose.Initial, session.User.ID).Scan(&records, &matching)
		authPersistenceCheck(t, err)
		if records < 1 || records != matching {
			t.Fatalf("the app default did not apply in %s", table)
		}
		_, err = pool.ExecContext(ctx, "UPDATE "+authRelation(table)+" SET record_purpose=? WHERE user_id=?",
			fixture.RecordPurpose.Updated, session.User.ID)
		authPersistenceCheck(t, err)
	}
	var originals int
	authPersistenceCheck(t, pool.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.TABLES
		WHERE TABLE_SCHEMA=DATABASE()
		AND TABLE_NAME IN ('db3_go_auth_providers','db3_go_sessions','db3_go_password_reset_tokens','db3_go_two_factor')`).Scan(&originals))
	if originals != 0 {
		t.Fatal("Auth created a default relation alongside the configured persistence")
	}
	var legacyHasPassword bool
	authPersistenceCheck(t, pool.QueryRowContext(ctx, "SELECT password_hash<>'' FROM db3_go_users WHERE id=?", session.User.ID).Scan(&legacyHasPassword))
	if legacyHasPassword {
		t.Fatal("the password credential fell back to the legacy account column")
	}

	// Open a fresh pool on the test schema, retaining only the durable records and application config.
	var schema string
	authPersistenceCheck(t, pool.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&schema))
	connection, err := mysql.ParseDSN(os.Getenv("DB3_TEST_DSN"))
	authPersistenceCheck(t, err)
	connection.DBName = schema
	reopened, err := sql.Open("mysql", connection.FormatDSN())
	authPersistenceCheck(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	service = open(reopened)
	user, err := service.Authenticate(ctx, session.Token)
	authPersistenceCheck(t, err)
	links, err := service.ProvidersFor(ctx, user)
	authPersistenceCheck(t, err)
	devices, err := service.TokensFor(ctx, user)
	authPersistenceCheck(t, err)
	if user.ID != session.User.ID || len(links) != 2 || links[0].Provider != fixture.Provider.Name ||
		links[1].Provider != "password" || len(devices) != 2 {
		t.Fatal("reopening did not preserve the account's provider links and sessions")
	}
	if revoked, err := service.RevokeToken(ctx, user, retired.ID); err != nil || !revoked {
		t.Fatalf("the saved session did not revoke: %v", err)
	}
	if _, err := service.Authenticate(ctx, retired.Token); !errors.Is(err, ErrSession) {
		t.Fatalf("revoked session remains usable: %v", err)
	}
	if usable, err := service.IsPasswordResetTokenUsable(ctx, user, reset.Token); err != nil || !usable {
		t.Fatalf("the saved recovery proof did not load: %v", err)
	}
	recovered, err := service.ResetPassword(ctx, ResetPasswordInput{Token: reset.Token, Password: fixture.ReplacementPassword})
	authPersistenceCheck(t, err)
	if recovered.ID != user.ID {
		t.Fatal("recovery returned a different account")
	}
	if usable, err := service.IsPasswordResetTokenUsable(ctx, user, reset.Token); err != nil || usable {
		t.Fatalf("used recovery proof remains usable: %v", err)
	}
	if _, err := service.Authenticate(ctx, session.Token); !errors.Is(err, ErrSession) {
		t.Fatalf("recovery left an earlier session live: %v", err)
	}

	_, err = service.Login(ctx, fixture.Identity.Email, fixture.ReplacementPassword)
	var factor *TwoFactorRequired
	if !errors.As(err, &factor) {
		t.Fatalf("password sign-in did not require the saved second factor: %v", err)
	}
	signedIn, err := service.CompleteTwoFactor(ctx, factor.Challenge, codes[0])
	authPersistenceCheck(t, err)
	status, err := service.TwoFactorStatus(ctx, user)
	authPersistenceCheck(t, err)
	var purpose string
	authPersistenceCheck(t, reopened.QueryRowContext(ctx, "SELECT record_purpose FROM "+
		authRelation(fixture.Tables.SecondFactors)+" WHERE user_id=?", user.ID).Scan(&purpose))
	if signedIn.User.ID != user.ID || !status.Enabled || status.RecoveryCodesLeft != len(codes)-1 ||
		purpose != fixture.RecordPurpose.Updated {
		t.Fatal("second-factor verification did not preserve the app-owned record")
	}

	destination, err := service.Register(ctx, "Destination", "go-auth-destination@example.test", fixture.Identity.Password)
	authPersistenceCheck(t, err)
	authPersistenceCheck(t, service.MergeUsers(ctx, user.ID, destination.User, MergeUsersOptions{Sessions: &MergeSessions{
		SourceToken: signedIn.Token, DestinationToken: destination.Token, MaxAge: time.Minute,
	}}))
	if _, err := service.Authenticate(ctx, signedIn.Token); !errors.Is(err, ErrSession) {
		t.Fatalf("merge left the source session live: %v", err)
	}
	links, err = service.ProvidersFor(ctx, destination.User)
	authPersistenceCheck(t, err)
	if len(links) != 2 || links[0].Provider != fixture.Provider.Name {
		t.Fatal("merge did not move the source provider through the configured relation")
	}
	for _, table := range tables {
		var remaining int
		authPersistenceCheck(t, reopened.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+
			authRelation(table)+" WHERE user_id=?", user.ID).Scan(&remaining))
		if remaining != 0 {
			t.Fatalf("merge left source rows in %s", table)
		}
	}
}

// authPersistenceCheck stops the fixture when a required operation fails.
func authPersistenceCheck(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
