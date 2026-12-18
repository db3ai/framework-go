package auth

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/db3ai/framework-go/security"
)

// fixturePasswordHash uses a distinct credential marker with the production scrypt provider.
type fixturePasswordHash struct {
	marker       string
	taggedChecks int
	underlying   security.ScryptPasswordHash
}

// Hash tags newly written verifiers without changing their scrypt derivation.
func (provider *fixturePasswordHash) Hash(ctx context.Context, plaintext string) (string, error) {
	encoded, err := provider.underlying.Hash(ctx, plaintext)
	if err != nil {
		return "", err
	}
	return provider.marker + encoded, nil
}

// Verify accepts the application's tagged credentials and earlier default verifiers.
func (provider *fixturePasswordHash) Verify(ctx context.Context, plaintext, encoded string) (bool, error) {
	if raw, ok := strings.CutPrefix(encoded, provider.marker); ok {
		provider.taggedChecks++
		encoded = raw
	}
	return provider.underlying.Verify(ctx, plaintext, encoded)
}

// TestSharedApplicationPasswordHash verifies the selected provider and the standard credential write format.
func TestSharedApplicationPasswordHash(t *testing.T) {
	contracts := os.Getenv("DB3_CONTRACTS_DIR")
	if contracts == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared password hash fixture")
	}
	var fixture struct {
		Version           int
		Marker            string
		Legacy, Current   struct{ Name, Email, Password string }
		UnknownEmail      string
		WrongPassword     string
		ChangedPassword   string
		RecoveredPassword string
	}
	body, err := os.ReadFile(filepath.Join(contracts, "fixtures", "auth-password-hash-v1.json"))
	authPersistenceCheck(t, err)
	authPersistenceCheck(t, json.Unmarshal(body, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unknown Auth password hash fixture")
	}
	ctx := t.Context()
	pool := testdb.Open(t, "auth_hash")
	standard, err := New(pool, time.Hour)
	authPersistenceCheck(t, err)
	authPersistenceCheck(t, standard.Migrate(ctx))
	legacy, err := standard.Register(ctx, fixture.Legacy.Name, fixture.Legacy.Email, fixture.Legacy.Password)
	authPersistenceCheck(t, err)
	legacyHash, err := standard.readPasswordHash(ctx, pool, legacy.User.ID, false)
	authPersistenceCheck(t, err)
	if !strings.HasPrefix(legacyHash, "scrypt$") {
		t.Fatal("the default service must write an ordinary scrypt credential")
	}
	provider := &fixturePasswordHash{marker: fixture.Marker}
	service, err := standard.WithPasswordHash(ctx, provider)
	authPersistenceCheck(t, err)
	signedIn, err := service.Login(ctx, fixture.Legacy.Email, fixture.Legacy.Password)
	authPersistenceCheck(t, err)
	unchanged, err := service.readPasswordHash(ctx, pool, legacy.User.ID, false)
	authPersistenceCheck(t, err)
	if signedIn.User.ID != legacy.User.ID || unchanged != legacyHash {
		t.Fatal("an existing credential must sign in without being rewritten")
	}
	checks := provider.taggedChecks
	if _, err := service.Login(ctx, fixture.UnknownEmail, fixture.WrongPassword); !errors.Is(err, ErrCredentials) || provider.taggedChecks != checks+1 {
		t.Fatal("unknown accounts must use the configured provider and receive no session")
	}

	current, err := service.Register(ctx, fixture.Current.Name, fixture.Current.Email, fixture.Current.Password)
	authPersistenceCheck(t, err)
	requireScryptCredential(t, service, current.User.ID)
	imported, err := service.HashPassword(ctx, fixture.Current.Password)
	authPersistenceCheck(t, err)
	if !strings.HasPrefix(imported, fixture.Marker) {
		t.Fatal("explicit hashing must use the configured provider")
	}
	// Simulate an existing application's credential import in the disposable test schema.
	_, err = pool.ExecContext(ctx, "UPDATE "+service.identityRelation()+" SET password_hash=? WHERE id=?", imported, current.User.ID)
	authPersistenceCheck(t, err)
	if _, err := service.Login(ctx, fixture.Current.Email, fixture.WrongPassword); !errors.Is(err, ErrCredentials) {
		t.Fatal("an incorrect password received a session")
	}
	correct, err := service.Login(ctx, fixture.Current.Email, fixture.Current.Password)
	authPersistenceCheck(t, err)
	if correct.User.ID != current.User.ID {
		t.Fatal("the custom credential must sign into its owner")
	}
	stored, err := service.readPasswordHash(ctx, pool, current.User.ID, false)
	authPersistenceCheck(t, err)
	if stored != imported {
		t.Fatal("sign-in must preserve the imported credential")
	}
	changed, err := service.ChangePasswordProvider(ctx, current.User, fixture.Current.Password, fixture.ChangedPassword)
	authPersistenceCheck(t, err)
	if !changed {
		t.Fatal("password change did not accept the application's proof")
	}
	requireScryptCredential(t, service, current.User.ID)
	if _, err := service.Authenticate(ctx, current.Token); !errors.Is(err, ErrSession) {
		t.Fatal("password change must revoke the old session")
	}
	if _, err := service.Login(ctx, fixture.Current.Email, fixture.Current.Password); !errors.Is(err, ErrCredentials) {
		t.Fatal("password change must retire the previous credential")
	}
	changedSession, err := service.Login(ctx, fixture.Current.Email, fixture.ChangedPassword)
	authPersistenceCheck(t, err)

	reset, err := service.CreatePasswordResetToken(ctx, current.User)
	authPersistenceCheck(t, err)
	owner, err := service.ResetPassword(ctx, ResetPasswordInput{Token: reset.Token, Password: fixture.RecoveredPassword})
	authPersistenceCheck(t, err)
	if owner.ID != current.User.ID {
		t.Fatal("recovery must replace the intended account's password")
	}
	if _, err := service.Authenticate(ctx, changedSession.Token); !errors.Is(err, ErrSession) {
		t.Fatal("password recovery must revoke the prior session")
	}
	stored = requireScryptCredential(t, service, current.User.ID)
	valid, err := service.VerifyPassword(ctx, fixture.RecoveredPassword, stored)
	authPersistenceCheck(t, err)
	encoded, err := service.HashPassword(ctx, fixture.RecoveredPassword)
	authPersistenceCheck(t, err)
	recovered, err := service.Login(ctx, fixture.Current.Email, fixture.RecoveredPassword)
	authPersistenceCheck(t, err)
	if !valid || !strings.HasPrefix(encoded, fixture.Marker) || recovered.User.ID != current.User.ID {
		t.Fatal("the configured provider must handle recovery, direct verification and sign-in")
	}
}

// requireScryptCredential checks the format of a credential written by the normal account flow.
func requireScryptCredential(t *testing.T, service *Service, userID string) string {
	t.Helper()
	stored, err := service.readPasswordHash(t.Context(), service.pool, userID, false)
	authPersistenceCheck(t, err)
	if !strings.HasPrefix(stored, "scrypt$") {
		t.Fatal("the account flow must keep the default credential format")
	}
	return stored
}
