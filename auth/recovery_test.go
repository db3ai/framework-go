package auth

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/db3ai/framework-go/internal/testdb"
)

// TestSharedPasswordResetDeadlines verifies proof expiry in ordinary and app-owned transactions.
func TestSharedPasswordResetDeadlines(t *testing.T) {
	contracts := os.Getenv("DB3_CONTRACTS_DIR")
	if contracts == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared recovery proof expiry case")
	}
	var fixture struct {
		Version    int       `json:"version"`
		DefaultMS  int64     `json:"defaultMs"`
		RelativeMS int64     `json:"relativeMs"`
		AbsoluteAt time.Time `json:"absoluteAt"`
		ExpiredAt  time.Time `json:"expiredAt"`
	}
	raw, err := os.ReadFile(filepath.Join(contracts, "fixtures", "password-reset-expiry-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &fixture); err != nil || fixture.Version != 1 {
		t.Fatalf("load the version 1 recovery proof expiry fixture: %v", err)
	}

	ctx := t.Context()
	pool := testdb.Open(t, "auth_reset_deadline")
	service, err := New(pool, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	owner, err := service.Register(ctx, "Recovery fixture owner", "recovery-deadline@example.test", "Original recovery fixture password!")
	if err != nil {
		t.Fatal(err)
	}

	lifetime := time.Duration(fixture.RelativeMS) * time.Millisecond
	start := time.Now().Truncate(time.Microsecond)
	standard, err := service.CreatePasswordResetToken(ctx, owner.User)
	if err != nil {
		t.Fatal(err)
	}
	configured, err := service.WithPasswordResetLifetime(lifetime)
	if err != nil {
		t.Fatal(err)
	}
	shortDefault, err := configured.CreatePasswordResetToken(ctx, owner.User)
	if err != nil {
		t.Fatal(err)
	}
	relative, err := service.CreatePasswordResetTokenWithOptions(ctx, owner.User, PasswordResetTokenOptions{ExpiresIn: &lifetime})
	if err != nil {
		t.Fatal(err)
	}
	finish := time.Now()
	for _, item := range []struct {
		proof    IssuedReset
		lifetime time.Duration
	}{
		{standard, time.Duration(fixture.DefaultMS) * time.Millisecond},
		{shortDefault, lifetime},
		{relative, lifetime},
	} {
		if item.proof.ExpiresAt.Before(start.Add(item.lifetime)) || item.proof.ExpiresAt.After(finish.Add(item.lifetime)) {
			t.Fatal("the configured lifetime must determine expiry")
		}
	}

	options := PasswordResetTokenOptions{ExpiresAt: &fixture.AbsoluteAt, ExpiresIn: &lifetime}
	tx, err := pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	fixed, err := service.CreatePasswordResetTokenInTransactionWithOptions(ctx, tx, owner.User, options)
	if err != nil || !fixed.ExpiresAt.Equal(fixture.AbsoluteAt) {
		t.Fatalf("the absolute deadline must take precedence: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte(fixed.Token))
	var stored int64
	if err := pool.QueryRowContext(ctx, `SELECT TIMESTAMPDIFF(MICROSECOND,'1970-01-01 00:00:00',expires_at) DIV 1000
		FROM db3_go_password_reset_tokens WHERE token_digest=?`, digest[:]).Scan(&stored); err != nil || stored != fixture.AbsoluteAt.UnixMilli() {
		t.Fatalf("stored deadline must represent the supplied UTC instant: %v", err)
	}
	tx, err = pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	uncommitted, err := service.CreatePasswordResetTokenInTransactionWithOptions(ctx, tx, owner.User, options)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if usable, err := service.IsPasswordResetTokenUsable(ctx, owner.User, uncommitted.Token); err != nil || usable {
		t.Fatalf("a rolled-back proof must remain unusable: %v", err)
	}
	for _, proof := range []IssuedReset{standard, shortDefault, relative, fixed} {
		if usable, err := service.IsPasswordResetTokenUsable(ctx, owner.User, proof.Token); err != nil || !usable {
			t.Fatalf("the current proof must be usable: %v", err)
		}
	}

	immediate := time.Duration(0)
	const replacement = "Replacement recovery fixture password!"
	for _, expiry := range []PasswordResetTokenOptions{{ExpiresAt: &fixture.ExpiredAt}, {ExpiresIn: &immediate}} {
		expired, err := service.CreatePasswordResetTokenWithOptions(ctx, owner.User, expiry)
		if err != nil {
			t.Fatal(err)
		}
		if usable, err := service.IsPasswordResetTokenUsable(ctx, owner.User, expired.Token); err != nil || usable {
			t.Fatalf("the expired proof must be unusable: %v", err)
		}
		if _, err := service.ResetPassword(ctx, ResetPasswordInput{Token: expired.Token, Password: replacement}); !errors.Is(err, ErrPasswordReset) {
			t.Fatalf("the expired proof must be refused at redemption: %v", err)
		}
	}
	if _, err := service.Authenticate(ctx, owner.Token); err != nil {
		t.Fatalf("refused proofs must preserve the active session: %v", err)
	}
	if changed, err := service.ResetPassword(ctx, ResetPasswordInput{Token: fixed.Token, Password: replacement}); err != nil || changed.ID != owner.User.ID {
		t.Fatalf("the committed proof must redeem for its owner: %v", err)
	}
	if usable, err := service.IsPasswordResetTokenUsable(ctx, owner.User, fixed.Token); err != nil || usable {
		t.Fatalf("the redeemed proof must be retired: %v", err)
	}
}
