package auth

import (
	"errors"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
)

// TestPasswordSuspensionOccurrence verifies one committed notification receipt and its invalidation by recovery.
func TestPasswordSuspensionOccurrence(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t, "password_suspension")
	service, err := New(pool, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	// These are the committed Auth migrations from before password suspension.
	previous := migrations.MustDefine(schema.Owner(), migrationAssets[:3])
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, previous); err != nil {
		t.Fatal(err)
	}
	const email = "occurrence@example.test"
	const password = "Fixture occurrence password 2!"
	owner, err := service.Register(ctx, "Notes recipient", email, password)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if identity, err := service.Authenticate(ctx, owner.Token); err != nil || identity.ID != owner.User.ID {
		t.Fatalf("installing the suspension ledger disturbed an earlier session: %v", err)
	}
	service, err = service.WithPasswordSuspension(&PasswordSuspensionOptions{MaxFailedAttempts: 1, Duration: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	calls := make(chan error, 3)
	for range cap(calls) {
		go func() {
			_, err := service.Login(ctx, email, "Fixture wrong password 8!")
			calls <- err
		}()
	}
	var receipt *PasswordSuspension
	for range cap(calls) {
		var suspended *PasswordSuspendedError
		if err := <-calls; !errors.As(err, &suspended) {
			t.Fatalf("expected an identity suspension, got %v", err)
		}
		if suspended.Suspension != nil {
			if receipt != nil {
				t.Fatal("competing login calls returned two threshold occurrences")
			}
			receipt = suspended.Suspension
		}
	}
	if receipt == nil {
		t.Fatal("the committed threshold attempt did not return an occurrence")
	}
	attempt, found, err := service.FindPasswordLoginAttempt(ctx, receipt.AttemptID)
	if err != nil || !found || attempt.Identity != email || attempt.SuspensionID != receipt.SuspensionID ||
		attempt.SuspendedAt == nil || attempt.FailedAttempts != 1 {
		t.Fatalf("the trusted job could not read the committed receipt: %v", err)
	}

	withoutSuspension, err := service.WithPasswordSuspension(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := withoutSuspension.Login(ctx, email, password); err != nil {
		t.Fatalf("explicitly disabling suspension still prevented proof: %v", err)
	}
	if _, err := service.Login(ctx, email, password); !errors.Is(err, ErrPasswordSuspended) {
		t.Fatalf("disabled policy changed the saved suspension: %v", err)
	}
	proof, err := service.CreatePasswordResetToken(ctx, owner.User)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.ResetPassword(ctx, ResetPasswordInput{
		Token: proof.Token, Email: email, Password: "Fixture recovered password 5!",
	}); err != nil {
		t.Fatal(err)
	}
	cleared, found, err := service.FindPasswordLoginAttempt(ctx, receipt.AttemptID)
	if err != nil || !found || cleared.SuspendedAt != nil || cleared.SuspensionID != "" || cleared.FailedAttempts != 0 {
		t.Fatalf("recovery left the old notification occurrence current: %v", err)
	}
}
