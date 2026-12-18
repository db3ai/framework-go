package auth

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"errors"
	"strings"
	"time"

	"github.com/db3ai/framework-go/db"
)

// ErrPasswordReset identifies unavailable, used or mismatched recovery proof.
var ErrPasswordReset = errors.New("password reset proof is unavailable")

// IssuedReset contains the secret to deliver through the application's private recovery channel.
type IssuedReset struct {
	User      User
	Token     string
	ExpiresAt time.Time
}

// ResetPasswordInput binds a recovery secret to a new password and an optional account email.
type ResetPasswordInput struct {
	Token    string
	Email    string
	Password string
}

// PasswordResetTokenOptions sets the expiry for a single recovery proof.
type PasswordResetTokenOptions struct {
	// ExpiresAt supplies an absolute deadline and takes precedence over ExpiresIn.
	ExpiresAt *time.Time
	// ExpiresIn supplies a relative lifetime. A zero duration expires immediately.
	ExpiresIn *time.Duration
}

// WithPasswordResetLifetime copies the service with a default lifetime for new recovery proofs.
func (service *Service) WithPasswordResetLifetime(lifetime time.Duration) (*Service, error) {
	if lifetime <= 0 {
		return nil, errors.New("authentication requires a positive password reset duration")
	}
	configured := *service
	configured.resetLifetime = lifetime
	return &configured, nil
}

// FindByEmail resolves a canonical identity for trusted account workflows.
// The boolean reports whether the submitted address identifies an account.
func (service *Service) FindByEmail(ctx context.Context, address string) (User, bool, error) {
	var email db.EmailField
	if err := email.Set(address); err != nil {
		return User{}, false, err
	}
	user, err := scanUser(service.pool.QueryRowContext(ctx, "SELECT "+userColumns+" FROM "+service.identityRelation()+" WHERE email=?", email.Value()))
	if errors.Is(err, sql.ErrNoRows) {
		return User{}, false, nil
	}
	if err != nil {
		return User{}, false, err
	}
	return user, true, nil
}

// CreatePasswordResetToken issues an expiring proof for an already resolved account.
// The raw secret is returned once so the caller can deliver it privately.
func (service *Service) CreatePasswordResetToken(ctx context.Context, user User) (IssuedReset, error) {
	return service.CreatePasswordResetTokenWithOptions(ctx, user, PasswordResetTokenOptions{})
}

// CreatePasswordResetTokenWithOptions issues a private proof with an optional per-proof expiry.
func (service *Service) CreatePasswordResetTokenWithOptions(ctx context.Context, user User, options PasswordResetTokenOptions) (IssuedReset, error) {
	if !db.ValidID(user.ID) {
		return IssuedReset{}, ErrPasswordReset
	}
	// Serialize issuance with changes to the account and to outstanding proofs.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return IssuedReset{}, err
	}
	defer tx.Rollback()
	proof, err := service.CreatePasswordResetTokenInTransactionWithOptions(ctx, tx, user, options)
	if err != nil {
		return IssuedReset{}, err
	}
	if err := tx.Commit(); err != nil {
		return IssuedReset{}, err
	}
	return proof, nil
}

// CreatePasswordResetTokenInTransaction lets an app commit proof issuance and sealed delivery together.
// The caller owns the transaction and may deliver the proof only after its commit.
func (service *Service) CreatePasswordResetTokenInTransaction(ctx context.Context, tx *sql.Tx, user User) (IssuedReset, error) {
	return service.CreatePasswordResetTokenInTransactionWithOptions(ctx, tx, user, PasswordResetTokenOptions{})
}

// CreatePasswordResetTokenInTransactionWithOptions applies per-proof expiry to an app-owned transaction.
// Deliver the secret only after the caller commits that transaction.
func (service *Service) CreatePasswordResetTokenInTransactionWithOptions(ctx context.Context, tx *sql.Tx, user User, options PasswordResetTokenOptions) (IssuedReset, error) {
	if tx == nil || !db.ValidID(user.ID) {
		return IssuedReset{}, ErrPasswordReset
	}
	token, digest, err := newCredential()
	if err != nil {
		return IssuedReset{}, err
	}
	current, err := scanUser(tx.QueryRowContext(ctx, "SELECT "+userColumns+" FROM "+service.identityRelation()+" WHERE id=? FOR UPDATE", user.ID))
	if errors.Is(err, sql.ErrNoRows) || err == nil && current.Email != user.Email {
		return IssuedReset{}, ErrPasswordReset
	}
	if err != nil {
		return IssuedReset{}, err
	}
	lifetime := service.resetLifetime
	if options.ExpiresIn != nil {
		lifetime = *options.ExpiresIn
	}
	deadline := time.Now().Add(lifetime)
	if options.ExpiresAt != nil {
		deadline = *options.ExpiresAt
	}
	expiresAt := deadline.UTC().Truncate(time.Microsecond)
	if expiresAt.Year() < 1000 || expiresAt.Year() > 9999 {
		return IssuedReset{}, errors.New("invalid password reset expiry")
	}
	if service.passwordResetRecords != nil {
		err = service.passwordResetRecords.insert(ctx, tx, current, digest[:], expiresAt)
	} else {
		_, err = tx.ExecContext(ctx, `INSERT INTO `+authRelation(service.persistence.tables.PasswordResets)+` (token_digest,user_id,email,expires_at,created_at)
			VALUES (?,?,?,?,UTC_TIMESTAMP(6))`, digest[:], current.ID, current.Email, expiresAt.Format("2006-01-02 15:04:05.000000"))
	}
	if err != nil {
		return IssuedReset{}, err
	}
	return IssuedReset{User: current, Token: token, ExpiresAt: expiresAt}, nil
}

// IsPasswordResetTokenUsable checks a previously issued proof against the account's current address.
func (service *Service) IsPasswordResetTokenUsable(ctx context.Context, user User, token string) (bool, error) {
	if len(token) != base64.RawURLEncoding.EncodedLen(32) || !db.ValidID(user.ID) {
		return false, nil
	}
	digest := sha256.Sum256([]byte(token))
	var valid bool
	err := service.pool.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT 1 FROM `+authRelation(service.persistence.tables.PasswordResets)+` proof
		JOIN `+service.identityRelation()+` account ON account.id=proof.user_id AND account.email=proof.email
		WHERE proof.token_digest=? AND proof.user_id=? AND proof.email=?
			AND proof.used_at IS NULL AND proof.expires_at>UTC_TIMESTAMP(6)
	)`, digest[:], user.ID, user.Email).Scan(&valid)
	return valid, err
}

// ResetPassword consumes the account's recovery proofs and revokes its sessions when a new password commits.
// Credential hashing runs before the account lock. Proof validity is checked again inside that lock.
func (service *Service) ResetPassword(ctx context.Context, input ResetPasswordInput) (User, error) {
	if service.passwordDisabled {
		return User{}, ErrProviderUnavailable
	}
	if len(input.Token) != base64.RawURLEncoding.EncodedLen(32) {
		return User{}, ErrPasswordReset
	}
	digest := sha256.Sum256([]byte(input.Token))
	var account, tokenEmail string
	err := service.pool.QueryRowContext(ctx, `SELECT user_id,email FROM `+authRelation(service.persistence.tables.PasswordResets)+`
		WHERE token_digest=? AND used_at IS NULL AND expires_at>UTC_TIMESTAMP(6)`, digest[:]).Scan(&account, &tokenEmail)
	if errors.Is(err, sql.ErrNoRows) {
		return User{}, ErrPasswordReset
	}
	if err != nil {
		return User{}, err
	}
	if address := strings.TrimSpace(input.Email); address != "" {
		var email db.EmailField
		if email.Set(address) != nil || email.Value() != tokenEmail {
			return User{}, ErrPasswordReset
		}
	}
	password := db.NewPasswordField(service.passwords, "")
	if err := password.Set(input.Password); err != nil {
		return User{}, err
	}
	defer password.Discard()
	encoded, err := password.Prepare(ctx)
	if err != nil {
		return User{}, err
	}
	// Lock the identity before its account, in the same order as password sign-in.
	// Consuming a proof, replacing the credential, releasing the suspension and
	// revoking sessions commit together.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return User{}, err
	}
	defer tx.Rollback()
	attempt, err := service.lockPasswordAttempt(ctx, tx, tokenEmail)
	if err != nil {
		return User{}, err
	}
	user, err := scanUser(tx.QueryRowContext(ctx, "SELECT "+userColumns+" FROM "+service.identityRelation()+" WHERE id=? FOR UPDATE", account))
	if errors.Is(err, sql.ErrNoRows) || err == nil && user.Email != tokenEmail {
		return User{}, ErrPasswordReset
	}
	if err != nil {
		return User{}, err
	}
	var usable int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM `+authRelation(service.persistence.tables.PasswordResets)+`
		WHERE token_digest=? AND user_id=? AND used_at IS NULL AND expires_at>UTC_TIMESTAMP(6) FOR UPDATE`,
		digest[:], user.ID).Scan(&usable)
	if errors.Is(err, sql.ErrNoRows) {
		return User{}, ErrPasswordReset
	}
	if err != nil {
		return User{}, err
	}
	if err := service.replacePassword(ctx, tx, user, encoded); err != nil {
		return User{}, err
	}
	if err := clearPasswordAttempt(ctx, tx, attempt.digest); err != nil {
		return User{}, err
	}
	if err := tx.Commit(); err != nil {
		return User{}, err
	}
	service.forgetRequestBearers(ctx)
	return user, nil
}

// replacePassword updates a locked account and retires its outstanding credentials together.
func (service *Service) replacePassword(ctx context.Context, tx *sql.Tx, user User, encoded string) error {
	if _, err := service.writePasswordCredential(ctx, tx, user, encoded); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE "+authRelation(service.persistence.tables.PasswordResets)+" SET used_at=UTC_TIMESTAMP(6) WHERE user_id=? AND used_at IS NULL", user.ID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, service.revokeAccountSessions(), user.ID); err != nil {
		return err
	}
	return service.invalidatePendingFactors(ctx, tx, user.ID)
}
