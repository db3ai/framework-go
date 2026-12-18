package auth

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/db3ai/framework-go/db"
)

// PasswordSuspensionOptions determines when consecutive failures pause password sign-in.
type PasswordSuspensionOptions struct {
	// MaxFailedAttempts is the allowed consecutive failure count before suspension.
	MaxFailedAttempts uint32
	// Duration is the cooldown before another password verification is allowed.
	Duration time.Duration
}

// DefaultPasswordSuspension returns the common policy for new authentication services.
func DefaultPasswordSuspension() PasswordSuspensionOptions {
	return PasswordSuspensionOptions{MaxFailedAttempts: 20, Duration: 15 * time.Minute}
}

// WithPasswordSuspension configures password verification while retaining the service's other settings.
// A nil policy disables failed-attempt bookkeeping for password sign-in.
func (service *Service) WithPasswordSuspension(policy *PasswordSuspensionOptions) (*Service, error) {
	configured := *service
	if policy == nil {
		configured.suspension = PasswordSuspensionOptions{}
		return &configured, nil
	}
	if policy.MaxFailedAttempts < 1 || policy.MaxFailedAttempts > 1_000_000 ||
		policy.Duration < time.Second || policy.Duration > 24*time.Hour || policy.Duration%time.Millisecond != 0 {
		return nil, errors.New("password suspension requires 1 to 1000000 failures and a duration of 1000 to 86400000 milliseconds")
	}
	configured.suspension = *policy
	return &configured, nil
}

// ErrPasswordSuspended is the same public refusal for known and unknown identities.
var ErrPasswordSuspended = errors.New("Too many sign-in attempts. Try again later or use password recovery.")

// PasswordSuspension identifies one committed transition for trusted recovery delivery.
type PasswordSuspension struct {
	AttemptID    string `json:"attemptId"`
	SuspensionID string `json:"suspensionId"`
}

// PasswordLoginAttempt is the private saved state a trusted job reads by attempt ID.
type PasswordLoginAttempt struct {
	ID             string
	Identity       string
	FailedAttempts uint32
	SuspendedAt    *time.Time
	SuspensionID   string
}

// PasswordSuspendedError refuses password sign-in during the cooldown.
// Suspension is present only on the request that committed the transition.
type PasswordSuspendedError struct {
	Suspension *PasswordSuspension `json:"-"`
}

// Error returns the public message without account or transition metadata.
func (*PasswordSuspendedError) Error() string { return ErrPasswordSuspended.Error() }

// Unwrap supports matching the refusal independently of its server-only details.
func (*PasswordSuspendedError) Unwrap() error { return ErrPasswordSuspended }

// FindPasswordLoginAttempt loads a committed occurrence for application-owned recovery jobs.
// The caller compares SuspensionID and resolves the current account before delivering anything.
func (service *Service) FindPasswordLoginAttempt(ctx context.Context, id string) (PasswordLoginAttempt, bool, error) {
	var attempt PasswordLoginAttempt
	if !db.ValidID(id) {
		return attempt, false, nil
	}
	var suspended sql.NullInt64
	err := service.pool.QueryRowContext(ctx, `SELECT id,COALESCE(identity,''),failed_attempts,
		TIMESTAMPDIFF(MICROSECOND,'1970-01-01 00:00:00',suspended_at),COALESCE(suspension_id,'')
		FROM db3_go_password_login_attempts WHERE id=?`, id).
		Scan(&attempt.ID, &attempt.Identity, &attempt.FailedAttempts, &suspended, &attempt.SuspensionID)
	if errors.Is(err, sql.ErrNoRows) {
		return PasswordLoginAttempt{}, false, nil
	}
	if err != nil {
		return PasswordLoginAttempt{}, false, err
	}
	if suspended.Valid {
		at := time.UnixMicro(suspended.Int64).UTC()
		attempt.SuspendedAt = &at
	}
	return attempt, true, nil
}

type passwordAttempt struct {
	id       string
	digest   [32]byte
	failures uint32
	active   bool
}

type passwordAccountReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// Login verifies the submitted password and persists the authorized first-factor outcome.
func (service *Service) Login(ctx context.Context, address, plaintext string) (Session, error) {
	if service.providers["password"] != nil {
		proof, err := json.Marshal(map[string]string{"email": address, "password": plaintext})
		if err != nil {
			return Session{}, err
		}
		return service.IssueTokenForProvider(ctx, "password", proof)
	}
	if service.passwordDisabled {
		return Session{}, ErrProviderUnavailable
	}
	var email db.EmailField
	if email.Set(address) != nil || plaintext == "" {
		return Session{}, ErrCredentials
	}
	identity := email.Value()
	if service.suspension.MaxFailedAttempts == 0 {
		return service.loginWithoutSuspension(ctx, identity, plaintext)
	}
	// Serialize proofs and recovery for this identity so only the threshold
	// transition can return an occurrence, and no later proof clears it.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return Session{}, err
	}
	defer tx.Rollback()
	attempt, err := service.lockPasswordAttempt(ctx, tx, identity)
	if err != nil {
		return Session{}, err
	}
	if attempt.active {
		if err := tx.Commit(); err != nil {
			return Session{}, err
		}
		return Session{}, &PasswordSuspendedError{}
	}
	user, hash, err := service.verifyPassword(ctx, tx, identity, plaintext)
	if errors.Is(err, ErrCredentials) {
		return Session{}, service.commitPasswordFailure(ctx, tx, attempt)
	}
	if err != nil {
		return Session{}, err
	}
	if err := clearPasswordAttempt(ctx, tx, attempt.digest); err != nil {
		return Session{}, err
	}
	return service.finishPasswordLogin(ctx, tx, user, hash)
}

// loginWithoutSuspension keeps verification outside the account transaction when counting is disabled.
func (service *Service) loginWithoutSuspension(ctx context.Context, email, plaintext string) (Session, error) {
	user, hash, err := service.verifyPassword(ctx, service.pool, email, plaintext)
	if err != nil {
		return Session{}, err
	}
	// Recheck the credential under its account lock before issuing a session.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return Session{}, err
	}
	defer tx.Rollback()
	return service.finishPasswordLogin(ctx, tx, user, hash)
}

// verifyPassword performs equivalent verification for an unknown or passwordless identity.
func (service *Service) verifyPassword(ctx context.Context, reader passwordAccountReader, email, plaintext string) (User, string, error) {
	user, stored, err := service.readPasswordAccount(ctx, reader, "email=?", email, false)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return User{}, "", err
	}
	hasPassword := err == nil && user.Email == email && stored != ""
	if !hasPassword {
		stored = service.dummyPassword
	}
	verified, err := service.VerifyPassword(ctx, plaintext, stored)
	if err != nil {
		return User{}, "", err
	}
	if !hasPassword || !verified {
		return User{}, "", ErrCredentials
	}
	return user, stored, nil
}

// finishPasswordLogin revalidates the verified account and credential before issuing a session or factor challenge.
func (service *Service) finishPasswordLogin(ctx context.Context, tx *sql.Tx, verified User, hash string) (Session, error) {
	user, current, err := service.readPasswordAccount(ctx, tx, "id=?", verified.ID, true)
	if errors.Is(err, sql.ErrNoRows) || err == nil && (current != hash || user.Email != verified.Email) {
		return Session{}, ErrCredentials
	}
	if err != nil {
		return Session{}, err
	}
	if service.providerRecords != nil {
		if err := service.touchModeledPassword(ctx, tx, user); err != nil {
			return Session{}, err
		}
	}
	return service.finishVerifiedSignIn(ctx, tx, user)
}

// lockPasswordAttempt admits one verifier or recovery transaction for the exact normalized email.
func (service *Service) lockPasswordAttempt(ctx context.Context, tx *sql.Tx, email string) (passwordAttempt, error) {
	attempt := passwordAttempt{digest: sha256.Sum256([]byte(email))}
	id, err := db.NewID()
	if err != nil {
		return attempt, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO db3_go_password_login_attempts
		(identity_hash,id,identity,created_at,updated_at) VALUES (?,?,?,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3))
		ON DUPLICATE KEY UPDATE identity=VALUES(identity),updated_at=GREATEST(updated_at,UTC_TIMESTAMP(3))`, attempt.digest[:], id, email); err != nil {
		return attempt, err
	}
	err = tx.QueryRowContext(ctx, `SELECT id,IF(suspended_at IS NULL,failed_attempts,0),
		COALESCE(UTC_TIMESTAMP(3)<TIMESTAMPADD(MICROSECOND,?,suspended_at),0)
		FROM db3_go_password_login_attempts WHERE identity_hash=? FOR UPDATE`,
		service.suspension.Duration.Microseconds(), attempt.digest[:]).Scan(&attempt.id, &attempt.failures, &attempt.active)
	return attempt, err
}

// commitPasswordFailure saves the count and exposes a new suspension only after its transaction commits.
func (service *Service) commitPasswordFailure(ctx context.Context, tx *sql.Tx, attempt passwordAttempt) error {
	failures := min(attempt.failures, math.MaxUint32-1) + 1
	if failures < service.suspension.MaxFailedAttempts {
		if _, err := tx.ExecContext(ctx, `UPDATE db3_go_password_login_attempts
			SET failed_attempts=?,suspended_at=NULL,suspension_id=NULL,updated_at=UTC_TIMESTAMP(3)
			WHERE identity_hash=?`, failures, attempt.digest[:]); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		return ErrCredentials
	}
	occurrence, err := db.NewID()
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_password_login_attempts
		SET failed_attempts=?,suspended_at=UTC_TIMESTAMP(3),suspension_id=?,updated_at=UTC_TIMESTAMP(3)
		WHERE identity_hash=?`, failures, occurrence, attempt.digest[:]); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return &PasswordSuspendedError{Suspension: &PasswordSuspension{AttemptID: attempt.id, SuspensionID: occurrence}}
}

// clearPasswordAttempt resets state inside the transaction that accepted password proof or recovery.
func clearPasswordAttempt(ctx context.Context, tx *sql.Tx, digest [32]byte) error {
	_, err := tx.ExecContext(ctx, `UPDATE db3_go_password_login_attempts
		SET failed_attempts=0,suspended_at=NULL,suspension_id=NULL,updated_at=UTC_TIMESTAMP(3)
		WHERE identity_hash=?`, digest[:])
	return err
}
