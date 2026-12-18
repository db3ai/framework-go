// Package auth uses durable application identities and revocable, opaque sessions.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"errors"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/security"
)

// ErrCredentials is returned for an unknown account or an incorrect password.
var ErrCredentials = errors.New("invalid credentials")

// ErrSession is returned for a missing, expired or revoked session.
var ErrSession = errors.New("session is unavailable")

// ErrEmailTaken identifies a duplicate account when an application allows registration.
var ErrEmailTaken = errors.New("email is already registered")

// dummyCredential has the same cost as an ordinary login and is used only when a
// lookup returns no account. Authentication still fails regardless of its result.
const dummyCredential = "scrypt$1$16384$8$1$64$000102030405060708090a0b0c0d0e0f$2d05cd998694307d09324d39091e7dc45d610b22758eed53785ff7350464575493564fea574b76976b7c97ba84a602b4c3cabfc988f8a9dec764aaf978f40d72"

// User carries the canonical account identity. Notes JSON exposes its ID, name and email.
type User struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Email string `json:"email"`
	// EmailVerifiedAt is the recorded proof for the account email. Zero indicates absent proof.
	EmailVerifiedAt time.Time `json:"-"`
	// AvatarURL is the account-owned avatar, with the provider picture as an optional default.
	AvatarURL string `json:"-"`
}

// Session is returned only at creation. The database stores a digest of Token.
type Session struct {
	User  User
	Token string
	// ExpiresAt is zero when the session has no deadline.
	ExpiresAt time.Time
	ID        string
	NewDevice bool
}

// Service combines a SQL-backed user store and a password verification service.
type Service struct {
	pool                      *sql.DB
	passwords                 security.PasswordHash
	passwordVerifier          security.PasswordHash
	dummyPassword             string
	passwordDisabled          bool
	lifetime                  time.Duration
	resetLifetime             time.Duration
	suspension                PasswordSuspensionOptions
	identities                *IdentityModel
	sessions                  *SessionModel
	providerRecords           *ProviderModel
	passwordResetRecords      *PasswordResetModel
	factorRecords             *TwoFactorModel
	persistence               persistenceBinding
	providers                 map[string]ProviderDriver
	allowProviderRegistration func(email string) bool
	factorCipher              *security.Encryption
	passkeys                  *passkeyVerifier
}

// WithSessionLifetime keeps the installed providers and factor policy with a restricted bearer lifetime.
func (service *Service) WithSessionLifetime(lifetime time.Duration) (*Service, error) {
	if lifetime <= 0 {
		return nil, errors.New("authentication requires a positive session duration")
	}
	configured := *service
	configured.lifetime = lifetime
	return &configured, nil
}

// WithProviderRegistrationPolicy returns a copy that checks the canonical email
// before creating a first account from verified external proof. A nil policy
// restores the default. Sign-in through saved links keeps using the linked owner.
func (service *Service) WithProviderRegistrationPolicy(allow func(email string) bool) *Service {
	configured := *service
	configured.allowProviderRegistration = allow
	return &configured
}

// New prepares an auth service for an app-owned pool. It does not run migrations.
func New(pool *sql.DB, duration time.Duration) (*Service, error) {
	if pool == nil || duration <= 0 {
		return nil, errors.New("authentication requires a database and a positive session duration")
	}
	passwords := security.ScryptPasswordHash{}
	return &Service{
		pool: pool, passwords: passwords, passwordVerifier: passwords, dummyPassword: dummyCredential, lifetime: duration,
		resetLifetime: time.Hour, suspension: DefaultPasswordSuspension(),
		persistence: persistenceBinding{tables: defaultPersistenceTables, schema: schema},
	}, nil
}

// WithPasswordHash configures an application-owned verifier and prepares the
// same credential format for password checks on unknown accounts.
func (service *Service) WithPasswordHash(ctx context.Context, provider security.PasswordHash) (*Service, error) {
	if provider == nil {
		return nil, errors.New("authentication requires a password hash provider")
	}
	secret, _, err := newCredential()
	if err != nil {
		return nil, err
	}
	dummy, err := provider.Hash(ctx, secret)
	if err != nil {
		return nil, err
	}
	if dummy == "" {
		return nil, errors.New("password hash provider returned an empty credential")
	}
	configured := *service
	configured.passwordVerifier = provider
	configured.dummyPassword = dummy
	return &configured, nil
}

// HashPassword uses the installed provider to produce an opaque verifier.
func (service *Service) HashPassword(ctx context.Context, plaintext string) (string, error) {
	return service.passwordVerifier.Hash(ctx, plaintext)
}

// VerifyPassword checks a supplied verifier without issuing an account session.
func (service *Service) VerifyPassword(ctx context.Context, plaintext, encoded string) (bool, error) {
	return service.passwordVerifier.Verify(ctx, plaintext, encoded)
}

// Register persists a canonical identity, password and initial session together.
func (service *Service) Register(ctx context.Context, displayName, address, plaintext string) (Session, error) {
	if service.passwordDisabled {
		return Session{}, ErrProviderUnavailable
	}
	displayName = strings.TrimSpace(displayName)
	if displayName == "" || len(utf16.Encode([]rune(displayName))) > 120 {
		return Session{}, &db.FieldError{Field: "name", Code: "name"}
	}
	var email db.EmailField
	if err := email.Set(address); err != nil {
		return Session{}, err
	}
	password := db.NewPasswordField(service.passwords, "")
	if err := password.Set(plaintext); err != nil {
		return Session{}, err
	}
	defer password.Discard()
	encoded, err := password.Prepare(ctx)
	if err != nil {
		return Session{}, err
	}
	id, err := db.NewID()
	if err != nil {
		return Session{}, err
	}
	// Registration promises an authenticated session. If its insert fails, roll
	// back the new identity so the same registration can be retried.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return Session{}, err
	}
	defer tx.Rollback()
	user := User{ID: id, Name: displayName, Email: email.Value()}
	if err := service.createIdentity(ctx, tx, user, encoded); err != nil {
		return Session{}, err
	}
	session, err := service.insertSession(ctx, tx, user)
	if err != nil {
		return Session{}, err
	}
	if err := tx.Commit(); err != nil {
		return Session{}, err
	}
	password.Commit()
	return session, nil
}

// newCredential separates a random opaque proof from the digest stored in SQL.
func newCredential() (string, [32]byte, error) {
	var random [32]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", [32]byte{}, errors.New("unable to generate an authentication credential")
	}
	token := base64.RawURLEncoding.EncodeToString(random[:])
	digest := sha256.Sum256([]byte(token))
	return token, digest, nil
}

// Authenticate resolves an unexpired session and returns its public account data.
func (service *Service) Authenticate(ctx context.Context, token string) (User, error) {
	session, err := service.AuthenticateSession(ctx, token)
	return session.User, err
}

// AuthenticateSession returns the verified account and the current public session ID.
func (service *Service) AuthenticateSession(ctx context.Context, token string) (AuthenticatedSession, error) {
	return service.authenticateSession(ctx, token, 0)
}

// AuthenticateRecent requires that the bearer session was issued within the supplied age.
// Legacy sessions remain valid for ordinary access and require a fresh sign-in for this check.
func (service *Service) AuthenticateRecent(ctx context.Context, token string, maxAge time.Duration) (User, error) {
	if maxAge <= 0 {
		return User{}, ErrSessionStale
	}
	session, err := service.authenticateSession(ctx, token, maxAge)
	return session.User, err
}

// authenticateSession uses the request scope for ordinary bearer verification.
func (service *Service) authenticateSession(ctx context.Context, token string, maxAge time.Duration) (AuthenticatedSession, error) {
	if len(token) != base64.RawURLEncoding.EncodedLen(32) {
		return AuthenticatedSession{}, ErrSession
	}
	digest := sha256.Sum256([]byte(token))
	if scope := service.requestScope(ctx); scope != nil && maxAge == 0 {
		return scope.authenticate(ctx, digest)
	}
	return service.verifySession(ctx, digest, maxAge)
}

// verifySession reads the current account and refreshes activity for a live credential.
func (service *Service) verifySession(ctx context.Context, digest [32]byte, maxAge time.Duration) (AuthenticatedSession, error) {
	row := service.pool.QueryRowContext(ctx, `SELECT `+sessionUserColumns+`,
		(?=0 OR COALESCE(sessions.issued_at BETWEEN TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(6)) AND UTC_TIMESTAMP(6), FALSE)), sessions.session_id
		FROM `+authRelation(service.persistence.tables.Sessions)+` AS sessions JOIN `+service.identityRelation()+` AS users ON users.id = sessions.user_id
		WHERE sessions.token_digest = ? AND sessions.revoked_at IS NULL AND sessions.expires_at > UTC_TIMESTAMP(6)`, maxAge, -maxAge.Microseconds(), digest[:])
	var recent bool
	var id sql.NullString
	user, err := scanUser(row, &recent, &id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return AuthenticatedSession{}, ErrSession
		}
		return AuthenticatedSession{}, err
	}
	if !recent {
		return AuthenticatedSession{}, ErrSessionStale
	}
	if service.sessions != nil {
		sessionID, err := service.touchModeledSession(ctx, user, digest[:], maxAge)
		if errors.Is(err, sql.ErrNoRows) {
			return AuthenticatedSession{}, ErrSession
		}
		if err != nil {
			return AuthenticatedSession{}, err
		}
		return AuthenticatedSession{User: user, ID: sessionID}, nil
	}
	sessionID, err := service.ensureSessionID(ctx, service.pool, digest[:], id)
	if errors.Is(err, sql.ErrNoRows) {
		return AuthenticatedSession{}, ErrSession
	}
	if err != nil {
		return AuthenticatedSession{}, err
	}
	if _, err := service.pool.ExecContext(ctx, `UPDATE `+authRelation(service.persistence.tables.Sessions)+`
		SET last_used_at=UTC_TIMESTAMP(6), ip_address=COALESCE(?,ip_address) WHERE token_digest=? AND `+activeSession,
		optionalText(sessionOptions(ctx).IPAddress), digest[:]); err != nil {
		return AuthenticatedSession{}, err
	}
	return AuthenticatedSession{User: user, ID: sessionID}, nil
}

// Logout revokes the session idempotently.
func (service *Service) Logout(ctx context.Context, token string) error {
	if len(token) != base64.RawURLEncoding.EncodedLen(32) {
		return nil
	}
	digest := sha256.Sum256([]byte(token))
	_, err := service.pool.ExecContext(ctx, `UPDATE `+authRelation(service.persistence.tables.Sessions)+` `+setRevokedSession+` WHERE token_digest=? AND `+activeSession, digest[:])
	if err == nil {
		service.forgetRequestBearers(ctx)
	}
	return err
}
