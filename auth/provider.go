package auth

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"regexp"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db"
)

// ErrProviderUnavailable reports a namespace that the host has not registered.
var ErrProviderUnavailable = errors.New("sign-in provider is unavailable")

// ErrProviderVerification reports unavailable proof infrastructure without exposing provider details.
var ErrProviderVerification = errors.New("sign-in provider could not be verified")

// ErrProviderLinked reports an ownership or same-provider conflict without revealing another account.
var ErrProviderLinked = errors.New("sign-in provider is already connected")

// ProviderLinkedError identifies the account holding a verified external subject.
// Hosts may use the identifier to request fresh source proof and should keep it out of responses.
type ProviderLinkedError struct {
	// Provider is the verified sign-in namespace.
	Provider string
	// ProviderUserID is the verified subject within the namespace.
	ProviderUserID string
	// UserID is the account whose sign-in already uses the subject.
	UserID string
}

// Error describes the conflict without revealing the subject or account.
func (*ProviderLinkedError) Error() string { return ErrProviderLinked.Error() }

// Unwrap preserves existing errors.Is checks for provider-link conflicts.
func (*ProviderLinkedError) Unwrap() error { return ErrProviderLinked }

// ErrLastProvider protects the final sign-in method on an account.
var ErrLastProvider = errors.New("the last sign-in provider cannot be removed")

// ErrSessionStale requires a fresh sign-in before a sensitive account change.
var ErrSessionStale = errors.New("sign in again to manage sign-in providers")

var providerName = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

const providerSchema = `CREATE TABLE IF NOT EXISTS db3_go_auth_providers (
	id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
	user_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	provider VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	subject VARBINARY(255) NOT NULL,
	email VARCHAR(255) CHARACTER SET utf8mb4 NULL,
	label VARCHAR(255) CHARACTER SET utf8mb4 NULL,
	avatar_url VARCHAR(2048) CHARACTER SET utf8mb4 NULL,
	UNIQUE KEY (provider, subject),
	UNIQUE KEY (user_id, provider),
	FOREIGN KEY (user_id) REFERENCES db3_go_users(id) ON DELETE CASCADE
) ENGINE=InnoDB`

const passwordLabel = "Password"

// ProviderDriver verifies opaque provider proof. The service owns accounts, links and sessions.
type ProviderDriver interface {
	Provider() string
	Verify(context.Context, json.RawMessage) (*ProviderProfile, error)
}

// ProviderProfile supplies a stable issuer-scoped subject and optional display metadata.
// Email may provision a new account. The subject alone identifies an existing provider link.
type ProviderProfile struct {
	Subject   string
	Email     string
	Name      string
	Label     string
	AvatarURL string
	// EmailVerifiedAt is the verification time when the issuer is authoritative for Email.
	EmailVerifiedAt *time.Time
	// Profile contains optional provider-specific claims for trusted callers.
	Profile map[string]any
}

// verifiedProviderProfile carries the validated identity and its pre-encoded private metadata.
type verifiedProviderProfile struct {
	ProviderProfile
	metadata *string
}

// ProviderSummary exposes account-owned display metadata and the removal identifier.
type ProviderSummary struct {
	ID        string  `json:"id"`
	Provider  string  `json:"provider"`
	Label     *string `json:"label"`
	Email     *string `json:"email"`
	AvatarURL *string `json:"avatarUrl"`
}

// WithProvider returns an authentication service with one additional registered driver.
// The driver must safely verify concurrent requests and must bind its subject to its issuer.
func (service *Service) WithProvider(driver ProviderDriver) (*Service, error) {
	if driver == nil {
		return nil, ErrProviderUnavailable
	}
	name := driver.Provider()
	if name == "password" || !providerName.MatchString(name) || service.providers[name] != nil {
		return nil, ErrProviderUnavailable
	}
	configured := *service
	configured.providers = make(map[string]ProviderDriver, len(service.providers)+1)
	maps.Copy(configured.providers, service.providers)
	configured.providers[name] = driver
	return &configured, nil
}

// ProvidersFor lists only settings-safe metadata for the authorized account.
func (service *Service) ProvidersFor(ctx context.Context, user User) ([]ProviderSummary, error) {
	query := "SELECT id,provider,label,email,avatar_url FROM " +
		authRelation(service.persistence.tables.Providers) + " WHERE user_id=?"
	values := []any{user.ID}
	if !service.ownsPasswordProvider() && service.providers["password"] == nil {
		// A single snapshot keeps the legacy account password and external links consistent.
		query = `SELECT id,provider,label,email,avatar_url FROM (
			SELECT id, 'password' AS provider, 'Password' AS label, email, NULL AS avatar_url
			FROM ` + service.identityRelation() + ` WHERE id=? AND password_hash<>'' UNION ALL ` +
			query + ") AS owned_providers"
		values = append(values, user.ID)
	}
	rows, err := service.pool.QueryContext(ctx, query+" ORDER BY provider,id", values...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]ProviderSummary, 0)
	for rows.Next() {
		var provider ProviderSummary
		if err := rows.Scan(&provider.ID, &provider.Provider, &provider.Label, &provider.Email, &provider.AvatarURL); err != nil {
			return nil, err
		}
		result = append(result, provider)
	}
	return result, rows.Err()
}

// AddPasswordProvider enables password sign-in for an authorized account with no existing password.
func (service *Service) AddPasswordProvider(ctx context.Context, user User, plaintext string) (ProviderSummary, error) {
	if service.passwordDisabled {
		return ProviderSummary{}, ErrProviderUnavailable
	}
	field := db.NewPasswordField(service.passwords, "")
	if err := field.Set(plaintext); err != nil {
		return ProviderSummary{}, err
	}
	defer field.Discard()
	hash, err := field.Prepare(ctx)
	if err != nil {
		return ProviderSummary{}, err
	}
	// A second add must not replace the password selected by the first successful request.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return ProviderSummary{}, err
	}
	defer tx.Rollback()
	account, exists, err := service.lockProviderAccount(ctx, tx, user.ID)
	if err != nil {
		return ProviderSummary{}, err
	}
	if exists {
		return ProviderSummary{}, ErrProviderLinked
	}
	id, err := service.writePasswordCredential(ctx, tx, account, hash)
	if err != nil {
		return ProviderSummary{}, err
	}
	if err := tx.Commit(); err != nil {
		return ProviderSummary{}, err
	}
	return ProviderSummary{ID: id, Provider: "password", Label: optionalText(passwordLabel), Email: optionalText(account.Email)}, nil
}

// LinkProvider verifies the external proof and links it to an explicitly authorized account.
func (service *Service) LinkProvider(ctx context.Context, user User, name string, proof json.RawMessage) (ProviderSummary, error) {
	profile, err := service.verifyProvider(ctx, name, proof)
	if err != nil {
		return ProviderSummary{}, err
	}
	// Serializing on the account prevents a link and a concurrent removal from stranding it.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return ProviderSummary{}, err
	}
	defer tx.Rollback()
	if _, _, err := service.lockProviderAccount(ctx, tx, user.ID); err != nil {
		return ProviderSummary{}, err
	}
	link, err := service.saveProvider(ctx, tx, user.ID, name, profile, false)
	if err != nil {
		return ProviderSummary{}, err
	}
	if err := tx.Commit(); err != nil {
		return ProviderSummary{}, err
	}
	return link, nil
}

// UnlinkProvider removes an account-owned link identified by its ID or namespace.
// Checks for the last usable credential and the deletion use the same account lock.
func (service *Service) UnlinkProvider(ctx context.Context, user User, target string) (bool, error) {
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	_, hasPassword, err := service.lockProviderAccount(ctx, tx, user.ID)
	if err != nil {
		return false, err
	}
	hasLegacyPassword := hasPassword && !service.ownsPasswordProvider()
	legacyTarget := hasLegacyPassword && (target == user.ID || target == "password" && service.providers["password"] == nil)
	var linkID string
	table := authRelation(service.persistence.tables.Providers)
	if !legacyTarget {
		err = tx.QueryRowContext(ctx, "SELECT id FROM "+table+" WHERE user_id=? AND (id=? OR provider=?)",
			user.ID, target, target).Scan(&linkID)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
	}
	var remaining int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE user_id=?", user.ID).Scan(&remaining); err != nil {
		return false, err
	}
	if !legacyTarget {
		remaining--
		if hasLegacyPassword && service.providers["password"] == nil {
			remaining++
		}
	}
	if remaining == 0 {
		return false, ErrLastProvider
	}
	if legacyTarget {
		_, err = tx.ExecContext(ctx, "UPDATE "+service.identityRelation()+" SET password_hash='' WHERE id=?", user.ID)
	} else {
		_, err = tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE user_id=? AND id=?", user.ID, linkID)
	}
	if err != nil {
		return false, err
	}
	if err := service.invalidatePendingFactors(ctx, tx, user.ID); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// IssueTokenForProvider verifies external proof and signs in the linked account.
// An unseen subject may register a new account if its provider supplied an unused email.
func (service *Service) IssueTokenForProvider(ctx context.Context, name string, proof json.RawMessage) (Session, error) {
	profile, err := service.verifyProvider(ctx, name, proof)
	if err != nil {
		return Session{}, err
	}
	owner, err := service.findProviderOwner(ctx, name, profile.Subject)
	if err != nil || owner != "" {
		if err != nil {
			return Session{}, err
		}
		return service.issueProviderSession(ctx, owner, name, profile)
	}
	session, err := service.registerProviderAccount(ctx, name, profile)
	if !errors.Is(err, ErrEmailTaken) && !errors.Is(err, ErrProviderLinked) {
		return session, err
	}
	// A simultaneous registration may have committed the exact subject already.
	// A matching email alone never proves the existing account belongs to this provider.
	owner, lookupErr := service.findProviderOwner(ctx, name, profile.Subject)
	if lookupErr != nil {
		return Session{}, lookupErr
	}
	if owner == "" {
		return Session{}, err
	}
	return service.issueProviderSession(ctx, owner, name, profile)
}

// IssueTokenForLinkedProvider signs in an already linked subject without creating an account.
func (service *Service) IssueTokenForLinkedProvider(ctx context.Context, name string, proof json.RawMessage) (Session, error) {
	profile, err := service.verifyProvider(ctx, name, proof)
	if err != nil {
		return Session{}, err
	}
	owner, err := service.findProviderOwner(ctx, name, profile.Subject)
	if err != nil {
		return Session{}, err
	}
	if owner == "" {
		return Session{}, ErrCredentials
	}
	return service.issueProviderSession(ctx, owner, name, profile)
}

// registerProviderAccount commits the new identity, first link and session together.
func (service *Service) registerProviderAccount(ctx context.Context, name string, profile verifiedProviderProfile) (Session, error) {
	if profile.Email == "" || (service.allowProviderRegistration != nil && !service.allowProviderRegistration(profile.Email)) {
		return Session{}, ErrCredentials
	}
	id, err := db.NewID()
	if err != nil {
		return Session{}, err
	}
	displayName := strings.TrimSpace(profile.Name)
	if displayName == "" || len(utf16.Encode([]rune(displayName))) > 120 {
		displayName, _, _ = strings.Cut(profile.Email, "@")
		if len(utf16.Encode([]rune(displayName))) > 120 {
			displayName = "User"
		}
	}
	user := User{ID: id, Name: displayName, Email: profile.Email, AvatarURL: profile.AvatarURL}
	if profile.EmailVerifiedAt != nil {
		user.EmailVerifiedAt = *profile.EmailVerifiedAt
	}
	// Rolling back a competing insert leaves no account without a working sign-in path.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return Session{}, err
	}
	defer tx.Rollback()
	if err := service.createIdentity(ctx, tx, user, ""); err != nil {
		return Session{}, err
	}
	if _, err := service.saveProvider(ctx, tx, user.ID, name, profile, true); err != nil {
		return Session{}, err
	}
	session, err := service.insertSession(ctx, tx, user)
	if err != nil {
		return Session{}, err
	}
	if err := tx.Commit(); err != nil {
		return Session{}, err
	}
	return session, nil
}

// issueProviderSession rechecks the link under its owner's lock before issuing a session.
func (service *Service) issueProviderSession(ctx context.Context, owner, name string, profile verifiedProviderProfile) (Session, error) {
	// Refresh the owned link and any missing avatar in the same transaction as verified sign-in.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return Session{}, err
	}
	defer tx.Rollback()
	user, _, err := service.lockProviderAccount(ctx, tx, owner)
	if err != nil {
		return Session{}, err
	}
	var link string
	err = tx.QueryRowContext(ctx, `SELECT id FROM `+authRelation(service.persistence.tables.Providers)+` WHERE user_id=? AND provider=? AND subject=? FOR UPDATE`,
		user.ID, name, []byte(profile.Subject)).Scan(&link)
	if errors.Is(err, sql.ErrNoRows) {
		return Session{}, ErrCredentials
	}
	if err != nil {
		return Session{}, err
	}
	if service.providerRecords != nil {
		if _, err := service.refreshModeledProvider(ctx, tx, link, user.ID, user.ID, name, profile, true); err != nil {
			return Session{}, err
		}
	} else {
		if err := service.refreshProvider(ctx, tx, link, profile); err != nil {
			return Session{}, err
		}
	}
	if user.AvatarURL == "" && profile.AvatarURL != "" {
		if _, err := tx.ExecContext(ctx, "UPDATE "+service.identityRelation()+" SET avatar_url=? WHERE id=?", profile.AvatarURL, user.ID); err != nil {
			return Session{}, err
		}
		user.AvatarURL = profile.AvatarURL
	}
	return service.finishVerifiedSignIn(ctx, tx, user)
}

// verifyProvider validates a trusted driver's bounded storage projection before any transaction.
func (service *Service) verifyProvider(ctx context.Context, name string, proof json.RawMessage) (verifiedProviderProfile, error) {
	driver := service.providers[name]
	if driver == nil {
		return verifiedProviderProfile{}, ErrProviderUnavailable
	}
	profile, err := driver.Verify(ctx, proof)
	if err != nil {
		return verifiedProviderProfile{}, err
	}
	if profile == nil || profile.Subject == "" || len(profile.Subject) > 255 || !utf8.ValidString(profile.Subject) ||
		len(utf16.Encode([]rune(profile.Label))) > 255 || len(utf16.Encode([]rune(profile.AvatarURL))) > 2048 {
		return verifiedProviderProfile{}, ErrCredentials
	}
	canonical := *profile
	canonical.EmailVerifiedAt = nil
	if canonical.Email != "" {
		var email db.EmailField
		if email.Set(canonical.Email) != nil {
			return verifiedProviderProfile{}, ErrCredentials
		}
		canonical.Email = email.Value()
		if stamp := profile.EmailVerifiedAt; stamp != nil && !stamp.IsZero() {
			verified := stamp.UTC().Truncate(time.Millisecond)
			if verified.Year() < 1000 || verified.Year() > 9999 {
				return verifiedProviderProfile{}, ErrProviderVerification
			}
			canonical.EmailVerifiedAt = &verified
		}
	}
	canonical.Name = strings.TrimSpace(canonical.Name)
	if len(utf16.Encode([]rune(canonical.Name))) > 255 {
		canonical.Name = ""
	}
	if canonical.Label == "" {
		canonical.Label = name
		if canonical.Email != "" && len(utf16.Encode([]rune(name+": "+canonical.Email))) <= 255 {
			canonical.Label = name + ": " + canonical.Email
		}
	}
	var metadata *string
	if canonical.Profile != nil {
		encoded, err := json.Marshal(canonical.Profile)
		if err != nil {
			return verifiedProviderProfile{}, ErrProviderVerification
		}
		metadata = optionalText(string(encoded))
	}
	return verifiedProviderProfile{ProviderProfile: canonical, metadata: metadata}, nil
}

// findProviderOwner looks up a stable external subject without acquiring an account lock.
func (service *Service) findProviderOwner(ctx context.Context, name, subject string) (string, error) {
	var owner string
	err := service.pool.QueryRowContext(ctx, `SELECT user_id FROM `+authRelation(service.persistence.tables.Providers)+` WHERE provider=? AND subject=?`, name, []byte(subject)).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return owner, err
}

// lockProviderAccount orders password, provider and session writes around a canonical account.
func (service *Service) lockProviderAccount(ctx context.Context, tx *sql.Tx, id string) (User, bool, error) {
	if service.ownsPasswordProvider() {
		user, hash, err := service.readPasswordAccount(ctx, tx, "id=?", id, true)
		if errors.Is(err, sql.ErrNoRows) {
			return User{}, false, ErrSession
		}
		return user, hash != "", err
	}
	var hasPassword bool
	user, err := scanUser(tx.QueryRowContext(ctx, "SELECT "+userColumns+",password_hash<>'' FROM "+service.identityRelation()+" WHERE id=? FOR UPDATE", id), &hasPassword)
	if errors.Is(err, sql.ErrNoRows) {
		return User{}, false, ErrSession
	}
	return user, hasPassword, err
}

// saveProvider reserves the two unique keys and refreshes only an owned exact subject.
func (service *Service) saveProvider(ctx context.Context, tx *sql.Tx, owner, name string, profile verifiedProviderProfile, used bool) (ProviderSummary, error) {
	if service.providerRecords != nil {
		return service.saveModeledProvider(ctx, tx, owner, name, profile, used)
	}
	id, err := db.NewID()
	if err != nil {
		return ProviderSummary{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO `+authRelation(service.persistence.tables.Providers)+` (id,user_id,provider,subject) VALUES (?,?,?,?) ON DUPLICATE KEY UPDATE id=id`,
		id, owner, name, []byte(profile.Subject))
	if err != nil {
		return ProviderSummary{}, err
	}
	var linkedOwner string
	err = tx.QueryRowContext(ctx, `SELECT id,user_id FROM `+authRelation(service.persistence.tables.Providers)+` WHERE provider=? AND subject=? FOR UPDATE`, name, []byte(profile.Subject)).Scan(&id, &linkedOwner)
	if errors.Is(err, sql.ErrNoRows) {
		return ProviderSummary{}, ErrProviderLinked
	}
	if err != nil {
		return ProviderSummary{}, err
	}
	if linkedOwner != owner {
		return ProviderSummary{}, &ProviderLinkedError{Provider: name, ProviderUserID: profile.Subject, UserID: linkedOwner}
	}
	if err := service.refreshProvider(ctx, tx, id, profile); err != nil {
		return ProviderSummary{}, err
	}
	return ProviderSummary{ID: id, Provider: name, Label: optionalText(profile.Label), Email: optionalText(profile.Email), AvatarURL: optionalText(profile.AvatarURL)}, nil
}

// refreshProvider saves the latest verified provider profile for the locked link.
func (service *Service) refreshProvider(ctx context.Context, tx *sql.Tx, id string, profile verifiedProviderProfile) error {
	_, err := tx.ExecContext(ctx, `UPDATE `+authRelation(service.persistence.tables.Providers)+`
		SET email=?,email_verified_at=?,name=?,label=?,avatar_url=?,profile_json=? WHERE id=?`,
		optionalText(profile.Email), verifiedTime(profile.EmailVerifiedAt), optionalText(profile.Name),
		optionalText(profile.Label), optionalText(profile.AvatarURL), profile.metadata, id)
	return err
}

// optionalText projects absent provider metadata as JSON and SQL null.
func optionalText(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}
