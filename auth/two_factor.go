package auth

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/db3ai/framework-go/security"
)

const factorSchema = `CREATE TABLE IF NOT EXISTS db3_go_two_factor (
	user_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
	secret LONGTEXT NOT NULL,
	recovery_codes JSON NOT NULL,
	last_step BIGINT NULL,
	confirmed BOOLEAN NOT NULL,
	FOREIGN KEY (user_id) REFERENCES db3_go_users(id) ON DELETE CASCADE
) ENGINE=InnoDB`

const challengeContext = "auth:two-factor-challenge"
const challengeLifetime = 5 * time.Minute
const factorWindow = 5 * time.Minute
const factorAttempts = 10
const pendingLimit = 32

// ErrTwoFactorCode is returned for an invalid authenticator or recovery code.
var ErrTwoFactorCode = errors.New("That code is not right. Try the newest code from your authenticator app.")

// ErrTwoFactorExpired requires the caller to prove the first factor again.
var ErrTwoFactorExpired = errors.New("This sign-in has expired. Sign in again.")

// ErrTwoFactorLimited is returned when the account has used its second-factor attempt budget.
var ErrTwoFactorLimited = errors.New("Too many two-factor attempts. Try again later.")

// ErrTwoFactorUnavailable reports that the persistent application key cannot protect this operation.
var ErrTwoFactorUnavailable = errors.New("Two-factor sign-in is unavailable.")

// ErrTwoFactorEnabled identifies an attempt to replace an active authenticator without disabling it.
var ErrTwoFactorEnabled = errors.New("Two-factor sign-in is already on.")

// TwoFactorRequired instructs the caller to complete a pending sign-in before receiving a session.
type TwoFactorRequired struct{ Challenge string }

// Error describes the next authentication step without logging the challenge.
func (*TwoFactorRequired) Error() string { return "Enter the code from your authenticator app." }

// TwoFactorStatus exposes the enrollment and count of unused recovery codes.
type TwoFactorStatus struct {
	Enabled           bool `json:"enabled"`
	RecoveryCodesLeft int  `json:"recoveryCodesLeft"`
}

// TwoFactorSetup contains the onboarding secret and authenticator address.
type TwoFactorSetup struct {
	Secret string `json:"secret"`
	URI    string `json:"uri"`
}

type sealedFactorChallenge struct {
	UserID    string `json:"userId"`
	Nonce     string `json:"nonce"`
	ExpiresAt int64  `json:"expiresAt"`
}

type pendingFactor struct {
	Hash      string `json:"hash"`
	ExpiresAt int64  `json:"expiresAt"`
}

type factorSecret struct {
	Key          string          `json:"key"`
	Pending      []pendingFactor `json:"pending,omitempty"`
	Failures     int             `json:"failures,omitempty"`
	FailureUntil int64           `json:"failureUntil,omitempty"`
}

type factorRecord struct {
	secret    factorSecret
	recovery  []string
	last      sql.NullInt64
	confirmed bool
}

type factorChange uint8

const (
	confirmFactor factorChange = iota
	replaceRecoveryCodes
	disableFactor
)

// WithTwoFactor supplies the persistent application cipher for authenticator secrets and challenges.
func (service *Service) WithTwoFactor(cipher *security.Encryption) *Service {
	configured := *service
	configured.factorCipher = cipher
	return &configured
}

// TwoFactorStatus reads the safe enrollment summary without decrypting the authenticator seed.
func (service *Service) TwoFactorStatus(ctx context.Context, user User) (TwoFactorStatus, error) {
	var count int
	err := service.pool.QueryRowContext(ctx, `SELECT JSON_LENGTH(recovery_codes) FROM `+authRelation(service.persistence.tables.SecondFactors)+` WHERE user_id=? AND confirmed=TRUE`, user.ID).Scan(&count)
	if errors.Is(err, sql.ErrNoRows) {
		return TwoFactorStatus{}, nil
	}
	return TwoFactorStatus{Enabled: err == nil, RecoveryCodesLeft: count}, err
}

// StartTwoFactor replaces only unfinished enrollment and returns its one-time setup secret.
func (service *Service) StartTwoFactor(ctx context.Context, user User, issuer string) (TwoFactorSetup, error) {
	if service.factorCipher == nil {
		return TwoFactorSetup{}, ErrTwoFactorUnavailable
	}
	if strings.TrimSpace(issuer) == "" || len(issuer) > 255 {
		return TwoFactorSetup{}, ErrTwoFactorCode
	}
	seed, err := newTOTPSecret()
	if err != nil {
		return TwoFactorSetup{}, err
	}
	// Enrollment and sign-in share the account lock so an accepted code cannot confirm an overwritten seed.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return TwoFactorSetup{}, err
	}
	defer tx.Rollback()
	account, _, err := service.lockProviderAccount(ctx, tx, user.ID)
	if err != nil {
		return TwoFactorSetup{}, err
	}
	previous, err := service.readFactor(ctx, tx, user.ID)
	if err != nil {
		return TwoFactorSetup{}, err
	}
	if previous != nil && previous.confirmed {
		return TwoFactorSetup{}, ErrTwoFactorEnabled
	}
	if previous != nil && service.factorRecords != nil {
		// A fresh setup gets its own app fields. The old setup remains usable if creation fails.
		if err := service.deleteFactorRow(ctx, tx, user.ID); err != nil {
			return TwoFactorSetup{}, err
		}
	}
	if err := service.saveFactor(ctx, tx, user.ID, &factorRecord{secret: factorSecret{Key: seed}}); err != nil {
		return TwoFactorSetup{}, err
	}
	if err := tx.Commit(); err != nil {
		return TwoFactorSetup{}, err
	}
	return TwoFactorSetup{Secret: seed, URI: totpURI(seed, issuer, account.Email)}, nil
}

// ConfirmTwoFactor proves possession of the setup secret before enabling sign-in protection.
func (service *Service) ConfirmTwoFactor(ctx context.Context, user User, code string) ([]string, error) {
	return service.mutateFactor(ctx, user, code, confirmFactor)
}

// RegenerateRecoveryCodes replaces unused recovery codes after checking a current factor.
func (service *Service) RegenerateRecoveryCodes(ctx context.Context, user User, code string) ([]string, error) {
	return service.mutateFactor(ctx, user, code, replaceRecoveryCodes)
}

// DisableTwoFactor checks the active factor and removes its challenge and recovery state.
func (service *Service) DisableTwoFactor(ctx context.Context, user User, code string) error {
	_, err := service.mutateFactor(ctx, user, code, disableFactor)
	return err
}

// mutateFactor keeps code consumption and the requested enrollment change atomic.
func (service *Service) mutateFactor(ctx context.Context, user User, code string, change factorChange) ([]string, error) {
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, _, err := service.lockProviderAccount(ctx, tx, user.ID); err != nil {
		return nil, err
	}
	row, err := service.readFactor(ctx, tx, user.ID)
	if err != nil {
		return nil, err
	}
	if row == nil || row.confirmed == (change == confirmFactor) {
		if change == disableFactor {
			return nil, nil
		}
		return nil, ErrTwoFactorCode
	}
	if err := row.useCode(code, time.Now()); err != nil {
		return nil, service.recordFactorFailure(ctx, tx, user.ID, row, err)
	}
	if change == disableFactor {
		if service.factorRecords != nil {
			sealed, hashes, sealErr := service.sealFactor(user.ID, row)
			if sealErr != nil {
				return nil, sealErr
			}
			err = service.factorRecords.remove(ctx, tx, user.ID, sealed, hashes, row)
		} else {
			err = service.deleteFactorRow(ctx, tx, user.ID)
		}
		if err != nil {
			return nil, err
		}
		return nil, tx.Commit()
	}
	codes, hashes, err := recoveryCodes()
	if err != nil {
		return nil, err
	}
	row.recovery, row.confirmed = hashes, true
	if err := service.saveFactor(ctx, tx, user.ID, row); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return codes, nil
}

// deleteFactorRow removes enrollment under the account lock without running application hooks.
func (service *Service) deleteFactorRow(ctx context.Context, tx *sql.Tx, userID string) error {
	_, err := tx.ExecContext(ctx, `DELETE FROM `+authRelation(service.persistence.tables.SecondFactors)+` WHERE user_id=?`, userID)
	return err
}

// CompleteTwoFactor redeems a pending challenge and factor proof before minting a bearer session.
func (service *Service) CompleteTwoFactor(ctx context.Context, sealed, code string) (Session, error) {
	if service.factorCipher == nil {
		return Session{}, ErrTwoFactorUnavailable
	}
	var challenge sealedFactorChallenge
	if len(sealed) > 1000 || service.factorCipher.DecryptJSON(sealed, []byte(challengeContext), &challenge) != nil || challenge.Nonce == "" {
		return Session{}, ErrTwoFactorExpired
	}
	// Both the code and challenge must remain unused if session insertion fails.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return Session{}, err
	}
	defer tx.Rollback()
	account, _, err := service.lockProviderAccount(ctx, tx, challenge.UserID)
	if errors.Is(err, ErrSession) {
		return Session{}, ErrTwoFactorExpired
	}
	if err != nil {
		return Session{}, err
	}
	row, err := service.readFactor(ctx, tx, account.ID)
	if err != nil {
		return Session{}, err
	}
	now := time.Now()
	if row == nil || !row.confirmed || challenge.ExpiresAt <= now.UnixMilli() {
		return Session{}, ErrTwoFactorExpired
	}
	hash := factorDigest(challenge.Nonce)
	index := slices.IndexFunc(row.secret.Pending, func(item pendingFactor) bool {
		return item.ExpiresAt == challenge.ExpiresAt && subtle.ConstantTimeCompare([]byte(hash), []byte(item.Hash)) == 1
	})
	if index < 0 {
		return Session{}, ErrTwoFactorExpired
	}
	if err := row.useCode(code, now); err != nil {
		return Session{}, service.recordFactorFailure(ctx, tx, account.ID, row, err)
	}
	row.secret.Pending = slices.Delete(row.secret.Pending, index, index+1)
	if err := service.saveFactor(ctx, tx, account.ID, row); err != nil {
		return Session{}, err
	}
	return service.commitSession(ctx, tx, account)
}

// finishVerifiedSignIn commits a bounded challenge or session after verified primary proof.
func (service *Service) finishVerifiedSignIn(ctx context.Context, tx *sql.Tx, user User) (Session, error) {
	row, err := service.readFactor(ctx, tx, user.ID)
	if err != nil {
		return Session{}, err
	}
	if row == nil || !row.confirmed {
		return service.commitSession(ctx, tx, user)
	}
	nonce, _, err := newCredential()
	if err != nil {
		return Session{}, err
	}
	now := time.Now()
	challenge := sealedFactorChallenge{UserID: user.ID, Nonce: nonce, ExpiresAt: now.Add(challengeLifetime).UnixMilli()}
	sealed, err := service.factorCipher.EncryptJSON(challenge, []byte(challengeContext))
	if err != nil {
		return Session{}, err
	}
	pending := slices.DeleteFunc(row.secret.Pending, func(item pendingFactor) bool { return item.ExpiresAt <= now.UnixMilli() })
	if len(pending) >= pendingLimit {
		pending = pending[len(pending)-pendingLimit+1:]
	}
	row.secret.Pending = append(pending, pendingFactor{Hash: factorDigest(nonce), ExpiresAt: challenge.ExpiresAt})
	if err := service.saveFactor(ctx, tx, user.ID, row); err != nil {
		return Session{}, err
	}
	if err := tx.Commit(); err != nil {
		return Session{}, err
	}
	return Session{}, &TwoFactorRequired{Challenge: sealed}
}

// commitSession persists the bearer digest in the caller's locked account transaction.
func (service *Service) commitSession(ctx context.Context, tx *sql.Tx, user User) (Session, error) {
	session, err := service.insertSession(ctx, tx, user)
	if err != nil {
		return Session{}, err
	}
	if err := tx.Commit(); err != nil {
		return Session{}, err
	}
	return session, nil
}

// invalidatePendingFactors discards first-factor proofs when the account's password changes.
func (service *Service) invalidatePendingFactors(ctx context.Context, tx *sql.Tx, userID string) error {
	row, err := service.readFactor(ctx, tx, userID)
	if err != nil || row == nil || len(row.secret.Pending) == 0 {
		return err
	}
	row.secret.Pending = nil
	return service.saveFactor(ctx, tx, userID, row)
}

// readFactor loads encrypted factor state under the caller's account lock.
func (service *Service) readFactor(ctx context.Context, tx *sql.Tx, userID string) (*factorRecord, error) {
	row := &factorRecord{}
	var sealed string
	var hashes []byte
	err := tx.QueryRowContext(ctx, `SELECT secret,recovery_codes,last_step,confirmed FROM `+authRelation(service.persistence.tables.SecondFactors)+` WHERE user_id=?`, userID).
		Scan(&sealed, &hashes, &row.last, &row.confirmed)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if service.factorCipher == nil {
		if !row.confirmed {
			return row, nil
		}
		return nil, ErrTwoFactorUnavailable
	}
	if service.factorCipher.DecryptJSON(sealed, service.factorContext(userID), &row.secret) != nil || json.Unmarshal(hashes, &row.recovery) != nil {
		return nil, ErrTwoFactorUnavailable
	}
	return row, nil
}

// saveFactor encrypts private state and persists only hashed recovery codes.
func (service *Service) saveFactor(ctx context.Context, tx *sql.Tx, userID string, row *factorRecord) error {
	sealed, encoded, err := service.sealFactor(userID, row)
	if err != nil {
		return err
	}
	if service.factorRecords != nil {
		return service.factorRecords.save(ctx, tx, userID, sealed, encoded, row)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO `+authRelation(service.persistence.tables.SecondFactors)+` (user_id,secret,recovery_codes,last_step,confirmed) VALUES (?,?,?,?,?)
		ON DUPLICATE KEY UPDATE secret=VALUES(secret),recovery_codes=VALUES(recovery_codes),last_step=VALUES(last_step),confirmed=VALUES(confirmed)`,
		userID, sealed, encoded, row.last, row.confirmed)
	return err
}

// sealFactor prepares the Auth-owned stored representation for a write or removal hook.
func (service *Service) sealFactor(userID string, row *factorRecord) (string, []byte, error) {
	if service.factorCipher == nil {
		return "", nil, ErrTwoFactorUnavailable
	}
	sealed, err := service.factorCipher.EncryptJSON(row.secret, service.factorContext(userID))
	if err != nil {
		return "", nil, err
	}
	hashes := row.recovery
	if hashes == nil {
		hashes = []string{}
	}
	encoded, err := json.Marshal(hashes)
	return sealed, encoded, err
}

// factorContext binds the secret to its relation and account with the established default format.
func (service *Service) factorContext(userID string) []byte {
	table := service.persistence.tables.SecondFactors
	if table == defaultPersistenceTables.SecondFactors {
		return []byte("auth:two-factor-secret:" + userID)
	}
	return []byte("auth:two-factor-secret:" + table + ":" + userID)
}

// useCode advances an authenticator step or removes one recovery digest while counting invalid proof.
func (row *factorRecord) useCode(code string, now time.Time) error {
	nowMS := now.UnixMilli()
	if row.secret.FailureUntil > nowMS && row.secret.Failures >= factorAttempts {
		return ErrTwoFactorLimited
	}
	after := int64(-1)
	if row.last.Valid {
		after = row.last.Int64
	}
	step, authentic := matchTOTP(row.secret.Key, code, after, now)
	hash := recoveryHash(code)
	matched := -1
	for index, saved := range row.recovery {
		if subtle.ConstantTimeCompare([]byte(hash), []byte(saved)) == 1 {
			matched = index
		}
	}
	switch {
	case authentic:
		row.last = sql.NullInt64{Int64: step, Valid: true}
	case row.confirmed && matched >= 0:
		row.recovery = slices.Delete(row.recovery, matched, matched+1)
	default:
		if row.secret.FailureUntil <= nowMS {
			row.secret.FailureUntil = now.Add(factorWindow).UnixMilli()
			row.secret.Failures = 0
		}
		row.secret.Failures++
		return ErrTwoFactorCode
	}
	row.secret.Failures, row.secret.FailureUntil = 0, 0
	return nil
}

// recordFactorFailure commits failed-code accounting without consuming a challenge or issuing a session.
func (service *Service) recordFactorFailure(ctx context.Context, tx *sql.Tx, userID string, row *factorRecord, failure error) error {
	if errors.Is(failure, ErrTwoFactorLimited) {
		return failure
	}
	if err := service.saveFactor(ctx, tx, userID, row); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return failure
}
