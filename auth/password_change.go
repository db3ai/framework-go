package auth

import (
	"context"
	"database/sql"
	"errors"

	"github.com/db3ai/framework-go/db"
)

// ChangePasswordProvider verifies the existing password of an authorized account.
// The replacement, recovery-link invalidation and all session revocations commit together.
func (service *Service) ChangePasswordProvider(ctx context.Context, user User, current, next string) (bool, error) {
	return service.changePassword(ctx, user, current, next, "", nil)
}

// ChangePasswordAndCreateToken replaces an authorized account's password and issues a new bearer.
// The host must already have authenticated the current session. All old sessions are retired,
// and the replacement credential and bearer commit in the same transaction.
func (service *Service) ChangePasswordAndCreateToken(ctx context.Context, session AuthenticatedSession, current, next string) (Session, bool, error) {
	if !db.ValidID(session.ID) {
		return Session{}, false, ErrSession
	}
	var issued Session
	changed, err := service.changePassword(ctx, session.User, current, next, session.ID, func(tx *sql.Tx, canonical User) error {
		var err error
		issued, err = service.insertSession(ctx, tx, canonical)
		return err
	})
	if err != nil || !changed {
		return Session{}, changed, err
	}
	return issued, true, nil
}

// changePassword rechecks the verified hash under the account lock and applies any issuance before commit.
func (service *Service) changePassword(ctx context.Context, user User, current, next, sessionID string, issue func(*sql.Tx, User) error) (bool, error) {
	if service.passwordDisabled {
		return false, ErrProviderUnavailable
	}
	if !db.ValidID(user.ID) {
		return false, nil
	}
	previousHash, err := service.readPasswordHash(ctx, service.pool, user.ID, false)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if previousHash == "" {
		return false, nil
	}
	verified, err := service.VerifyPassword(ctx, current, previousHash)
	if err != nil || !verified {
		return false, err
	}
	password := db.NewPasswordField(service.passwords, previousHash)
	if err := password.Set(next); err != nil {
		return false, err
	}
	defer password.Discard()
	newHash, err := password.Prepare(ctx)
	if err != nil {
		return false, err
	}
	// Another request may replace the verified hash while we prepare the next one.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	canonical, currentHash, err := service.readPasswordAccount(ctx, tx, "id=?", user.ID, true)
	if errors.Is(err, sql.ErrNoRows) || err == nil && currentHash != previousHash {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if sessionID != "" {
		var active string
		err := tx.QueryRowContext(ctx, "SELECT session_id FROM "+authRelation(service.persistence.tables.Sessions)+" WHERE user_id=? AND session_id=? AND "+
			activeSession+" FOR UPDATE", canonical.ID, sessionID).Scan(&active)
		if errors.Is(err, sql.ErrNoRows) {
			return false, ErrSession
		}
		if err != nil {
			return false, err
		}
	}
	if err := service.replacePassword(ctx, tx, canonical, newHash); err != nil {
		return false, err
	}
	if issue != nil {
		if err := issue(tx, canonical); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	service.forgetRequestBearers(ctx)
	return true, nil
}
