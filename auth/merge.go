package auth

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"errors"
	"time"
)

// ErrInvalidMerge requires two different, persisted accounts.
var ErrInvalidMerge = errors.New("merging needs two different saved accounts")

// MergeSessions binds an account merge to two independently authenticated sessions.
type MergeSessions struct {
	// SourceToken belongs to the account being removed.
	SourceToken string
	// DestinationToken belongs to the account that survives.
	DestinationToken string
	// MaxAge bounds the time since each session was issued.
	MaxAge time.Duration
}

// MergeUsersOptions supplies application data and optional session proof to a merge.
type MergeUsersOptions struct {
	// MoveData transfers application-owned rows using the merge transaction.
	MoveData func(ctx context.Context, tx *sql.Tx, fromID, intoID string) error
	// Sessions revalidates both recent sessions with the account and session rows locked.
	// Trusted callers that established both proofs separately may omit it.
	Sessions *MergeSessions
}

// MergeUsers transfers non-conflicting external providers and application-owned data.
// The destination keeps its identity, password, factors and sessions. The source's
// credentials and recovery proofs are deleted with the account. Callers must prove
// control of both accounts before calling, or supply Sessions to bind the proof.
func (service *Service) MergeUsers(ctx context.Context, fromID string, into User, options MergeUsersOptions) error {
	if fromID == "" || into.ID == "" || fromID == into.ID {
		return ErrInvalidMerge
	}
	if options.Sessions != nil && options.Sessions.MaxAge.Microseconds() <= 0 {
		return ErrSessionStale
	}

	// Serialize competing credential changes and commit the data move, provider transfer
	// and source deletion together so application rows cannot outlive a failed merge.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	first, second := fromID, into.ID
	if first > second {
		first, second = second, first
	}
	for _, id := range []string{first, second} {
		if _, _, err := service.lockProviderAccount(ctx, tx, id); err != nil {
			return err
		}
	}
	if proofs := options.Sessions; proofs != nil {
		if err := service.verifyMergeSession(ctx, tx, proofs.SourceToken, fromID, proofs.MaxAge); err != nil {
			return err
		}
		if err := service.verifyMergeSession(ctx, tx, proofs.DestinationToken, into.ID, proofs.MaxAge); err != nil {
			return err
		}
	}
	if options.MoveData != nil {
		if err := options.MoveData(ctx, tx, fromID, into.ID); err != nil {
			return err
		}
	}

	_, err = tx.ExecContext(ctx, `UPDATE `+authRelation(service.persistence.tables.Providers)+` AS moving
		LEFT JOIN `+authRelation(service.persistence.tables.Providers)+` AS kept ON kept.user_id=? AND kept.provider=moving.provider
		SET moving.user_id=?
		WHERE moving.user_id=? AND moving.provider<>'password' AND kept.id IS NULL`,
		into.ID, into.ID, fromID)
	if err != nil {
		return err
	}
	// Keep each authenticator's original handle when assigning its saved credential to the survivor.
	if _, err := tx.ExecContext(ctx, "UPDATE "+authRelation(service.persistence.tables.Passkeys)+" SET user_id=? WHERE user_id=?", into.ID, fromID); err != nil {
		return err
	}
	// The auth foreign keys cascade to source sessions, factors, reset proofs and remaining providers.
	if _, err := tx.ExecContext(ctx, "DELETE FROM "+service.identityRelation()+" WHERE id=?", fromID); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	service.forgetRequestBearers(ctx)
	return nil
}

// verifyMergeSession locks a live proof owned by the expected account.
func (service *Service) verifyMergeSession(ctx context.Context, tx *sql.Tx, token, userID string, maxAge time.Duration) error {
	if len(token) != base64.RawURLEncoding.EncodedLen(32) {
		return ErrSession
	}
	digest := sha256.Sum256([]byte(token))
	var recent bool
	err := tx.QueryRowContext(ctx, `SELECT COALESCE(issued_at BETWEEN TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(6)) AND UTC_TIMESTAMP(6), FALSE)
		FROM `+authRelation(service.persistence.tables.Sessions)+` WHERE token_digest=? AND user_id=? AND `+activeSession+` FOR UPDATE`,
		-maxAge.Microseconds(), digest[:], userID).Scan(&recent)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrSession
	}
	if err == nil && !recent {
		return ErrSessionStale
	}
	return err
}
