package inapp

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/db3ai/framework-go/db"
)

// PendingAcceptance separates a saved batch from permission to notify before the outer commit.
type PendingAcceptance struct {
	receipts []Acceptance
	notify   sync.Once
}

// dispatch holds validated retry identity and content before the database is opened.
type dispatch struct {
	recipients   []string
	options      SendOptions
	content      []byte
	presentation string
}

// Send commits an entire recipient batch before returning receipts or notifying listeners.
func (service *Service) Send(ctx context.Context, input []string, message Message, options SendOptions) ([]Acceptance, error) {
	dispatch, err := prepareDispatch(input, message, options)
	if err != nil {
		return nil, err
	}
	if len(dispatch.recipients) == 0 {
		return []Acceptance{}, nil
	}
	// Keep recipient eligibility, retry identity and every new row in one transaction.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	pending, err := service.accept(ctx, tx, dispatch)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return service.PublishCommitted(ctx, pending), nil
}

// SendInTransaction accepts into a caller's current transaction. Call PublishCommitted only after it commits.
// A failed batch rolls back to an owned savepoint so other caller writes can still commit.
func (service *Service) SendInTransaction(ctx context.Context, tx *sql.Tx, input []string, message Message, options SendOptions) (*PendingAcceptance, error) {
	if tx == nil {
		return nil, errors.New("inbox acceptance requires an active transaction")
	}
	dispatch, err := prepareDispatch(input, message, options)
	if err != nil {
		return nil, err
	}
	if len(dispatch.recipients) == 0 {
		return &PendingAcceptance{receipts: []Acceptance{}}, nil
	}
	id, err := db.NewID()
	if err != nil {
		return nil, err
	}
	savepoint := "db3_inapp_" + id
	// A conflicting later recipient must not leave an earlier accepted row in the caller's transaction.
	if _, err := tx.ExecContext(ctx, "SAVEPOINT "+savepoint); err != nil {
		return nil, err
	}
	pending, err := service.accept(ctx, tx, dispatch)
	if err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if _, rollbackErr := tx.ExecContext(cleanup, "ROLLBACK TO SAVEPOINT "+savepoint); rollbackErr != nil {
			return nil, errors.Join(err, rollbackErr)
		}
		_, releaseErr := tx.ExecContext(cleanup, "RELEASE SAVEPOINT "+savepoint)
		return nil, errors.Join(err, releaseErr)
	}
	if _, err := tx.ExecContext(ctx, "RELEASE SAVEPOINT "+savepoint); err != nil {
		return nil, err
	}
	return pending, nil
}

// PublishCommitted returns the acceptance and invalidates each newly changed recipient once.
func (service *Service) PublishCommitted(ctx context.Context, pending *PendingAcceptance) []Acceptance {
	pending.notify.Do(func() {
		for _, recipient := range pending.receipts {
			if recipient.Status == "created" {
				service.changed(ctx, recipient.UserID)
			}
		}
	})
	return slices.Clone(pending.receipts)
}

// prepareDispatch validates the batch and serializes its normalized content for hashing and storage.
func prepareDispatch(input []string, message Message, options SendOptions) (dispatch, error) {
	ordered, err := recipients(input)
	if err != nil || !validSend(options) {
		return dispatch{}, ErrInvalid
	}
	message, err = normalizeMessage(message)
	if err != nil {
		return dispatch{}, err
	}
	content, err := json.Marshal(message)
	if err != nil {
		return dispatch{}, ErrInvalid
	}
	return dispatch{ordered, options, content, message.Presentation}, nil
}

// accept locks recipients in stable order before storing items in first-input order.
func (service *Service) accept(ctx context.Context, tx *sql.Tx, dispatch dispatch) (*PendingAcceptance, error) {
	ordered, options := dispatch.recipients, dispatch.options
	canonical := make(map[string]string, len(ordered))
	lockOrder := slices.Clone(ordered)
	slices.SortFunc(lockOrder, func(left, right string) int {
		return strings.Compare(strings.ToLower(left), strings.ToLower(right))
	})
	for _, recipient := range lockOrder {
		id, err := service.options.ResolveRecipient(ctx, tx, recipient)
		if err != nil {
			return nil, err
		}
		if id == "" {
			return nil, ErrForbidden
		}
		if err := service.authorize(ctx, id, options.Scope, "receive"); err != nil {
			return nil, err
		}
		canonical[recipient] = id
	}
	pending := &PendingAcceptance{receipts: make([]Acceptance, 0, len(ordered))}
	seen := make(map[string]bool, len(ordered))
	contentHash := digest(dispatch.content)
	for _, recipient := range ordered {
		id := canonical[recipient]
		if seen[id] {
			continue
		}
		seen[id] = true
		receipt, err := storeItem(ctx, tx, id, options, dispatch.content, contentHash, dispatch.presentation)
		if err != nil {
			return nil, err
		}
		pending.receipts = append(pending.receipts, receipt)
	}
	return pending, nil
}

// storeItem preserves the first accepted item for each retry identity and rejects conflicting content.
func storeItem(ctx context.Context, tx *sql.Tx, recipient string, options SendOptions, content []byte, contentHash, presentation string) (Acceptance, error) {
	var key any
	if options.Key != "" {
		identity, _ := json.Marshal([5]string{recipient, options.Scope.Type, options.Scope.storedID(), options.Type, options.Key})
		key = digest(identity)
		var existingID, existingHash string
		err := tx.QueryRowContext(ctx, "SELECT id,content_hash FROM "+table+" WHERE deduplication_hash=? FOR UPDATE", key).Scan(&existingID, &existingHash)
		if err == nil {
			if existingHash != contentHash {
				return Acceptance{}, ErrConflict
			}
			return Acceptance{UserID: recipient, ID: existingID, Status: "existing"}, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return Acceptance{}, err
		}
	}
	id, err := db.NewID()
	if err != nil {
		return Acceptance{}, err
	}
	var subject any
	if options.Subject != "" {
		subject = options.Subject
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO "+table+` (id,user_id,scope_type,scope_id,type,subject,message,presentation,deduplication_hash,content_hash,created_at)
		VALUES (?,?,?,?,?,?,?,?,?,?, UTC_TIMESTAMP(3))`,
		id, recipient, options.Scope.Type, options.Scope.storedID(), options.Type, subject, content, presentation, key, contentHash)
	if err != nil {
		return Acceptance{}, err
	}
	return Acceptance{UserID: recipient, ID: id, Status: "created"}, nil
}

// digest returns an internal digest of canonical content or retry identity.
func digest(data []byte) string {
	value := sha256.Sum256(data)
	return hex.EncodeToString(value[:])
}
