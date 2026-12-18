package notes

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
)

const recoveryQueue = "notes-recovery"
const recoveryJob = "notes.recovery-delivery"
const recoveryJobVersion = 1

type recoveryDelivery struct {
	queue  *queue.Queue
	outbox string
	wake   chan struct{}
	mail   *recoveryMail
}

type recoveryRequest struct {
	Email string `json:"email"`
}

type recoveryJobPayload struct {
	Email    string `json:"email"`
	Receipt  string `json:"receipt,omitempty"`
	Provider string `json:"provider,omitempty"`
}

type recoveryMessage struct {
	To        string `json:"to"`
	Token     string `json:"token"`
	ExpiresAt int64  `json:"expiresAt"`
}

// WithRecoveryOutbox enables the opt-in local transport on a separate HTTP composition.
func (app *HTTP) WithRecoveryOutbox(directory string) (*HTTP, error) {
	origin, err := url.Parse(app.origin)
	if err != nil || directory == "" {
		return nil, errors.New("the Notes recovery outbox requires a local development host")
	}
	switch origin.Hostname() {
	case "127.0.0.1", "::1", "localhost":
	default:
		return nil, errors.New("the Notes recovery outbox requires a local development host")
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return nil, err
	}
	metadata, err := os.Lstat(directory)
	if err != nil || !metadata.IsDir() || metadata.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("the Notes recovery outbox must be a private directory")
	}
	return app.withRecovery(recoveryDelivery{outbox: directory})
}

// withRecovery attaches a configured transport to the same durable admission path.
func (app *HTTP) withRecovery(delivery recoveryDelivery) (*HTTP, error) {
	jobs, err := queue.New(app.pool)
	if err != nil {
		return nil, err
	}
	configured := *app
	delivery.queue = jobs
	delivery.wake = make(chan struct{}, 1)
	configured.recovery = &delivery
	return &configured, nil
}

// requestPasswordReset accepts an address without resolving whether it identifies an account.
func (app *HTTP) requestPasswordReset(w http.ResponseWriter, request *http.Request) {
	var input recoveryRequest
	if !decode(w, request, &input) {
		return
	}
	var field db.EmailField
	if field.Set(input.Email) != nil || len(field.Value()) > 255 {
		writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
		return
	}
	if err := app.recovery.accept(request.Context(), field.Value()); err != nil {
		report(w, err)
		return
	}
	app.notifySQLWork(request.Context())
	reply(w, http.StatusAccepted, map[string]bool{"ok": true})
}

// accept persists the cooldown and its delivery together before waking the worker.
func (delivery *recoveryDelivery) accept(ctx context.Context, email string) error {
	digest := sha256.Sum256([]byte(email))
	key := hex.EncodeToString(digest[:])
	// Failed dispatch must leave the address eligible and racing requests must honor the committed cooldown.
	transaction, err := delivery.queue.Begin(ctx, nil)
	if err != nil {
		return err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO notes_recovery_admissions (id) VALUES (?) ON DUPLICATE KEY UPDATE id=id`, key); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE notes_recovery_admissions SET next_at=CURRENT_TIMESTAMP(3)+INTERVAL 5 MINUTE
		WHERE id=? AND (next_at IS NULL OR next_at<=CURRENT_TIMESTAMP(3))`, key)
	if err != nil {
		return err
	}
	accepted, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if accepted != 0 {
		input := recoveryJobPayload{Email: email}
		if delivery.mail != nil {
			input.Receipt, err = db.NewID()
			if err != nil {
				return err
			}
			input.Provider = delivery.mail.provider
			if _, err := tx.ExecContext(ctx, `INSERT INTO notes_recovery_deliveries (id,deadline_at,settled)
				VALUES (?,UTC_TIMESTAMP(3)+INTERVAL 1 HOUR,0)`, input.Receipt); err != nil {
				return err
			}
		}
		payload, err := json.Marshal(input)
		if err != nil {
			return err
		}
		if _, err := transaction.Dispatch(ctx, recoveryQueue, recoveryJob, recoveryJobVersion, payload, queue.Options{}); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if accepted != 0 {
		select {
		case delivery.wake <- struct{}{}:
		default:
		}
	}
	return nil
}

// RunRecoveryWorker joins the local queue's committed wakeups and durable retry deadlines.
func (app *HTTP) RunRecoveryWorker(ctx context.Context) error {
	if app.recovery == nil {
		return errors.New("the Notes recovery outbox is unavailable")
	}
	return app.recovery.queue.WorkLocal(ctx, recoveryQueue, app.recovery.wake, func(ctx context.Context) (bool, error) {
		processed, err := app.WorkRecoveryJob(ctx)
		if processed {
			return true, nil // A handler failure has already been persisted for retry.
		}
		return false, err
	})
}

// WorkRecoveryJob claims and processes one recovery delivery with the normal worker.
func (app *HTTP) WorkRecoveryJob(ctx context.Context) (bool, error) {
	if app.recovery == nil {
		return false, errors.New("the Notes recovery outbox is unavailable")
	}
	return app.recoveryWorker().ProcessOne(ctx, recoveryQueue)
}

// recoveryWorker binds the configured password recovery transport to its versioned delivery.
func (app *HTTP) recoveryWorker() queue.Worker {
	return queue.Worker{
		Queue: app.recovery.queue, LeaseFor: 30 * time.Second, RetryAfter: time.Second,
		Handlers: map[queue.JobType]queue.Handler{{Name: recoveryJob, Version: recoveryJobVersion}: app.deliverRecovery},
	}
}

// deliverRecovery uses the private transport selected when the job was admitted.
func (app *HTTP) deliverRecovery(ctx context.Context, job queue.Job) error {
	var input recoveryJobPayload
	if !db.ValidID(job.ID) || json.Unmarshal(job.Payload, &input) != nil || input.Email == "" {
		return errors.New("invalid Notes recovery job")
	}
	if _, err := app.pool.ExecContext(ctx, `DELETE FROM notes_recovery_admissions
		WHERE next_at<=CURRENT_TIMESTAMP(3) ORDER BY next_at LIMIT 64`); err != nil {
		return err
	}
	if input.Provider != "" {
		if app.recovery.mail == nil || app.recovery.mail.provider != input.Provider || !db.ValidID(input.Receipt) {
			return errors.New("the Notes recovery mail transport for this job is unavailable")
		}
		if err := app.deliverRecoveryMail(ctx, input); err != nil {
			return errors.New("the private Notes recovery delivery failed")
		}
		return nil
	}
	if input.Receipt != "" || app.recovery.outbox == "" {
		return errors.New("the Notes recovery outbox for this job is unavailable")
	}
	file := filepath.Join(app.recovery.outbox, job.ID+".json")
	if _, err := os.Lstat(file); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	user, exists, err := app.users.FindByEmail(ctx, input.Email)
	if err != nil || !exists || user.Email != input.Email {
		return err
	}
	proof, err := app.users.CreatePasswordResetToken(ctx, user)
	if errors.Is(err, auth.ErrPasswordReset) {
		return nil // The account changed after lookup.
	}
	if err != nil {
		return err
	}
	return writeRecoveryMessage(file, recoveryMessage{To: user.Email, Token: proof.Token, ExpiresAt: proof.ExpiresAt.UnixMilli()})
}

// writeRecoveryMessage publishes only complete files and keeps an already delivered receipt on retries.
func writeRecoveryMessage(destination string, message recoveryMessage) error {
	file, err := os.CreateTemp(filepath.Dir(destination), ".recovery-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	writeErr := json.NewEncoder(file).Encode(message)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	err = os.Link(file.Name(), destination)
	if errors.Is(err, os.ErrExist) {
		return nil
	}
	return err
}
