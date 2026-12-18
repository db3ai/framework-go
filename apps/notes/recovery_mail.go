package notes

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/mail"
	"github.com/db3ai/framework-go/security"
)

// recoveryMail supplies the configured provider, explicit sender and app key for one transport.
type recoveryMail struct {
	provider string
	sender   *mail.Service
	from     string
	cipher   *security.Encryption
	resetURL string
}

// preparedRecovery holds an immutable provider message and the proof required to verify retries.
type preparedRecovery struct {
	UserID  string
	Token   string
	Message mail.Message
}

// WithRecoveryMail enables the Notes API on a local host with an explicit mail transport and persistent app key.
func (app *HTTP) WithRecoveryMail(provider string, sender *mail.Service, from string, cipher *security.Encryption) (*HTTP, error) {
	origin, err := url.Parse(app.origin)
	if err != nil || sender == nil || cipher == nil || from == "" || (provider != "resend" && provider != "mailgun") {
		return nil, errors.New("the Notes recovery mail transport requires a provider, sender and APP_KEY")
	}
	switch origin.Hostname() {
	case "127.0.0.1", "::1", "localhost":
	default:
		return nil, errors.New("the Notes recovery demo requires a local development host")
	}
	resetURL, err := app.links.To("/auth/recovery.html#reset")
	if err != nil {
		return nil, err
	}
	return app.withRecovery(recoveryDelivery{mail: &recoveryMail{
		provider: provider, sender: sender, from: from, cipher: cipher,
		resetURL: resetURL,
	}})
}

// deliverRecoveryMail submits a durable prepared message and drops its sealed contents on acceptance.
func (app *HTTP) deliverRecoveryMail(ctx context.Context, input recoveryJobPayload) error {
	if _, err := app.pool.ExecContext(ctx, `DELETE FROM notes_recovery_deliveries
		WHERE deadline_at<=UTC_TIMESTAMP(3) ORDER BY deadline_at LIMIT 64`); err != nil {
		return err
	}
	user, found, err := app.users.FindByEmail(ctx, input.Email)
	if err != nil {
		return err
	}
	envelope, err := app.prepareRecoveryMail(ctx, input, user, found)
	if err != nil || envelope == nil {
		return err
	}
	if envelope.UserID == user.ID {
		usable, err := app.users.IsPasswordResetTokenUsable(ctx, user, envelope.Token)
		if err != nil {
			return err
		}
		if usable {
			if _, err := app.recovery.mail.sender.Send(ctx, envelope.Message); err != nil {
				return err
			}
		}
	}
	_, err = app.pool.ExecContext(ctx, "UPDATE notes_recovery_deliveries SET sealed=NULL,settled=1 WHERE id=?", input.Receipt)
	return err
}

// prepareRecoveryMail locks the admission and commits exactly one proof and sealed provider request.
func (app *HTTP) prepareRecoveryMail(ctx context.Context, input recoveryJobPayload, user auth.User, found bool) (*preparedRecovery, error) {
	// A failed seal must leave no proof and competing worker attempts must reuse the same proof.
	tx, err := app.pool.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var sealed sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT sealed FROM notes_recovery_deliveries
		WHERE id=? AND settled=0 AND deadline_at>UTC_TIMESTAMP(3) FOR UPDATE`, input.Receipt).Scan(&sealed)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !found || user.Email != input.Email {
		_, err := tx.ExecContext(ctx, "UPDATE notes_recovery_deliveries SET sealed=NULL,settled=1 WHERE id=?", input.Receipt)
		if err != nil {
			return nil, err
		}
		return nil, tx.Commit()
	}
	binding := []byte("notes.recovery-mail/" + input.Provider + "/" + input.Receipt)
	cipher := app.recovery.mail.cipher
	var envelope preparedRecovery
	if sealed.Valid {
		if err := cipher.DecryptJSON(sealed.String, binding, &envelope); err != nil {
			return nil, err
		}
		return &envelope, tx.Commit()
	}
	proof, err := app.users.CreatePasswordResetTokenInTransaction(ctx, tx, user)
	if errors.Is(err, auth.ErrPasswordReset) {
		_, err := tx.ExecContext(ctx, "UPDATE notes_recovery_deliveries SET settled=1 WHERE id=?", input.Receipt)
		if err != nil {
			return nil, err
		}
		return nil, tx.Commit()
	}
	if err != nil {
		return nil, err
	}
	envelope = preparedRecovery{
		UserID: proof.User.ID, Token: proof.Token,
		Message: mail.Message{
			From: app.recovery.mail.from, To: []string{proof.User.Email}, Subject: "Notes password recovery",
			Text:           fmt.Sprintf("Open %s and enter this one-time Notes password reset code:\n%s\n", app.recovery.mail.resetURL, proof.Token),
			IdempotencyKey: "notes/recovery/" + input.Receipt,
		},
	}
	encoded, err := cipher.EncryptJSON(envelope, binding)
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE notes_recovery_deliveries SET sealed=? WHERE id=?", encoded, input.Receipt); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &envelope, nil
}
