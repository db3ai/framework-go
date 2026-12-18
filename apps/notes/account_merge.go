package notes

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"strings"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
)

// errMergeActiveWork allows callers to stop or finish work before retrying.
var errMergeActiveWork = errors.New("Finish or stop the source account’s active work before merging.")

const mergeSignIn = "Sign in to both accounts again before merging."

// mergeAccounts requires the destination cookie, the source bearer and explicit confirmation.
func (app *HTTP) mergeAccounts(w http.ResponseWriter, request *http.Request) {
	var input struct {
		Confirm  bool         `json:"confirm"`
		SourceID optionalText `json:"sourceId"`
	}
	if !decode(w, request, &input) {
		return
	}
	if !input.Confirm || input.SourceID.value != nil && !db.ValidID(*input.SourceID.value) {
		writeError(w, http.StatusBadRequest, "Confirm which account survives.")
		return
	}
	ctx := request.Context()
	cookie, cookieErr := request.Cookie(sessionCookie)
	if cookieErr != nil {
		writeError(w, http.StatusUnauthorized, mergeSignIn)
		return
	}
	sourceToken := ""
	usesCookie := len(request.Header.Values("Authorization")) == 0
	if usesCookie {
		sourceToken = app.stagedMergeSource(request)
	} else if scheme, bearer, ok := strings.Cut(request.Header.Get("Authorization"), " "); ok && strings.EqualFold(scheme, "Bearer") {
		sourceToken = bearer
	}
	if len(sourceToken) != 43 {
		writeError(w, http.StatusUnauthorized, mergeSignIn)
		return
	}
	destination, err := app.users.AuthenticateRecent(ctx, cookie.Value, providerSessionAge)
	if err != nil {
		reportAccountMerge(w, err)
		return
	}
	source, err := app.users.AuthenticateRecent(ctx, sourceToken, providerSessionAge)
	if err != nil {
		reportAccountMerge(w, err)
		return
	}
	if (usesCookie || input.SourceID.value != nil) && (input.SourceID.value == nil || *input.SourceID.value != source.ID) {
		writeError(w, http.StatusConflict, "Verify and confirm the source account again.")
		return
	}
	if source.ID == destination.ID {
		writeError(w, http.StatusBadRequest, "Choose two different accounts.")
		return
	}
	err = app.users.MergeUsers(ctx, source.ID, destination, auth.MergeUsersOptions{
		Sessions: &auth.MergeSessions{SourceToken: sourceToken, DestinationToken: cookie.Value, MaxAge: providerSessionAge},
		MoveData: moveNotesData,
	})
	if err != nil {
		reportAccountMerge(w, err)
		return
	}
	_ = app.counts.Forget(noteCountKey(source.ID))
	_ = app.counts.Forget(noteCountKey(destination.ID))
	if usesCookie {
		app.setMergeCookie(w, "", -1)
	}
	reply(w, http.StatusOK, map[string]bool{"ok": true})
}

// moveNotesData transfers owned rows in the auth transaction without changing resource IDs.
func moveNotesData(ctx context.Context, tx *sql.Tx, from, into string) error {
	var busy string
	err := tx.QueryRowContext(ctx, `SELECT c.id FROM db3_go_ai_conversations c
		WHERE c.user_id=? AND (c.active_request IS NOT NULL OR EXISTS (
			SELECT 1 FROM db3_go_ai_requests r WHERE r.conversation_id=c.id AND r.status IN ('queued','running')
		)) LIMIT 1 FOR UPDATE`, from).Scan(&busy)
	if err == nil {
		return errMergeActiveWork
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	// Notes own files by note ID. A transferred note keeps the same file and library.
	if _, err := tx.ExecContext(ctx, "UPDATE db3_go_notes SET owner_id=? WHERE owner_id=?", into, from); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE notes_workspaces SET owner=? WHERE owner=?", into, from); err != nil {
		return err
	}
	for _, table := range []string{"db3_go_ai_conversations", "db3_go_in_app_messages"} {
		if _, err := tx.ExecContext(ctx, "UPDATE "+table+" SET user_id=? WHERE user_id=?", into, from); err != nil {
			return err
		}
	}
	if err := mergeStudioGrant(ctx, tx, from, into); err != nil {
		return err
	}
	return moveNotificationData(ctx, tx, from, into)
}

// moveNotificationData transfers delivery history even if the host has since disabled mail.
func moveNotificationData(ctx context.Context, tx *sql.Tx, from, into string) error {
	var installed bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.TABLES
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='db3_go_notifications')`).Scan(&installed)
	if err != nil || !installed {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE db3_go_notifications SET user_id=? WHERE user_id=?", into, from); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_notification_preferences AS moving
		LEFT JOIN db3_go_notification_preferences AS kept ON kept.user_id=? SET moving.user_id=?
		WHERE moving.user_id=? AND kept.user_id IS NULL`, into, into, from); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "DELETE FROM db3_go_notification_preferences WHERE user_id=?", from)
	return err
}

// reportAccountMerge maps public refusals without exposing provider or database details.
func reportAccountMerge(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, auth.ErrSession), errors.Is(err, auth.ErrSessionStale):
		writeError(w, http.StatusUnauthorized, mergeSignIn)
	case errors.Is(err, errMergeActiveWork):
		writeError(w, http.StatusConflict, errMergeActiveWork.Error())
	default:
		report(w, err)
	}
}
