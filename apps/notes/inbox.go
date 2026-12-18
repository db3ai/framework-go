package notes

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strconv"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/inapp"
	"github.com/db3ai/framework-go/websocket"
)

// authorizeInbox uses current note ownership for app-scoped recipients and readers.
func (app *HTTP) authorizeInbox(ctx context.Context, userID string, scope inapp.Scope, _ string) (bool, error) {
	if scope.Type == "account" {
		return true, nil
	}
	if scope.Type != "note" || !db.ValidID(scope.ID) {
		return false, nil
	}
	_, err := app.notes.Find(ctx, userID, scope.ID)
	if IsMissing(err) {
		return false, nil
	}
	return err == nil, err
}

// inboxChanged sends a private refresh hint after the inbox service has committed the mutation.
func (app *HTTP) inboxChanged(ctx context.Context, userID string) error {
	_, err := app.sockets.PublishMembers(ctx, "inbox:"+userID, map[string]string{"type": "inbox.changed"})
	return err
}

// openInboxSocket assigns the group from authenticated identity instead of accepting one from a browser.
func openInboxSocket(ctx context.Context, socket websocket.Socket) error {
	if _, err := socket.Join("inbox:" + socket.Access.UserID); err != nil {
		return err
	}
	socket.Send(ctx, map[string]string{"type": "inbox.changed"})
	return nil
}

// readInbox returns the private scoped page and its independent unread count.
func (app *HTTP) readInbox(w http.ResponseWriter, request *http.Request, user auth.User) {
	scope, page, err := readInboxQuery(request, "before", "limit", "view")
	if err != nil {
		inboxError(w, err)
		return
	}
	query := inapp.InboxQuery{Scope: scope, Before: page.Get("before"), View: page.Get("view")}
	if page.Has("limit") {
		query.Limit, err = strconv.Atoi(page.Get("limit"))
		if err != nil || query.Limit == 0 {
			inboxError(w, inapp.ErrInvalid)
			return
		}
	}
	if page.Has("before") && query.Before == "" || page.Has("view") && query.View == "" {
		inboxError(w, inapp.ErrInvalid)
		return
	}
	result, err := app.inbox.Inbox(request.Context(), user.ID, query)
	if err != nil {
		inboxError(w, err)
		return
	}
	reply(w, http.StatusOK, result)
}

// sendInboxDemo emits only a fixed notice to the authenticated recipient, with retry identity for a note.
func (app *HTTP) sendInboxDemo(w http.ResponseWriter, request *http.Request, user auth.User) {
	var input struct {
		Presentation string  `json:"presentation"`
		NoteID       *string `json:"noteId"`
	}
	if !decode(w, request, &input) {
		return
	}
	switch input.Presentation {
	case "inbox", "toast", "banner":
	default:
		inboxError(w, inapp.ErrInvalid)
		return
	}
	if request.URL.RawQuery != "" {
		inboxError(w, inapp.ErrInvalid)
		return
	}
	message := inapp.Message{
		Title: "Your report is ready", Body: "Your demo report has finished. This message is saved in your inbox.",
		Severity: "success", Presentation: input.Presentation, Action: &inapp.Action{Label: "View notebook", Href: "/#notebook"},
	}
	options := inapp.SendOptions{Scope: inapp.Account(), Type: "demo.report-ready"}
	if input.NoteID != nil {
		if !db.ValidID(*input.NoteID) {
			inboxError(w, inapp.ErrInvalid)
			return
		}
		options = inapp.SendOptions{
			Scope: inapp.Scope{Type: "note", ID: *input.NoteID}, Type: "notes.review",
			Key: *input.NoteID + ":" + input.Presentation, Subject: "note:" + *input.NoteID,
		}
		message.Title = "Review your note"
		message.Body = "Open the notebook to review your saved note."
		message.Context = map[string]string{"app": "notes"}
	}
	receipts, err := app.inbox.Send(request.Context(), []string{user.ID}, message, options)
	if err != nil {
		inboxError(w, err)
		return
	}
	status := http.StatusCreated
	if receipts[0].Status == "existing" {
		status = http.StatusOK
	}
	reply(w, status, receipts[0])
}

// markInboxRead marks one subject or the active scoped inbox read for its current owner.
func (app *HTTP) markInboxRead(w http.ResponseWriter, request *http.Request, user auth.User) {
	var input struct {
		Subject *string `json:"subject"`
	}
	if !decode(w, request, &input) {
		return
	}
	scope, _, err := readInboxQuery(request)
	if err != nil {
		inboxError(w, err)
		return
	}
	var count int64
	if input.Subject == nil {
		count, err = app.inbox.ReadAll(request.Context(), user.ID, scope)
	} else {
		count, err = app.inbox.ReadSubject(request.Context(), user.ID, scope, *input.Subject)
	}
	if err != nil {
		inboxError(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]int64{"read": count})
}

// updateInbox applies one recipient-owned transition with a current scope check.
func (app *HTTP) updateInbox(w http.ResponseWriter, request *http.Request, user auth.User) {
	var input struct {
		Transition string `json:"transition"`
	}
	if !decode(w, request, &input) {
		return
	}
	scope, _, err := readInboxQuery(request)
	if err == nil {
		err = app.inbox.Update(request.Context(), user.ID, request.PathValue("item"), input.Transition, scope)
	}
	if err != nil {
		inboxError(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]bool{"ok": true})
}

// readInboxQuery validates the resource selector and the route's allowed query parameters.
func readInboxQuery(request *http.Request, fields ...string) (inapp.Scope, url.Values, error) {
	query, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		return inapp.Scope{}, nil, inapp.ErrInvalid
	}
	for key, values := range query {
		if len(values) != 1 || key != "noteId" && !slices.Contains(fields, key) {
			return inapp.Scope{}, nil, inapp.ErrInvalid
		}
	}
	if query.Has("noteId") {
		id := query.Get("noteId")
		if !db.ValidID(id) {
			return inapp.Scope{}, nil, inapp.ErrInvalid
		}
		return inapp.Scope{Type: "note", ID: id}, query, nil
	}
	return inapp.Account(), query, nil
}

// inboxError keeps missing and foreign items indistinguishable at the HTTP boundary.
func inboxError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, inapp.ErrInvalid):
		status = http.StatusBadRequest
	case errors.Is(err, inapp.ErrUnauthenticated):
		status = http.StatusUnauthorized
	case errors.Is(err, inapp.ErrForbidden):
		status = http.StatusForbidden
	case errors.Is(err, inapp.ErrNotFound):
		status = http.StatusNotFound
	case errors.Is(err, inapp.ErrConflict):
		status = http.StatusConflict
	default:
		writeError(w, status, "The inbox is unavailable.")
		return
	}
	writeError(w, status, err.Error())
}
