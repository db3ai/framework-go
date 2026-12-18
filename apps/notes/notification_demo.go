package notes

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/inapp"
	"github.com/db3ai/framework-go/mail"
	"github.com/db3ai/framework-go/notifications"
	"github.com/db3ai/framework-go/push"
)

const notificationType = "notes.review-follow-up"
const reviewSubject = "Review your note"
const reviewText = "Open Notes to review the saved note."

// ConfigureNotificationOutbox enables the local-only demo before serving requests or running jobs.
func (app *HTTP) ConfigureNotificationOutbox(directory string) (func() error, error) {
	if err := app.checkNotificationHost(); err != nil {
		return nil, err
	}
	transport, err := mail.OpenFileTransport(directory)
	if err != nil {
		return nil, err
	}
	sender, err := mail.New("", transport)
	if err != nil {
		return nil, errors.Join(err, transport.Close())
	}
	if err := app.ConfigureNotifications(sender); err != nil {
		return nil, errors.Join(err, transport.Close())
	}
	return transport.Close, nil
}

// ConfigureNotifications enables the demo with an app-owned mail transport on a loopback host.
func (app *HTTP) ConfigureNotifications(sender *mail.Service) error {
	if sender == nil {
		return errors.New("the Notes notification transport is missing")
	}
	if err := app.checkNotificationHost(); err != nil {
		return err
	}
	return app.configureNotificationDrivers(sender, app.webPush)
}

// configureNotificationDrivers shares each enabled sender with both the web and worker roles.
func (app *HTTP) configureNotificationDrivers(sender *mail.Service, browser *push.Service) error {
	drivers := make(map[string]notifications.Driver)
	if sender != nil {
		drivers["mail"] = notifications.MailDriver(sender)
	}
	if browser != nil {
		drivers["push"] = notifications.PushDriver(browser)
	}
	service, err := notifications.New(app.pool, app.users, app.inbox, notifications.Options{
		WithoutContent: []string{notificationType, ai.AttentionNotificationType},
		Drivers:        drivers,
	})
	if err != nil {
		return err
	}
	app.notifications, app.notificationSender, app.webPush = service, sender, browser
	return nil
}

// checkNotificationHost validates demo configuration before opening the selected transport.
func (app *HTTP) checkNotificationHost() error {
	origin, err := url.Parse(app.origin)
	if err != nil || app.notificationSender != nil {
		return errors.New("the Notes notification transport could not be configured")
	}
	switch origin.Hostname() {
	case "127.0.0.1", "::1", "localhost":
	default:
		return errors.New("the Notes notification demo requires a local development host")
	}
	return nil
}

// WorkNotification processes at most one ready follow-up with the same handler used by the local worker.
func (app *HTTP) WorkNotification(ctx context.Context) (bool, error) {
	if app.notifications == nil {
		return false, errors.New("the Notes notification transport is unavailable")
	}
	return app.notifications.WorkOne(ctx)
}

// RunNotificationWorker consumes committed wakeups and SQL deadlines on the local Notes host.
func (app *HTTP) RunNotificationWorker(ctx context.Context) error {
	if app.notifications == nil {
		return errors.New("the Notes notification transport is unavailable")
	}
	return app.notifications.WorkLocal(ctx)
}

// notificationHistory returns statuses for only the authenticated recipient.
func (app *HTTP) notificationHistory(w http.ResponseWriter, request *http.Request, user auth.User) {
	ctx := request.Context()
	level, err := app.notifications.Level(ctx, user.ID)
	if err != nil {
		report(w, err)
		return
	}
	history, err := app.notifications.History(ctx, user.ID, notificationType, 100)
	if err != nil {
		report(w, err)
		return
	}
	type publicRecord struct {
		ID        string  `json:"id"`
		Channel   string  `json:"channel"`
		Status    string  `json:"status"`
		InAppID   *string `json:"inAppId"`
		Reference *string `json:"reference"`
	}
	records := make([]publicRecord, 0, len(history))
	for _, row := range history {
		record := publicRecord{ID: row.ID, Channel: row.Channel, Status: row.Status}
		if row.InAppID != "" {
			record.InAppID = &row.InAppID
		}
		if row.Reference != "" {
			record.Reference = &row.Reference
		}
		records = append(records, record)
	}
	reply(w, http.StatusOK, map[string]any{"level": level, "records": records})
}

// saveNotificationLevel updates the preference owned by the current account.
func (app *HTTP) saveNotificationLevel(w http.ResponseWriter, request *http.Request, user auth.User) {
	var input struct {
		Level notifications.Level `json:"level"`
	}
	if !decode(w, request, &input) {
		return
	}
	level, err := app.notifications.SetLevel(request.Context(), user.ID, input.Level)
	switch {
	case errors.Is(err, notifications.ErrInvalid):
		writeError(w, http.StatusBadRequest, "Unknown notification level.")
	case err != nil:
		report(w, err)
	default:
		reply(w, http.StatusOK, map[string]notifications.Level{"level": level})
	}
}

// sendNotificationDemo creates a scoped notice and schedules the eligible external channels.
func (app *HTTP) sendNotificationDemo(w http.ResponseWriter, request *http.Request, user auth.User) {
	var input struct {
		NoteID    string `json:"noteId"`
		Important bool   `json:"important"`
	}
	if !decode(w, request, &input) {
		return
	}
	if !db.ValidID(input.NoteID) {
		writeError(w, http.StatusBadRequest, "Invalid note ID.")
		return
	}
	notice := notifications.Notification{Type: notificationType, Select: func(recipient auth.User) notifications.Content {
		var channels []notifications.Channel
		if app.notificationSender != nil {
			channels = append(channels, notifications.Channel{Name: "mail", Render: func(_ notifications.InboxContext) (json.RawMessage, error) {
				return notifications.RenderMail(notificationType, input.NoteID, recipient.ID, reviewMail(recipient.Email))
			}})
		}
		if app.webPush != nil {
			channels = append(channels, notifications.Channel{Name: "push", Render: renderReviewPush})
		}
		return notifications.Content{
			Key: input.NoteID, Subject: "note:" + input.NoteID, Scope: inapp.Scope{Type: "note", ID: input.NoteID}, Important: input.Important,
			InApp:    &inapp.Message{Title: reviewSubject, Body: reviewText, Presentation: "inbox", Context: map[string]string{"app": "notes"}},
			Channels: channels,
		}
	}}
	deliveries, err := app.notifications.Send(request.Context(), []string{user.ID}, notice)
	if err != nil {
		inboxError(w, err)
		return
	}
	app.notifySQLWork(request.Context())
	reply(w, http.StatusAccepted, deliveries[0])
}

// renderReviewPush supplies fixed display copy and uses the inbox subject as the device tag.
func renderReviewPush(item notifications.InboxContext) (json.RawMessage, error) {
	return notifications.RenderPush(notifications.PushMessage{
		Message: push.Message{Title: reviewSubject, Body: reviewText, Href: "/"},
	}, item)
}

// sendNotificationDirect records and sends a fixed transactional notice for an owned note.
func (app *HTTP) sendNotificationDirect(w http.ResponseWriter, request *http.Request, user auth.User) {
	var input struct {
		NoteID string `json:"noteId"`
	}
	if !decode(w, request, &input) {
		return
	}
	if !db.ValidID(input.NoteID) {
		writeError(w, http.StatusBadRequest, "Invalid note ID.")
		return
	}
	ctx := request.Context()
	allowed, err := app.authorizeInbox(ctx, user.ID, inapp.Scope{Type: "note", ID: input.NoteID}, "receive")
	if err != nil {
		report(w, err)
		return
	}
	if !allowed {
		inboxError(w, inapp.ErrForbidden)
		return
	}
	message := reviewMail(user.Email)
	message.IdempotencyKey = "notes/direct/" + input.NoteID
	payload, err := json.Marshal(message)
	if err != nil {
		report(w, err)
		return
	}
	id, outcome, err := app.notifications.SendRecord(ctx, notifications.ComposedNotification{
		UserID: user.ID, Type: notificationType, Channel: "mail", Key: "direct:" + input.NoteID, Message: payload,
	})
	if errors.Is(err, notifications.ErrChannelDelivery) {
		writeError(w, http.StatusBadGateway, "Notification delivery failed.")
		return
	}
	if err != nil {
		report(w, err)
		return
	}
	var reference *string
	if outcome.ID != "" {
		reference = &outcome.ID
	}
	reply(w, http.StatusCreated, map[string]any{"id": id, "reference": reference, "status": "sent"})
}

// reviewMail supplies fixed copy for both notification mail paths.
func reviewMail(recipient string) mail.Message {
	return mail.Message{To: []string{recipient}, Subject: reviewSubject, Text: reviewText}
}
