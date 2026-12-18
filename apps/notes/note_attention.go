package notes

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/inapp"
)

// EnableAgentAttention tells the owner about their Note Assistant turns.
// The host only delivers to the current owner of the saved note.
func (app *HTTP) EnableAgentAttention() {
	app.conversations.SetAttentionHandler(app.deliverAgentAttention)
}

// deliverAgentAttention reuses the current inbox and configured unread-gated channels.
func (app *HTTP) deliverAgentAttention(ctx context.Context, event ai.AttentionEvent) error {
	scope := event.Scope
	if scope.Agent != noteAssistant || scope.User == "" || scope.Scope == "" ||
		!slices.Contains(event.Attention.Recipients, scope.User) {
		return nil
	}
	if _, err := app.notes.Find(ctx, scope.User, scope.Scope); err != nil {
		if IsMissing(err) {
			return nil
		}
		return err
	}
	target := ai.AttentionTarget{
		Scope: inapp.Scope{Type: "note", ID: scope.Scope},
		Href:  fmt.Sprintf("/notes/assistant.html?note=%s&conversation=%s", scope.Scope, event.ConversationID),
		Name:  "Notes assistant", Context: map[string]string{"app": "notes"},
		Title: event.Title, Icon: event.Icon,
		Push: app.webPush != nil,
	}
	if app.notificationSender != nil {
		target.MailURL = strings.TrimRight(app.origin, "/") + target.Href
	}
	notice := event.Notification(target)
	if app.notifications == nil {
		inbox := notice.Select(auth.User{ID: scope.User})
		_, err := app.inbox.Send(ctx, []string{scope.User}, *inbox.InApp, inapp.SendOptions{
			Scope: inbox.Scope, Type: notice.Type, Key: inbox.Key, Subject: inbox.Subject,
		})
		return err
	}
	if _, err := app.notifications.Send(ctx, []string{scope.User}, notice); err != nil {
		return err
	}
	app.notifySQLWork(ctx)
	return nil
}
