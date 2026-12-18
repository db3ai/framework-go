package ai

import (
	"encoding/json"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/inapp"
	"github.com/db3ai/framework-go/mail"
	"github.com/db3ai/framework-go/notifications"
	"github.com/db3ai/framework-go/push"
)

// AttentionNotificationType is the shared type for conversation inbox and delivery records.
const AttentionNotificationType = "ai.conversation"

// ConversationSubject groups notices for exactly one conversation in an authorized inbox.
func ConversationSubject(id string) string { return AttentionNotificationType + ":" + id }

// AttentionTarget supplies application-owned presentation and allowed external channels.
// An empty mail URL or disabled push leaves that channel out of the notification.
type AttentionTarget struct {
	Scope             inapp.Scope
	Href, MailURL     string
	Name, Title, Icon string
	Context           map[string]string
	Push              bool
	Holds             *AttentionHolds
}

// AttentionHolds overrides the normal and urgent delays when supplied by a host.
type AttentionHolds struct {
	Push, UrgentPush, Mail, UrgentMail time.Duration
}

// Notification renders attention for the existing inbox and unread-gated channels.
// The host checks current scope access and chooses trusted destinations before sending.
func (event AttentionEvent) Notification(target AttentionTarget) notifications.Notification {
	attention := event.Attention
	name := strings.TrimSpace(target.Name)
	if name == "" {
		name = "AI"
	}
	chat := strings.TrimSpace(target.Title)
	if chat == "" {
		chat = "Chat"
	}
	title := name + ": " + chat
	if target.Icon != "" {
		title = target.Icon + " " + title
	}
	title = limitAttentionText(title, 255)
	body := attentionBody(attention.AttentionSummary)
	urgent := attention.Urgency == AttentionUrgent
	important := urgent || attention.Kind != AttentionCompleted
	severity := "success"
	if attention.Kind == AttentionFailed {
		severity = "error"
	} else if important {
		severity = "warning"
	}
	holds := AttentionHolds{Push: 15 * time.Second, UrgentPush: 5 * time.Second, Mail: 10 * time.Minute, UrgentMail: time.Minute}
	if target.Holds != nil {
		holds = *target.Holds
	}
	subject := ConversationSubject(event.ConversationID)
	// Renders the selected channels for the recipient resolved by the notification service.
	selectContent := func(user auth.User) notifications.Content {
		content := notifications.Content{
			Key: attention.ID, Subject: subject, Scope: target.Scope, Important: important,
			InApp: &inapp.Message{
				Title: title, Body: body, Severity: severity, Presentation: "inbox",
				Action: &inapp.Action{Label: "Open chat", Href: target.Href}, Context: target.Context,
			},
		}
		if target.Push {
			delay, urgency := holds.Push, "normal"
			if urgent {
				delay, urgency = holds.UrgentPush, "high"
			}
			content.Channels = append(content.Channels, notifications.Channel{Name: "push", Hold: delay,
				// Puts the stable conversation subject on the recipient's browser notification.
				Render: func(item notifications.InboxContext) (json.RawMessage, error) {
					return notifications.RenderPush(notifications.PushMessage{
						Message:     push.Message{Title: title, Body: body, Href: target.Href, Tag: subject},
						SendOptions: push.SendOptions{Urgency: urgency},
					}, item)
				},
			})
		}
		if target.MailURL != "" {
			delay := holds.Mail
			if urgent {
				delay = holds.UrgentMail
			}
			content.Channels = append(content.Channels, notifications.Channel{Name: "mail", Hold: delay,
				// Addresses mail to the canonical recipient and binds the occurrence for retries.
				Render: func(_ notifications.InboxContext) (json.RawMessage, error) {
					return notifications.RenderMail(AttentionNotificationType, attention.ID, user.ID, mail.Message{
						To: []string{user.Email}, Subject: title, Text: body + "\n\nOpen the chat: " + target.MailURL,
					})
				},
			})
		}
		return content
	}
	return notifications.Notification{Type: AttentionNotificationType, Select: selectContent}
}

// attentionBody uses the model's note when present and the shared fallback otherwise.
func attentionBody(attention AttentionSummary) string {
	if attention.Note != nil {
		if body := strings.TrimSpace(*attention.Note); body != "" {
			return limitAttentionText(body, 1000)
		}
	}
	switch attention.Kind {
	case AttentionInput:
		return "Needs your input to carry on."
	case AttentionApproval:
		return "Waiting for your approval."
	case AttentionFailed:
		return "Stopped with an error."
	case AttentionBlocked:
		return "Is blocked and needs you."
	default:
		return "Finished. Open the chat to review what it did."
	}
}

// limitAttentionText bounds the rendered field without splitting a Unicode character.
func limitAttentionText(value string, limit int) string {
	for index, character := range value {
		limit -= utf16.RuneLen(character)
		if limit < 0 {
			return value[:index]
		}
	}
	return value
}
