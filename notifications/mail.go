package notifications

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/mail"
)

// MailDriver adapts the app's mail service to the notification channel registry.
func MailDriver(sender *mail.Service) Driver {
	return Driver{
		Route: func(_ context.Context, user auth.User) (string, error) { return user.Email, nil },
		Send: func(ctx context.Context, _ string, payload json.RawMessage) (ProviderResult, error) {
			var message mail.Message
			if err := json.Unmarshal(payload, &message); err != nil || sender == nil {
				return ProviderResult{}, ErrInvalid
			}
			result, err := sender.Send(ctx, message)
			if err != nil {
				return ProviderResult{}, err
			}
			data, err := json.Marshal(result)
			return ProviderResult{ID: result.ID, Data: data}, err
		},
	}
}

// RenderMail returns a channel payload with a stable provider retry key unless the message already has one.
func RenderMail(kind, key, userID string, message mail.Message) (json.RawMessage, error) {
	if message.IdempotencyKey == "" && key != "" {
		var envelope bytes.Buffer
		encoder := json.NewEncoder(&envelope)
		encoder.SetEscapeHTML(false)
		if err := encoder.Encode([3]string{kind, key, userID}); err != nil {
			return nil, err
		}
		hash := sha256.Sum256(bytes.TrimSuffix(envelope.Bytes(), []byte("\n")))
		message.IdempotencyKey = "notification/" + hex.EncodeToString(hash[:])
	}
	return json.Marshal(message)
}
