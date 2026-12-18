package notifications

import (
	"context"
	"encoding/json"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/push"
)

// PushMessage is the provider-neutral payload stored for one notification delivery.
type PushMessage struct {
	push.Message
	push.SendOptions
}

// PushDriver adapts the push service to immediate and unread-gated notifications.
func PushDriver(service *push.Service) Driver {
	return Driver{
		Route: func(ctx context.Context, user auth.User) (string, error) {
			if service == nil {
				return "", nil
			}
			present, err := service.HasDevices(ctx, user.ID)
			if !present || err != nil {
				return "", err
			}
			return user.ID, nil
		},
		Send: func(ctx context.Context, owner string, payload json.RawMessage) (ProviderResult, error) {
			var message PushMessage
			if service == nil || json.Unmarshal(payload, &message) != nil {
				return ProviderResult{}, ErrInvalid
			}
			devices, err := service.Send(ctx, owner, message.Message, message.SendOptions)
			if err != nil {
				return ProviderResult{}, err
			}
			receipt, err := json.Marshal(struct {
				Devices int `json:"devices"`
			}{Devices: devices})
			return ProviderResult{Data: receipt}, err
		},
	}
}

// RenderPush preserves the app's tag or defaults it to the accepted inbox subject or ID.
func RenderPush(message PushMessage, item InboxContext) (json.RawMessage, error) {
	if message.Tag == "" {
		message.Tag = item.Subject
		if message.Tag == "" {
			message.Tag = item.ID
		}
	}
	return json.Marshal(message)
}
