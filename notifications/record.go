package notifications

import (
	"context"
	"encoding/json"
	"unicode/utf16"
)

// ComposedNotification is one trusted server-authored message on a registered channel.
// Address is optional. The driver resolves the canonical account's route when it is empty.
type ComposedNotification struct {
	UserID, Type, Key, Channel, Address string
	Message                             json.RawMessage
}

// SendRecord submits a one-off message immediately and keeps a separate history row for the attempt.
// Applications authorize the send. This path intentionally bypasses notification preferences.
func (service *Service) SendRecord(ctx context.Context, input ComposedNotification) (string, ProviderResult, error) {
	driver, configured := service.options.Drivers[input.Channel]
	if !configured || !typeName.MatchString(input.Type) ||
		!json.Valid(input.Message) || len(utf16.Encode([]rune(input.Key))) > 255 {
		return "", ProviderResult{}, ErrInvalid
	}
	user, found, err := service.users.FindUser(ctx, input.UserID)
	if err != nil {
		return "", ProviderResult{}, err
	}
	if !found {
		return "", ProviderResult{}, ErrRecipient
	}
	address := input.Address
	if address == "" {
		address, err = driver.Route(ctx, user)
		if err != nil {
			return "", ProviderResult{}, err
		}
	}
	if address == "" {
		return "", ProviderResult{}, ErrRecipient
	}
	if len(utf16.Encode([]rune(address))) > 320 {
		return "", ProviderResult{}, ErrInvalid
	}
	stored := service.stored(input.Type, driver, input.Message)
	if len(stored) != 0 && !json.Valid(stored) {
		return "", ProviderResult{}, ErrInvalid
	}
	entry := Record{
		UserID: user.ID, Type: input.Type, Key: input.Key, Channel: input.Channel,
		Address: address, Content: stored,
	}
	return service.sendImmediate(ctx, entry, driver, input.Message)
}

// sendImmediate creates the history before invoking the provider and retains its ID on failure.
func (service *Service) sendImmediate(ctx context.Context, entry Record, driver Driver, message json.RawMessage) (string, ProviderResult, error) {
	entry.Status = "sending"
	id, err := recordDelivery(ctx, service.pool, entry)
	if err != nil {
		return "", ProviderResult{}, err
	}
	entry.ID = id
	outcome, err := service.send(ctx, entry, driver, message)
	return id, outcome, err
}
