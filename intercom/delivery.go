package intercom

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"regexp"
	"time"

	"github.com/db3ai/framework-go/internal/ecmascript"
)

var eventNamePattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,99}$`)
var metadataKeyPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,100}$`)

// Metadata holds up to twenty plain-text or numeric event personalization fields.
type Metadata map[string]any

// Acceptance identifies a message accepted by the provider.
type Acceptance struct {
	ID string `json:"id"`
}

// contact holds the provider identity and role needed for one canonical recipient.
type contact struct {
	ID   string `json:"id"`
	Role string `json:"role"`
}

// Send submits a named event for an Intercom Outbound message using the persisted application ID.
func (notifications *Notifications) Send(ctx context.Context, userID, eventName string, metadata Metadata) error {
	if !eventNamePattern.MatchString(eventName) {
		return errors.New("Provide a valid Intercom event name.")
	}
	if !validMetadata(metadata) {
		return errors.New("Intercom event data supports up to twenty text or numeric fields.")
	}
	if metadata == nil {
		metadata = Metadata{}
	}
	ctx, cancel := context.WithTimeout(ctx, notifications.options.Timeout)
	defer cancel()
	if _, err := notifications.resolveContact(ctx, userID); err != nil {
		return err
	}
	response, err := notifications.request(ctx, "/events", map[string]any{
		"event_name": eventName, "user_id": userID, "created_at": time.Now().Unix(), "metadata": metadata,
	})
	if err != nil {
		return err
	}
	return accept(response, "event submission", nil)
}

// SendMessage submits one direct in-app message and returns the provider acceptance ID.
func (notifications *Notifications) SendMessage(ctx context.Context, userID string, message Message) (Acceptance, error) {
	if notifications.options.AdminID == "" {
		return Acceptance{}, errors.New("Direct Intercom messages require an admin ID.")
	}
	body, err := renderMessage(message)
	if err != nil {
		return Acceptance{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, notifications.options.Timeout)
	defer cancel()
	target, err := notifications.resolveContact(ctx, userID)
	if err != nil {
		return Acceptance{}, err
	}
	response, err := notifications.request(ctx, "/messages", map[string]any{
		"message_type": "inapp", "body": body,
		"from": map[string]string{"type": "admin", "id": notifications.options.AdminID},
		"to":   map[string]string{"type": "user", "id": target.ID},
		"create_conversation_without_contact_reply": false,
	})
	if err != nil {
		return Acceptance{}, err
	}
	var receipt Acceptance
	if err := accept(response, "message submission", &receipt); err != nil {
		return Acceptance{}, err
	}
	if receipt.ID == "" {
		return Acceptance{}, errors.New("Intercom returned no message acceptance ID.")
	}
	return receipt, nil
}

// resolveContact finds the exact user or reconciles their concurrent contact creation.
func (notifications *Notifications) resolveContact(ctx context.Context, userID string) (*contact, error) {
	if notifications.options.AccessToken == "" {
		return nil, errors.New("Intercom notification delivery requires an access token.")
	}
	if userID == "" {
		return nil, errors.New("Intercom requires a persisted recipient.")
	}
	recipient, err := notifications.findContact(ctx, userID)
	if err != nil {
		return nil, err
	}
	if recipient == nil {
		response, err := notifications.request(ctx, "/contacts", map[string]string{"external_id": userID, "role": "user"})
		if err != nil {
			return nil, err
		}
		if response.StatusCode == http.StatusConflict {
			response.Body.Close()
			recipient, err = notifications.findContact(ctx, userID)
		} else {
			err = accept(response, "contact creation", &recipient)
		}
		if err != nil {
			return nil, err
		}
	}
	if recipient == nil || recipient.Role != "user" || recipient.ID == "" {
		return nil, errors.New("Intercom contact resolution did not produce a user.")
	}
	return recipient, nil
}

// findContact performs an exact external-ID lookup and refuses ambiguous provider matches.
func (notifications *Notifications) findContact(ctx context.Context, userID string) (*contact, error) {
	response, err := notifications.request(ctx, "/contacts/search", map[string]any{
		"query": map[string]string{"field": "external_id", "operator": "=", "value": userID},
	})
	if err != nil {
		return nil, err
	}
	var found struct {
		Data []*contact `json:"data"`
	}
	if err := accept(response, "contact lookup", &found); err != nil {
		return nil, err
	}
	if found.Data == nil || len(found.Data) > 1 {
		return nil, errors.New("Intercom contact lookup returned an invalid or ambiguous identity.")
	}
	if len(found.Data) == 0 {
		return nil, nil
	}
	return found.Data[0], nil
}

// validMetadata checks the provider's field count, key syntax and scalar value types.
func validMetadata(metadata Metadata) bool {
	if len(metadata) > 20 {
		return false
	}
	for key, value := range metadata {
		if !metadataKeyPattern.MatchString(key) || !validField(value) {
			return false
		}
	}
	return true
}

// validField accepts bounded UTF-16 text and finite JSON numbers.
func validField(value any) bool {
	switch field := value.(type) {
	case string:
		return ecmascript.UTF16Length(field) <= 255
	case json.Number:
		number, err := field.Float64()
		return err == nil && json.Valid([]byte(field)) && !math.IsInf(number, 0) && !math.IsNaN(number)
	case float64:
		return !math.IsInf(field, 0) && !math.IsNaN(field)
	case float32:
		return !math.IsInf(float64(field), 0) && !math.IsNaN(float64(field))
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return true
	default:
		return false
	}
}
