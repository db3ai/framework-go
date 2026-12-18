// Package notifications coordinates scoped inbox items, preferences and durable channel delivery.
package notifications

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/inapp"
)

const (
	InApp = "inApp"
	Held  = "held"
)

var (
	ErrInvalid         = errors.New("invalid notification or channel")
	ErrRecipient       = errors.New("notification recipient is unavailable")
	ErrChannelDelivery = errors.New("notification channel delivery failed")
)

// Level governs a recipient's delivery outside their inbox.
type Level string

const (
	Everything    Level = "everything"
	ImportantOnly Level = "important"
	InAppOnly     Level = "inApp"
)

// Driver resolves and delivers a channel's data. An empty route means the user cannot be reached.
// Store may return nil to keep delivery metadata without message content in history.
type Driver struct {
	Route func(context.Context, auth.User) (string, error)
	Send  func(context.Context, string, json.RawMessage) (ProviderResult, error)
	Store func(json.RawMessage) json.RawMessage
}

// ProviderResult records acceptance by one channel and any provider-owned response fields.
type ProviderResult struct {
	ID   string          `json:"id,omitempty"`
	Data json.RawMessage `json:"data,omitempty"`
}

// Notification selects data for one canonical recipient. Select must not perform delivery.
type Notification struct {
	Type   string
	Select func(auth.User) Content
}

// Content defines an occurrence, an optional inbox item and zero or more external channels.
type Content struct {
	Key, Subject string
	Scope        inapp.Scope
	Important    bool
	InApp        *inapp.Message
	Channels     []Channel
}

// InboxContext identifies the accepted item a channel may link to or group with its own message.
type InboxContext struct {
	ID, Subject string
}

// Channel renders a plain JSON message once its inbox context is known.
type Channel struct {
	Name   string
	Hold   time.Duration
	Render func(InboxContext) (json.RawMessage, error)
}

// Options sets delivery policies for the default and per-type channel sets.
// Nil Channels allows all registered channels. A non-nil empty set disables every channel.
type Options struct {
	Channels       []string
	Types          map[string][]string
	WithoutContent []string
	Drivers        map[string]Driver
	Queue          string
}

// Delivery contains one canonical recipient's inbox receipt and external channel outcomes.
// Deferred external channels return Held. Immediate ones return ProviderResult.
type Delivery struct {
	UserID   string            `json:"userId"`
	InApp    *inapp.Acceptance `json:"inApp"`
	Channels map[string]any    `json:"channels"`
}

// Record shows the saved status and history of a single notification channel.
// Read through a trusted backend and choose an appropriate public projection before returning it.
type Record struct {
	ID, UserID, Type, Key, Channel, Address, Status, InAppID, Reference, Error string
	Content                                                                    json.RawMessage
}
