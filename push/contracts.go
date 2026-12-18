// Package push stores browser subscriptions and delivers encrypted Web Push messages.
package push

import (
	"errors"
	"net/http"
)

// ErrInvalid identifies a malformed subscription or unsupported push endpoint.
var ErrInvalid = errors.New("invalid push subscription")

// Options configures the contact and destination policy for one application.
type Options struct {
	AppOrigin string
	Subject   string
	Hosts     []string
	Client    *http.Client
}

// Subscription is the JSON submitted by the browser's PushSubscription.toJSON().
type Subscription struct {
	Endpoint string      `json:"endpoint"`
	Keys     BrowserKeys `json:"keys"`
}

// BrowserKeys contains the device's P-256 ECDH key and per-subscription auth secret.
type BrowserKeys struct {
	P256DH string `json:"p256dh"`
	Auth   string `json:"auth"`
}

// Device exposes account-owned device metadata without endpoint credentials.
type Device struct {
	ID         string  `json:"id"`
	Label      *string `json:"label"`
	CreatedAt  string  `json:"createdAt"`
	LastUsedAt *string `json:"lastUsedAt"`
}

// Message is the content the browser displays on its device.
type Message struct {
	Title string `json:"title"`
	Body  string `json:"body"`
	Href  string `json:"href,omitempty"`
	Tag   string `json:"tag,omitempty"`
}

// SendOptions contains Web Push delivery hints. A nil TTL keeps the one-day default.
type SendOptions struct {
	TTLSeconds *int   `json:"ttlSeconds,omitempty"`
	Urgency    string `json:"urgency,omitempty"`
}
