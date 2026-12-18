// Package mail submits app-authored mail to an explicit transport.
package mail

import (
	"context"
	"errors"
	"net/mail"
	"strings"
)

// ErrInvalid marks missing message content, recipients or invalid retry identity.
var ErrInvalid = errors.New("invalid mail message or configuration")

const defaultSender = "Platform <no-reply@platform.local>"

// Message carries provider-neutral content. The app authorizes its recipients and renders its templates.
type Message struct {
	To             []string          `json:"to"`
	From           string            `json:"from,omitempty"`
	Subject        string            `json:"subject"`
	Text           string            `json:"text,omitempty"`
	HTML           string            `json:"html,omitempty"`
	Headers        map[string]string `json:"headers,omitempty"`
	IdempotencyKey string            `json:"idempotencyKey,omitempty"`
}

// Delivery records one provider's acceptance. It may also carry a local preview path.
type Delivery struct {
	ID        string   `json:"id"`
	Transport string   `json:"transport"`
	Accepted  []string `json:"accepted"`
	Rejected  []string `json:"rejected"`
	Path      string   `json:"path,omitempty"`
}

// Transport submits one normalized message without a framework-owned retry loop.
type Transport interface {
	Send(context.Context, Message) (Delivery, error)
}

// Service sets a default sender and delegates delivery to the configured transport.
type Service struct {
	from      string
	transport Transport
}

// New creates the mail service with one app-selected transport.
func New(from string, transport Transport) (*Service, error) {
	if from == "" {
		from = defaultSender
	}
	if _, err := mail.ParseAddress(from); err != nil || transport == nil {
		return nil, ErrInvalid
	}
	return &Service{from: from, transport: transport}, nil
}

// DefaultSender returns the configured sender for app-owned durable message snapshots.
func (service *Service) DefaultSender() string { return service.from }

// Send validates the message and submits exactly one request to the configured transport.
func (service *Service) Send(ctx context.Context, message Message) (Delivery, error) {
	if len(message.To) == 0 || (message.Text == "" && message.HTML == "") ||
		len(message.IdempotencyKey) > 256 || strings.ContainsFunc(message.IdempotencyKey, func(ch rune) bool {
		return ch < '!' || ch > '~'
	}) {
		return Delivery{}, ErrInvalid
	}
	if message.From == "" {
		message.From = service.from
	}
	if _, err := mail.ParseAddress(message.From); err != nil {
		return Delivery{}, ErrInvalid
	}
	for _, address := range message.To {
		if _, err := mail.ParseAddress(address); err != nil {
			return Delivery{}, ErrInvalid
		}
	}
	return service.transport.Send(ctx, message)
}
