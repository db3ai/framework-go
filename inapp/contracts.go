// Package inapp stores durable recipient inboxes with explicit scope policies.
package inapp

import (
	"context"
	"database/sql"
	"errors"
)

var (
	ErrInvalid         = errors.New("invalid in-app message input")
	ErrUnauthenticated = errors.New("sign in to access your inbox")
	ErrForbidden       = errors.New("notification scope or recipient is unavailable")
	ErrNotFound        = errors.New("inbox item not found")
	ErrConflict        = errors.New("this notification key already has different content")
)

// Scope identifies the account inbox or a scope owned by an application policy.
type Scope struct {
	Type string `json:"type"`
	ID   string `json:"id,omitempty"`
}

// Account returns the scope whose ownership comes from the authenticated recipient.
func Account() Scope { return Scope{Type: "account"} }

// storedID supplies the reserved account scope ID used only in storage.
func (scope Scope) storedID() string {
	if scope.Type == "account" {
		return "account"
	}
	return scope.ID
}

// Action defines an app-owned destination subject to its own access rules.
type Action struct {
	Label string `json:"label"`
	Href  string `json:"href"`
}

// Message carries trusted, durable content with a required plain-text fallback.
// HTML renderers own sanitization of the optional rich body.
type Message struct {
	Title        string            `json:"title"`
	Body         string            `json:"body"`
	BodyHTML     string            `json:"bodyHtml,omitempty"`
	Severity     string            `json:"severity"`
	Presentation string            `json:"presentation"`
	Action       *Action           `json:"action,omitempty"`
	Context      map[string]string `json:"context,omitempty"`
}

// SendOptions describes the occurrence and explicit scope of a trusted server dispatch.
type SendOptions struct {
	Scope   Scope
	Type    string
	Key     string
	Subject string
}

// Acceptance reports committed persistence for one distinct recipient.
type Acceptance struct {
	UserID string `json:"userId"`
	ID     string `json:"id"`
	Status string `json:"status"`
}

// Item is the recipient-facing projection with independent state timestamps.
type Item struct {
	ID          string  `json:"id"`
	Type        string  `json:"type"`
	Subject     *string `json:"subject"`
	Message     Message `json:"message"`
	CreatedAt   string  `json:"createdAt"`
	ReadAt      *string `json:"readAt"`
	DismissedAt *string `json:"dismissedAt"`
	ArchivedAt  *string `json:"archivedAt"`
}

// InboxQuery selects a stable position in the active inbox, banner or unread view.
type InboxQuery struct {
	Scope  Scope
	Limit  int
	Before string
	View   string
}

// Page contains one scoped page and the total unread count for that scope.
type Page struct {
	Items       []Item  `json:"items"`
	UnreadCount int64   `json:"unreadCount"`
	NextBefore  *string `json:"nextBefore"`
}

// Options owns integration with identity, scope policies and committed delivery.
type Options struct {
	// ResolveRecipient locks and resolves an identity using the supplied transaction.
	// The default resolver uses the canonical Go Auth table. Empty means unavailable.
	ResolveRecipient func(context.Context, *sql.Tx, string) (string, error)
	// AuthorizeScope receives the current recipient, scope and receive/read/update operation.
	AuthorizeScope  func(context.Context, string, Scope, string) (bool, error)
	OnChanged       func(context.Context, string) error
	OnDeliveryError func(error)
}
