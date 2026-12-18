// Package db provides field-owned record transformations and MariaDB operations.
package db

import (
	"context"
	"errors"
	"strings"
	"unicode"
	"unicode/utf16"

	"github.com/db3ai/framework-go/security"
)

// FieldError describes a stable validation failure without echoing the input.
type FieldError struct {
	Field string
	Code  string
}

// Error makes the field and stable reason available to application error handlers.
func (err *FieldError) Error() string { return err.Field + ": " + err.Code }

// EmailField owns the normalized identity stored in the corresponding database column.
type EmailField struct{ address string }

// Set normalizes an ordinary mailbox and applies the shared basic email rule.
func (field *EmailField) Set(input string) error {
	address := strings.ToLower(strings.TrimSpace(input))
	local, domain, separated := strings.Cut(address, "@")
	left, right, dotted := strings.Cut(domain, ".")
	if !separated || local == "" || !dotted || left == "" || right == "" ||
		strings.Contains(domain, "@") || strings.ContainsFunc(address, unicode.IsSpace) ||
		len(utf16.Encode([]rune(address))) > 255 {
		return &FieldError{Field: "email", Code: "email"}
	}
	field.address = address
	return nil
}

// Value returns the canonical value for a SQL write or a public projection.
func (field EmailField) Value() string { return field.address }

// AvatarField owns the stored media identifier and delegates URL policy to the app.
type AvatarField struct{ id string }

// Set assigns a media ULID. The caller can clear the field with nil and preserve
// it by leaving it untouched in an update that omits the field.
func (field *AvatarField) Set(input *string) error {
	if input == nil {
		field.id = ""
		return nil
	}
	id := strings.ToUpper(strings.TrimSpace(*input))
	if !ValidID(id) {
		return &FieldError{Field: "avatar", Code: "ulid"}
	}
	field.id = id
	return nil
}

// StorageValue returns the database value without calling the media resolver.
func (field AvatarField) StorageValue() *string {
	if field.id == "" {
		return nil
	}
	return &field.id
}

// URL projects a stored identifier via the host's authorized media route.
func (field AvatarField) URL(resolve func(string) string) *string {
	if field.id == "" || resolve == nil {
		return nil
	}
	url := resolve(field.id)
	return &url
}

// PasswordField isolates a record's pending plaintext from its committed credential.
type PasswordField struct {
	provider  security.PasswordHash
	committed string
	pending   []byte
	prepared  string
}

// NewPasswordField binds a provider to a newly created or hydrated record.
func NewPasswordField(provider security.PasswordHash, committed string) *PasswordField {
	return &PasswordField{provider: provider, committed: committed}
}

// Set validates a replacement credential and takes ownership of an independent copy.
func (field *PasswordField) Set(plaintext string) error {
	if len(utf16.Encode([]rune(plaintext))) < 12 {
		return &FieldError{Field: "password", Code: "minLength"}
	}
	field.stage(plaintext)
	return nil
}

// stage detaches trusted input from the caller and cancels any earlier preparation.
func (field *PasswordField) stage(plaintext string) {
	field.Discard()
	if plaintext != "" {
		field.pending = []byte(plaintext)
	}
}

// Prepare returns the credential for a pending SQL write. A failed write can retry
// the same prepared hash and the previously committed credential remains active.
func (field *PasswordField) Prepare(ctx context.Context) (string, error) {
	if field.prepared != "" {
		return field.prepared, nil
	}
	if field.pending == nil {
		if field.committed == "" {
			return "", &FieldError{Field: "password", Code: "required"}
		}
		return field.committed, nil
	}
	if field.provider == nil {
		return "", errors.New("password hash provider is missing")
	}
	encoded, err := field.provider.Hash(ctx, string(field.pending))
	if err != nil {
		return "", err
	}
	field.prepared = encoded
	return field.prepared, nil
}

// Commit adopts a prepared hash after its SQL write succeeds.
func (field *PasswordField) Commit() {
	if field.prepared != "" {
		field.committed = field.prepared
	}
	field.Discard()
}

// Discard clears an uncommitted replacement while retaining the persisted hash.
func (field *PasswordField) Discard() {
	clear(field.pending)
	field.pending = nil
	field.prepared = ""
}

// Verify checks the persisted credential using the field's configured provider.
func (field *PasswordField) Verify(ctx context.Context, plaintext string) (bool, error) {
	if field.committed == "" || field.provider == nil {
		return false, nil
	}
	return field.provider.Verify(ctx, plaintext, field.committed)
}

// MarshalJSON keeps a directly encoded password field free of its internal state.
// Public record projections omit the field entirely.
func (*PasswordField) MarshalJSON() ([]byte, error) { return []byte("null"), nil }
