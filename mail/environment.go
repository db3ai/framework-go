package mail

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// NewFromEnv creates a mail service from the supplied lookup. A nil lookup reads
// the process environment. MAIL_FROM takes precedence over the app's fallback.
func NewFromEnv(read func(string) string, fallbackFrom string) (*Service, error) {
	if read == nil {
		read = os.Getenv
	}
	transport, err := TransportFromEnv(read)
	if err != nil {
		return nil, err
	}
	from := read("MAIL_FROM")
	if from == "" {
		from = fallbackFrom
	}
	return New(from, transport)
}

// TransportFromEnv selects one configured transport without sending or creating
// a preview directory. Empty and unrecognised selections use local previews.
// A nil lookup reads the process environment.
func TransportFromEnv(read func(string) string) (Transport, error) {
	if read == nil {
		read = os.Getenv
	}
	selected := read("MAIL_TRANSPORT")
	if selected == "" {
		selected = read("MAIL_MAILER")
	}
	switch strings.ToLower(selected) {
	case "resend":
		key := read("RESEND_API_KEY")
		if key == "" {
			return nil, fmt.Errorf("RESEND_API_KEY is required for resend transport: %w", ErrInvalid)
		}
		return NewResendTransport(key, read("RESEND_BASE_URL"))
	case "mailgun":
		key, domain := read("MAILGUN_API_KEY"), read("MAILGUN_DOMAIN")
		if key == "" || domain == "" {
			return nil, fmt.Errorf("MAILGUN_API_KEY and MAILGUN_DOMAIN are required for mailgun transport: %w", ErrInvalid)
		}
		return NewMailgunTransport(key, domain, read("MAILGUN_BASE_URL"))
	default:
		directory := read("MAIL_FILE_DIRECTORY")
		if directory == "" {
			root, err := os.Getwd()
			if err != nil {
				return nil, err
			}
			directory = filepath.Join(root, "storage", "mail")
		}
		return environmentFileTransport{directory: directory}, nil
	}
}

// environmentFileTransport opens the private outbox only for a delivery.
type environmentFileTransport struct {
	directory string
}

// Send reuses the bounded file transport and releases its directory handle on return.
func (transport environmentFileTransport) Send(ctx context.Context, message Message) (Delivery, error) {
	if err := ctx.Err(); err != nil {
		return Delivery{}, err
	}
	outbox, err := OpenFileTransport(transport.directory)
	if err != nil {
		return Delivery{}, err
	}
	defer outbox.Close()
	return outbox.Send(ctx, message)
}
