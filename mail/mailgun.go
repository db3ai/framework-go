package mail

import (
	"bytes"
	"context"
	"encoding/base64"
	"mime/multipart"
	"net/http"
	"strings"
)

// MailgunTransport submits an email through a configured Mailgun sending domain.
type MailgunTransport struct {
	provider httpProvider
	key      string
}

// NewMailgunTransport selects the standard US endpoint when no regional base URL is supplied.
func NewMailgunTransport(apiKey, domain, baseURL string) (*MailgunTransport, error) {
	if !validCredential(apiKey) || !sendingDomain(domain) {
		return nil, ErrInvalid
	}
	provider, err := newHTTPProvider("mailgun", baseURL, "https://api.mailgun.net/v3", domain+"/messages")
	if err != nil {
		return nil, err
	}
	return &MailgunTransport{provider: provider, key: apiKey}, nil
}

// Send submits Mailgun's form fields with a separate value for each recipient.
func (transport *MailgunTransport) Send(ctx context.Context, message Message) (Delivery, error) {
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	fields := []struct{ name, value string }{
		{"from", message.From}, {"subject", message.Subject}, {"text", message.Text}, {"html", message.HTML},
	}
	for _, field := range fields {
		if field.value == "" && (field.name == "text" || field.name == "html") {
			continue
		}
		if err := form.WriteField(field.name, field.value); err != nil {
			return Delivery{}, ErrTransport
		}
	}
	for _, recipient := range message.To {
		if err := form.WriteField("to", recipient); err != nil {
			return Delivery{}, ErrTransport
		}
	}
	if err := form.Close(); err != nil {
		return Delivery{}, ErrTransport
	}
	headers := http.Header{
		"Content-Type":  {form.FormDataContentType()},
		"Authorization": {"Basic " + base64.StdEncoding.EncodeToString([]byte("api:"+transport.key))},
	}
	return transport.provider.submit(ctx, message, headers, body.Bytes())
}

// sendingDomain checks that the sending domain is one safe path segment.
func sendingDomain(domain string) bool {
	if len(domain) > 253 {
		return false
	}
	for _, label := range strings.Split(domain, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' ||
			strings.ContainsFunc(label, func(ch rune) bool {
				return !(ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || ch == '-')
			}) {
			return false
		}
	}
	return true
}
