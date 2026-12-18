package mail

import (
	"context"
	"encoding/json"
	"net/http"
)

// ResendTransport submits a normalized email through Resend's HTTP API.
type ResendTransport struct {
	provider httpProvider
	key      string
}

// NewResendTransport selects the standard endpoint when no base URL is supplied.
func NewResendTransport(apiKey, baseURL string) (*ResendTransport, error) {
	if !validCredential(apiKey) {
		return nil, ErrInvalid
	}
	provider, err := newHTTPProvider("resend", baseURL, "https://api.resend.com", "emails")
	if err != nil {
		return nil, err
	}
	return &ResendTransport{provider: provider, key: apiKey}, nil
}

// Send preserves the message headers and passes explicit retry identity in the API header.
func (transport *ResendTransport) Send(ctx context.Context, message Message) (Delivery, error) {
	retryKey := message.IdempotencyKey
	message.IdempotencyKey = ""
	data, err := json.Marshal(message)
	if err != nil {
		return Delivery{}, ErrInvalid
	}
	headers := http.Header{"Content-Type": {"application/json"}, "Authorization": {"Bearer " + transport.key}}
	if retryKey != "" {
		headers.Set("Idempotency-Key", retryKey)
	}
	return transport.provider.submit(ctx, message, headers, data)
}
