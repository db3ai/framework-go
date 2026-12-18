package mail

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/mail"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const providerResponseLimit = 1 << 20

// ErrTransport indicates that a provider request or its response could not be completed.
var ErrTransport = errors.New("mail provider request failed")

// ProviderError records a provider refusal with safe metadata for application-owned retry policy.
type ProviderError struct {
	Provider string
	Status   int
	Code     string
	RetryAt  *time.Time
}

// Error describes the refusal without revealing the provider response body or credentials.
func (failure *ProviderError) Error() string {
	return fmt.Sprintf("%s refused mail with HTTP %d", failure.Provider, failure.Status)
}

// httpProvider submits a single bounded request to a configured mail service.
type httpProvider struct {
	name     string
	endpoint string
	client   http.Client
}

// newHTTPProvider resolves a trusted endpoint and turns off HTTP redirect following.
func newHTTPProvider(name, base, defaultBase, path string) (httpProvider, error) {
	if base == "" {
		base = defaultBase
	}
	endpoint, err := url.Parse(base)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.Fragment != "" ||
		endpoint.ForceQuery || endpoint.RawQuery != "" || (endpoint.Scheme != "https" && endpoint.Scheme != "http") {
		return httpProvider{}, ErrInvalid
	}
	return httpProvider{
		name: name, endpoint: endpoint.JoinPath(path).String(),
		client: http.Client{
			Timeout: 15 * time.Second,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// submit accepts only this transport's API response and never replays its request body.
func (provider *httpProvider) submit(ctx context.Context, message Message, headers http.Header, body []byte) (Delivery, error) {
	accepted, err := recipientEmails(message.To)
	if err != nil {
		return Delivery{}, err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, provider.endpoint, bytes.NewReader(body))
	if err != nil {
		return Delivery{}, ErrInvalid
	}
	request.Header = headers
	// Idempotency-Key is for the provider and caller. Prevent net/http from replaying an email body.
	request.GetBody = nil
	response, err := provider.client.Do(request)
	if err != nil {
		return Delivery{}, errors.Join(ErrTransport, ctx.Err())
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, providerResponseLimit+1))
	if err != nil || len(raw) > providerResponseLimit {
		return Delivery{}, errors.Join(ErrTransport, ctx.Err())
	}
	var result map[string]any
	_ = json.Unmarshal(raw, &result)
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		code, _ := result["name"].(string)
		if len(code) > 100 || strings.ContainsFunc(code, func(ch rune) bool { return (ch < 'a' || ch > 'z') && ch != '_' }) {
			code = ""
		}
		return Delivery{}, &ProviderError{
			Provider: provider.name, Status: response.StatusCode, Code: code,
			RetryAt: retryAfter(response.Header.Get("Retry-After"), time.Now()),
		}
	}
	id, _ := result["id"].(string)
	return Delivery{ID: id, Transport: provider.name, Accepted: accepted, Rejected: []string{}}, nil
}

// recipientEmails extracts the plain mailbox addresses returned in acceptance metadata.
func recipientEmails(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, ErrInvalid
	}
	emails := make([]string, 0, len(raw))
	for _, value := range raw {
		address, err := mail.ParseAddress(value)
		if err != nil {
			return nil, ErrInvalid
		}
		emails = append(emails, address.Address)
	}
	return emails, nil
}

// validCredential excludes whitespace and control characters from HTTP credential configuration.
func validCredential(value string) bool {
	return value != "" && !strings.ContainsFunc(value, func(ch rune) bool { return ch < '!' || ch > '~' })
}

// retryAfter reads either Retry-After representation and ignores invalid or elapsed deadlines.
func retryAfter(value string, now time.Time) *time.Time {
	if value == "" {
		return nil
	}
	var deadline time.Time
	if !strings.ContainsFunc(value, func(ch rune) bool { return ch < '0' || ch > '9' }) {
		seconds, err := strconv.ParseUint(value, 10, 64)
		if err != nil || seconds > uint64((1<<63-1)/time.Second) {
			return nil
		}
		deadline = now.Add(time.Duration(seconds) * time.Second)
	} else {
		date, err := http.ParseTime(value)
		if err != nil {
			return nil
		}
		deadline = date
	}
	if !deadline.After(now) {
		return nil
	}
	deadline = deadline.UTC()
	return &deadline
}
