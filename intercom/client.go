// Package intercom sends explicit notifications to a persisted application recipient.
package intercom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

const origin = "https://api.intercom.io"

// Options supplies server-side credentials and a deadline covering one complete delivery.
type Options struct {
	AccessToken string
	AdminID     string
	Timeout     time.Duration
	// Transport lets a host supply its existing proxy or private TLS trust configuration.
	Transport http.RoundTripper
}

// DeliveryError describes a provider's HTTP refusal without retaining its response body.
type DeliveryError struct {
	Operation string
	Status    int
}

// Error returns the operation and HTTP status for safe reporting at the application boundary.
func (failure *DeliveryError) Error() string {
	return fmt.Sprintf("Intercom %s failed (%d).", failure.Operation, failure.Status)
}

// Notifications sends events and direct Messenger messages through the fixed Intercom API.
type Notifications struct {
	options Options
	client  *http.Client
}

var (
	errRedirect = errors.New("Intercom attempted a redirect.")
	errResponse = errors.New("Intercom returned an invalid response.")
)

// New builds an idle client. A zero timeout selects ten seconds, and credentials are checked at delivery.
func New(options Options) (*Notifications, error) {
	if options.Timeout == 0 {
		options.Timeout = 10 * time.Second
	}
	if options.Timeout < time.Millisecond || options.Timeout > 30*time.Second || options.Timeout%time.Millisecond != 0 {
		return nil, errors.New("Intercom timeout must be between 1 and 30000 milliseconds.")
	}
	return &Notifications{options: options, client: &http.Client{Transport: options.Transport, CheckRedirect: refuseRedirect}}, nil
}

// refuseRedirect stops the request before it can send credentials to a redirect target.
func refuseRedirect(_ *http.Request, _ []*http.Request) error { return errRedirect }

// request sends one JSON operation without buffering any rejected provider response.
func (notifications *Notifications) request(ctx context.Context, path string, body any) (*http.Response, error) {
	data, err := json.Marshal(body)
	if err != nil {
		return nil, errors.New("Intercom request data is invalid.")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+path, bytes.NewReader(data))
	if err != nil {
		return nil, errors.New("Intercom request could not be prepared.")
	}
	request.Header.Set("Authorization", "Bearer "+notifications.options.AccessToken)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Intercom-Version", "2.14")
	response, err := notifications.client.Do(request)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, errRedirect) {
			return nil, errRedirect
		}
		return nil, errors.New("Intercom request failed.")
	}
	switch response.StatusCode {
	case 301, 302, 303, 307, 308:
		response.Body.Close()
		return nil, errRedirect
	}
	return response, nil
}

// accept closes a provider response and decodes its successful result when one is required.
func accept(response *http.Response, operation string, target any) error {
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return &DeliveryError{Operation: operation, Status: response.StatusCode}
	}
	if target != nil {
		body, err := io.ReadAll(response.Body)
		if err != nil || json.Unmarshal(body, target) != nil {
			return errResponse
		}
	}
	return nil
}
