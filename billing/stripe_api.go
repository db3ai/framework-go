package billing

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const stripeAPIVersion = "2026-08-26.dahlia"

// ErrStripeAPI indicates an unavailable, unsuccessful or invalid Stripe API response.
var ErrStripeAPI = errors.New("Stripe API request failed")

var (
	errStripeAuthentication = errors.New("Stripe invoice payment requires authentication")
	errStripeDecline        = errors.New("Stripe invoice payment was declined")
)

// StripeAPI makes versioned Stripe requests without including credentials or response bodies in errors.
type StripeAPI struct {
	origin string
	secret string
	client *http.Client
}

// NewStripeAPI uses the Stripe API origin by default. A trusted HTTPS origin or HTTP loopback can be supplied explicitly.
func NewStripeAPI(secret, origin string) (*StripeAPI, error) {
	if secret == "" || strings.TrimSpace(secret) != secret {
		return nil, errors.New("provide a nonempty Stripe API key")
	}
	if origin == "" {
		origin = "https://api.stripe.com"
	}
	u, err := url.Parse(origin)
	if err != nil || !validStripeOrigin(u) {
		return nil, errors.New("provide an HTTPS Stripe API origin or HTTP loopback origin")
	}
	return &StripeAPI{
		origin: strings.TrimSuffix(u.String(), "/"), secret: secret,
		client: &http.Client{Timeout: 5 * time.Second, CheckRedirect: refuseStripeRedirect},
	}, nil
}

// validStripeOrigin confines the client to one configured origin with no embedded credentials.
func validStripeOrigin(origin *url.URL) bool {
	if origin.Hostname() == "" || origin.User != nil || origin.RawQuery != "" || origin.ForceQuery || origin.Fragment != "" || origin.RawPath != "" || (origin.Path != "" && origin.Path != "/") {
		return false
	}
	host := origin.Hostname()
	return origin.Scheme == "https" || origin.Scheme == "http" && (host == "localhost" || net.ParseIP(host).IsLoopback())
}

// refuseStripeRedirect stops a configured endpoint from moving authenticated requests to another origin.
func refuseStripeRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// request sends form-encoded Stripe parameters and decodes one bounded success response.
func (api *StripeAPI) request(ctx context.Context, method, path string, values url.Values, idempotencyKey string, target any) error {
	endpoint := api.origin + "/v1/" + path
	var body io.Reader
	if method == http.MethodGet {
		if len(values) > 0 {
			endpoint += "?" + values.Encode()
		}
	} else {
		body = strings.NewReader(values.Encode())
	}
	request, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return ErrStripeAPI
	}
	request.Header.Set("Authorization", "Bearer "+api.secret)
	request.Header.Set("Stripe-Version", stripeAPIVersion)
	if body != nil {
		request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if idempotencyKey != "" {
		request.Header.Set("Idempotency-Key", idempotencyKey)
	}
	response, err := api.client.Do(request)
	if err != nil {
		return ErrStripeAPI
	}
	defer response.Body.Close()
	const maxResponse = 1 << 20
	data, err := io.ReadAll(io.LimitReader(response.Body, maxResponse+1))
	if err != nil || len(data) > maxResponse {
		return ErrStripeAPI
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return stripeResponseError(response.StatusCode, data)
	}
	if json.Unmarshal(data, target) != nil {
		return ErrStripeAPI
	}
	return nil
}

// stripeResponseError exposes just the authenticated payment outcomes that can safely settle an invoice.
func stripeResponseError(status int, data []byte) error {
	if status >= 400 && status < 500 {
		var failure struct {
			Error struct {
				Type string `json:"type"`
				Code string `json:"code"`
			} `json:"error"`
		}
		if json.Unmarshal(data, &failure) == nil {
			if failure.Error.Code == "invoice_payment_intent_requires_action" {
				return errors.Join(ErrStripeAPI, errStripeAuthentication)
			}
			if failure.Error.Type == "card_error" {
				return errors.Join(ErrStripeAPI, errStripeDecline)
			}
		}
	}
	return ErrStripeAPI
}

// validStripeResource restricts provider identifiers that will become REST path segments.
func validStripeResource(id string) bool {
	if id == "" || len(id) > 255 {
		return false
	}
	for _, c := range id {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' || c == ':') {
			return false
		}
	}
	return true
}
