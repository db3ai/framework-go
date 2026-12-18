// Package network provides outbound HTTP with destination and resource limits.
package network

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

var (
	// ErrInvalidURL denotes a malformed or unsupported outbound URL or request.
	ErrInvalidURL = errors.New("invalid outbound HTTP URL or request")
	// ErrDestinationDenied denotes an address or origin refused by policy.
	ErrDestinationDenied = errors.New("outbound destination is not allowed")
	// ErrRedirectLimit denotes a response outside the permitted redirect budget.
	ErrRedirectLimit = errors.New("outbound redirect limit exceeded")
	// ErrBodyLimit denotes a response outside the permitted decoded byte budget.
	ErrBodyLimit = errors.New("outbound response exceeds its byte limit")
	// ErrTimeout denotes expiry of the operation's deadline.
	ErrTimeout = errors.New("outbound request deadline exceeded")
	// ErrTransport denotes a DNS, TCP, TLS or response transport failure.
	ErrTransport = errors.New("outbound network request failed")
)

// Options configures trusted destination and resource policies for a Client.
// Zero timeout and byte limit select 30 seconds and 8 MiB. A nil hop limit selects four.
type Options struct {
	AllowPrivate     bool
	AllowedOrigin    string
	MaxRedirects     *int
	ManualRedirects  bool
	Timeout          time.Duration
	MaxResponseBytes int64
	Resolver         Resolver
}

// Request describes one HTTP request. The standard method is GET when Method is empty.
// The caller does not modify headers or body concurrently with the request.
type Request struct {
	URL    string
	Method string
	Header http.Header
	Body   []byte
}

// Response contains validated headers and a decoded stream. The caller closes Body.
type Response struct {
	StatusCode int
	Header     http.Header
	FinalURL   string
	Body       *Body
}

// Client owns reusable connections tied to one immutable address policy.
// Its requests can run concurrently.
type Client struct {
	transport *http.Transport
	options   Options
	scope     string
	hops      int
}

// NewClient configures native HTTP(S) with verified TLS and no environment proxy.
// An optional AllowedOrigin must identify exactly one HTTP(S) origin.
func NewClient(options Options) (*Client, error) {
	if options.Timeout == 0 {
		options.Timeout = 30 * time.Second
	}
	if options.MaxResponseBytes == 0 {
		options.MaxResponseBytes = 8 << 20
	}
	hops := 4
	if options.MaxRedirects != nil {
		hops = *options.MaxRedirects
	}
	if options.Timeout < 0 || options.MaxResponseBytes < 0 || hops < 0 {
		return nil, errors.New("invalid outbound network limits")
	}
	scope, err := parseAllowedOrigin(options.AllowedOrigin, options.AllowPrivate)
	if err != nil {
		return nil, err
	}
	return &Client{
		options: options, scope: scope, hops: hops,
		transport: &http.Transport{
			DialContext: guardedDial(options), ForceAttemptHTTP2: true,
			TLSHandshakeTimeout: min(options.Timeout, 8*time.Second), IdleConnTimeout: 45 * time.Second,
			MaxIdleConns: 32, MaxIdleConnsPerHost: 2, MaxResponseHeaderBytes: 256 << 10,
		},
	}, nil
}

// CloseIdleConnections releases unused connections without cancelling active requests.
func (client *Client) CloseIdleConnections() {
	client.transport.CloseIdleConnections()
}

// Open validates every hop, then returns the final response with its original
// deadline and a byte limit on decoded reads. Close the body after use.
func (client *Client) Open(ctx context.Context, input Request) (*Response, error) {
	ctx, cancel := context.WithTimeout(ctx, client.options.Timeout)
	current, raw, err := client.redirect(ctx, input)
	if err != nil {
		cancel()
		return nil, err
	}
	encoding := strings.TrimSpace(raw.Header.Get("Content-Encoding"))
	if encoding != "" && !strings.EqualFold(encoding, "identity") {
		raw.Body.Close()
		cancel()
		return nil, ErrTransport
	}
	length := raw.ContentLength
	if raw.Request != nil && raw.Request.Method == http.MethodHead {
		length = 0
	}
	return &Response{
		StatusCode: raw.StatusCode, Header: raw.Header, FinalURL: current.String(),
		Body: &Body{source: raw.Body, ctx: ctx, cancel: cancel, maximum: client.options.MaxResponseBytes, length: length},
	}, nil
}

// redirect follows only supported redirects and evaluates the destination policy before every hop.
func (client *Client) redirect(ctx context.Context, input Request) (*url.URL, *http.Response, error) {
	current, err := ValidateURL(input.URL, client.options.AllowPrivate)
	if err != nil {
		return nil, nil, err
	}
	method := strings.ToUpper(input.Method)
	if method == "" {
		method = http.MethodGet
	}
	headers := make(http.Header, len(input.Header))
	for key, values := range input.Header {
		for _, value := range values {
			headers.Add(key, value)
		}
	}
	// Let net/http negotiate gzip and decode it before the byte budget is applied.
	headers.Del("Accept-Encoding")
	headers.Del("Host")
	body := input.Body
	for hop := 0; ; hop++ {
		if client.scope != "" && origin(current) != client.scope {
			return nil, nil, ErrDestinationDenied
		}
		request, err := http.NewRequestWithContext(ctx, method, current.String(), bytes.NewReader(body))
		if err != nil {
			return nil, nil, ErrInvalidURL
		}
		request.Header = headers.Clone()
		response, err := client.transport.RoundTrip(request)
		if err != nil {
			return nil, nil, classifyNetworkError(ctx, err)
		}
		location := response.Header.Get("Location")
		status := response.StatusCode
		if location == "" || client.options.ManualRedirects || !isRedirect(status) {
			return current, response, nil
		}
		response.Body.Close()
		if hop >= client.hops {
			return nil, nil, ErrRedirectLimit
		}
		resolved, err := current.Parse(location)
		if err != nil {
			return nil, nil, ErrInvalidURL
		}
		next, err := ValidateURL(resolved.String(), client.options.AllowPrivate)
		if err != nil {
			return nil, nil, err
		}
		if origin(current) != origin(next) {
			for _, name := range []string{"Authorization", "Cookie", "Proxy-Authorization"} {
				headers.Del(name)
			}
		}
		if status == 303 && method != http.MethodGet && method != http.MethodHead ||
			(status == 301 || status == 302) && method == http.MethodPost {
			method, body = http.MethodGet, nil
			headers.Del("Content-Type")
			headers.Del("Content-Length")
		}
		current = next
	}
}

// isRedirect identifies the HTTP statuses that can be followed.
func isRedirect(status int) bool {
	switch status {
	case 301, 302, 303, 307, 308:
		return true
	}
	return false
}

// classifyNetworkError exposes a stable failure without revealing a URL or resolver details.
func classifyNetworkError(ctx context.Context, err error) error {
	var timeout net.Error
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded), errors.Is(err, context.DeadlineExceeded), errors.As(err, &timeout) && timeout.Timeout():
		return ErrTimeout
	case errors.Is(ctx.Err(), context.Canceled), errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, ErrDestinationDenied):
		return ErrDestinationDenied
	case errors.Is(err, ErrInvalidURL):
		return ErrInvalidURL
	}
	return ErrTransport
}
