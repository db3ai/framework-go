package network

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"sync/atomic"
	"time"
)

const captureMaximumBytes = 2 << 20
const capturePNG = "\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR\x00\x00\x02\x80\x00\x00\x01\xe0"

var captureToken = regexp.MustCompile(`^[A-Za-z0-9_-]{32,256}$`)

// BrowserCapture calls a supervised loopback capture worker using per-request proxies.
type BrowserCapture struct {
	client   *Client
	endpoint string
	token    string
	origin   string
	private  bool
}

// NewBrowserCapture validates the trusted worker address, credential and optional source origin.
func NewBrowserCapture(worker, token, allowedOrigin string) (*BrowserCapture, error) {
	endpoint, err := ValidateURL(worker, true)
	if err != nil || endpoint.Port() == "" || worker != "http://127.0.0.1:"+endpoint.Port() || !captureToken.MatchString(token) {
		return nil, errors.New("configure a loopback capture worker and service token")
	}
	allowPrivate := false
	if allowedOrigin != "" {
		scope, err := ValidateURL(allowedOrigin, true)
		if err != nil {
			return nil, err
		}
		allowPrivate = scope.Hostname() == "127.0.0.1" || scope.Hostname() == "::1"
		if _, err := parseAllowedOrigin(allowedOrigin, allowPrivate); err != nil {
			return nil, err
		}
	}
	client, err := NewClient(Options{
		AllowPrivate: true, AllowedOrigin: worker, ManualRedirects: true,
		Timeout: 15 * time.Second, MaxResponseBytes: captureMaximumBytes,
	})
	if err != nil {
		return nil, err
	}
	return &BrowserCapture{client: client, endpoint: worker + "/capture", token: token, origin: allowedOrigin, private: allowPrivate}, nil
}

// Capture reads one fixed PNG viewport and closes the guarded browser connection on every exit.
func (capture *BrowserCapture) Capture(ctx context.Context, rawURL string, limit int64) ([]byte, error) {
	target, err := ValidateURL(rawURL, capture.private)
	if err != nil {
		return nil, err
	}
	if len(rawURL) > 2048 {
		return nil, ErrInvalidURL
	}
	if capture.origin != "" {
		scope, _ := ValidateURL(capture.origin, capture.private)
		if origin(scope) != origin(target) {
			return nil, ErrDestinationDenied
		}
	}
	var denied atomic.Bool
	proxy, err := StartBrowserProxy(ctx, BrowserProxyOptions{
		AllowPrivate: capture.private, AllowedOrigin: capture.origin, IdleTimeout: 15 * time.Second,
		OnBlocked: func(string, error) { denied.Store(true) },
	})
	if err != nil {
		return nil, ErrTransport
	}
	defer proxy.Close()
	body, err := json.Marshal(struct {
		URL    string               `json:"url"`
		Origin string               `json:"origin,omitempty"`
		Proxy  BrowserProxySettings `json:"proxy"`
	}{rawURL, capture.origin, proxy.Settings()})
	if err != nil {
		return nil, ErrTransport
	}
	response, err := capture.client.Open(ctx, Request{
		URL: capture.endpoint, Method: http.MethodPost, Body: body,
		Header: http.Header{"Authorization": {"Bearer " + capture.token}, "Content-Type": {"application/json"}},
	})
	if err != nil {
		if denied.Load() {
			return nil, ErrDestinationDenied
		}
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 || response.Header.Get("Content-Type") != "image/png" {
		if denied.Load() {
			return nil, ErrDestinationDenied
		}
		if response.StatusCode == 504 {
			return nil, ErrTimeout
		}
		return nil, ErrTransport
	}
	maximum := min(limit, captureMaximumBytes)
	png, err := io.ReadAll(io.LimitReader(response.Body, maximum+1))
	if err != nil {
		return nil, err
	}
	if int64(len(png)) > maximum {
		return nil, ErrBodyLimit
	}
	if len(png) < len(capturePNG) || string(png[:len(capturePNG)]) != capturePNG {
		return nil, ErrTransport
	}
	return png, nil
}
