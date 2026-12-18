package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"time"
)

const viteRenderInputLimit = 2 * 1024 * 1024
const viteRenderOutputLimit = 4 * 1024 * 1024

// ViteDevelopmentInput contains only data the native application has authorized for the browser.
type ViteDevelopmentInput struct {
	URL     string `json:"url"`
	Data    any    `json:"data"`
	BuildID string `json:"build_id"`
}

// ViteDevelopmentPage is the trusted markup and optional module list from the current server entry.
type ViteDevelopmentPage struct {
	HTML    string   `json:"html"`
	Modules []string `json:"modules"`
}

// ViteDevelopmentRenderer calls a local Vite server entry through its private development socket.
type ViteDevelopmentRenderer struct {
	client *http.Client
}

// NewViteDevelopmentRenderer connects only to the explicitly configured app-owned Unix socket.
func NewViteDevelopmentRenderer(socket string) (*ViteDevelopmentRenderer, error) {
	if !filepath.IsAbs(socket) {
		return nil, errors.New("the Vite development renderer needs an absolute socket path")
	}
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	return &ViteDevelopmentRenderer{client: &http.Client{
		Timeout: 4 * time.Second,
		Transport: &http.Transport{
			IdleConnTimeout: 30 * time.Second,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return dialer.DialContext(ctx, "unix", socket)
			},
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// Render loads a fresh development render while preserving the caller's cancellation and size limits.
func (renderer *ViteDevelopmentRenderer) Render(ctx context.Context, input ViteDevelopmentInput) (ViteDevelopmentPage, error) {
	var page ViteDevelopmentPage
	if !strings.HasPrefix(input.URL, "/") || input.BuildID == "" {
		return page, errors.New("invalid Vite development render input")
	}
	body, err := json.Marshal(input)
	if err != nil {
		return page, err
	}
	if len(body) > viteRenderInputLimit {
		return page, errors.New("Vite development render input exceeds its limit")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost/render", bytes.NewReader(body))
	if err != nil {
		return page, err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := renderer.client.Do(request)
	if err != nil {
		return page, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return page, fmt.Errorf("the Vite development renderer returned HTTP %d", response.StatusCode)
	}
	markup, err := io.ReadAll(io.LimitReader(response.Body, viteRenderOutputLimit+1))
	if err != nil {
		return page, err
	}
	if len(markup) > viteRenderOutputLimit {
		return page, errors.New("Vite development render output exceeds its limit")
	}
	if err := json.Unmarshal(markup, &page); err != nil {
		return page, err
	}
	return page, nil
}
