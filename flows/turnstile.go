package flows

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

const maxTurnstileTokenBytes = 2048
const maxTurnstileResponseBytes = 16 << 10
const turnstileSiteVerify = "https://challenges.cloudflare.com/turnstile/v0/siteverify"

// TurnstileVerification is the provider boundary for one form response token.
type TurnstileVerification struct {
	Secret   string
	Response string
	RemoteIP netip.Addr
}

// TurnstileVerifier returns true only after the provider approves a challenge.
type TurnstileVerifier func(context.Context, TurnstileVerification) bool

var turnstileClient = &http.Client{
	Timeout: 5 * time.Second,
	CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

// verifyTurnstile validates the token server-side against Cloudflare's Siteverify API.
func verifyTurnstile(ctx context.Context, verification TurnstileVerification) bool {
	return verifyTurnstileWith(ctx, turnstileClient, verification)
}

// verifyTurnstileWith sends the narrow provider request and fails closed on errors.
func verifyTurnstileWith(ctx context.Context, client *http.Client, verification TurnstileVerification) bool {
	fields := url.Values{"secret": {verification.Secret}, "response": {verification.Response}}
	if verification.RemoteIP.IsValid() {
		fields.Set("remoteip", verification.RemoteIP.String())
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, turnstileSiteVerify, strings.NewReader(fields.Encode()))
	if err != nil {
		return false
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response, err := client.Do(request)
	if err != nil {
		return false
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return false
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxTurnstileResponseBytes+1))
	if err != nil || len(data) > maxTurnstileResponseBytes {
		return false
	}
	var result struct{ Success bool }
	return json.Unmarshal(data, &result) == nil && result.Success
}
