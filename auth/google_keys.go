package auth

import (
	"context"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const googleJWKS = "https://www.googleapis.com/oauth2/v3/certs"
const googleKeyBytes = 1 << 20
const googleKeyTimeout = 15 * time.Second

// GoogleJWK contains public verification material from a trusted Google signing-key set.
type GoogleJWK struct {
	KeyID      string   `json:"kid"`
	KeyType    string   `json:"kty"`
	Use        string   `json:"use"`
	Algorithm  string   `json:"alg"`
	Modulus    string   `json:"n"`
	Exponent   string   `json:"e"`
	Operations []string `json:"key_ops"`
}

// googleSigningKeys shares immutable RSA keys and coalesces requests at expiry.
type googleSigningKeys struct {
	endpoint string
	client   *http.Client
	mux      sync.Mutex
	keys     map[string]*rsa.PublicKey
	expires  time.Time
	loading  *googleKeyLoad
}

// googleKeyLoad gives each waiter a cancelable way to observe the same fetch result.
type googleKeyLoad struct {
	done chan struct{}
	keys map[string]*rsa.PublicKey
	err  error
}

// newGoogleSigningKeys validates static material or locks the remote key URL and transport policy.
func newGoogleSigningKeys(options GoogleOptions) (*googleSigningKeys, error) {
	if options.StaticKeys != nil {
		keys, err := parseGoogleKeys(options.StaticKeys)
		if err != nil {
			return nil, err
		}
		return &googleSigningKeys{keys: keys}, nil
	}
	endpoint := options.JWKSURL
	if endpoint == "" {
		endpoint = googleJWKS
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil || parsed.Fragment != "" ||
		parsed.RawQuery != "" || parsed.ForceQuery || (parsed.Scheme != "https" && !isGoogleLoopbackURL(parsed)) {
		return nil, errors.New("Google signing keys require a trusted HTTPS endpoint or loopback HTTP")
	}
	var client http.Client
	if options.HTTPClient != nil {
		client = *options.HTTPClient
	}
	if client.Timeout <= 0 || client.Timeout > googleKeyTimeout {
		client.Timeout = googleKeyTimeout
	}
	// Do not forward a trusted key request to a server selected by an HTTP response.
	client.CheckRedirect = refuseGoogleKeyRedirect
	return &googleSigningKeys{endpoint: endpoint, client: &client}, nil
}

// isGoogleLoopbackURL permits plain HTTP for local provider fixtures.
func isGoogleLoopbackURL(endpoint *url.URL) bool {
	if endpoint.Scheme != "http" {
		return false
	}
	address, err := netip.ParseAddr(endpoint.Hostname())
	return endpoint.Hostname() == "localhost" || err == nil && address.IsLoopback()
}

// refuseGoogleKeyRedirect leaves redirect responses for the normal status check to reject.
func refuseGoogleKeyRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// load returns fresh keys or waits for the active refresh without holding a lock over I/O.
func (source *googleSigningKeys) load(ctx context.Context) (map[string]*rsa.PublicKey, error) {
	if source.client == nil {
		return source.keys, nil
	}
	source.mux.Lock()
	if time.Now().Before(source.expires) {
		keys := source.keys
		source.mux.Unlock()
		return keys, nil
	}
	if active := source.loading; active != nil {
		source.mux.Unlock()
		select {
		case <-active.done:
			return active.keys, active.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	active := &googleKeyLoad{done: make(chan struct{})}
	source.loading = active
	source.mux.Unlock()

	keys, lifetime, err := source.fetch(ctx)

	source.mux.Lock()
	if err == nil {
		source.keys = keys
		source.expires = time.Now().Add(lifetime)
	}
	active.keys, active.err = keys, err
	source.loading = nil
	close(active.done)
	source.mux.Unlock()
	return keys, err
}

// fetch reads a bounded key response from the configured endpoint without retaining response errors.
func (source *googleSigningKeys) fetch(ctx context.Context) (map[string]*rsa.PublicKey, time.Duration, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, source.endpoint, nil)
	if err != nil {
		return nil, 0, ErrProviderVerification
	}
	response, err := source.client.Do(request)
	if err != nil {
		if ctx.Err() != nil {
			return nil, 0, ctx.Err()
		}
		return nil, 0, ErrProviderVerification
	}
	defer response.Body.Close()
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices || response.ContentLength > googleKeyBytes {
		return nil, 0, ErrProviderVerification
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, googleKeyBytes+1))
	if err != nil || len(body) > googleKeyBytes {
		return nil, 0, ErrProviderVerification
	}
	var document struct{ Keys []GoogleJWK }
	if json.Unmarshal(body, &document) != nil {
		return nil, 0, ErrProviderVerification
	}
	keys, err := parseGoogleKeys(document.Keys)
	return keys, googleKeyLifetime(response.Header), err
}

// parseGoogleKeys selects usable, uniquely named RSA signature keys from the trusted set.
func parseGoogleKeys(set []GoogleJWK) (map[string]*rsa.PublicKey, error) {
	if len(set) == 0 || len(set) > 100 {
		return nil, ErrProviderVerification
	}
	keys := make(map[string]*rsa.PublicKey, len(set))
	for _, jwk := range set {
		if key := jwk.verificationKey(); key != nil {
			if _, exists := keys[jwk.KeyID]; exists {
				return nil, ErrProviderVerification
			}
			keys[jwk.KeyID] = key
		}
	}
	if len(keys) == 0 {
		return nil, ErrProviderVerification
	}
	return keys, nil
}

// verificationKey validates the key's declared purpose and RSA bounds before crypto use.
func (jwk GoogleJWK) verificationKey() *rsa.PublicKey {
	if jwk.KeyID == "" || jwk.KeyType != "RSA" ||
		(jwk.Use != "" && jwk.Use != "sig") || (jwk.Algorithm != "" && jwk.Algorithm != "RS256") ||
		(jwk.Operations != nil && (len(jwk.Operations) != 1 || jwk.Operations[0] != "verify")) {
		return nil
	}
	modulus, err := base64.RawURLEncoding.Strict().DecodeString(jwk.Modulus)
	if err != nil || len(modulus) < 256 || len(modulus) > 1024 {
		return nil
	}
	exponent, err := base64.RawURLEncoding.Strict().DecodeString(jwk.Exponent)
	if err != nil || len(exponent) == 0 || len(exponent) > 4 {
		return nil
	}
	e := 0
	for _, digit := range exponent {
		e = e<<8 | int(digit)
	}
	n := new(big.Int).SetBytes(modulus)
	if e < 3 || e > 1<<31-1 || e&1 == 0 || n.BitLen() < 2048 || n.Bit(0) == 0 {
		return nil
	}
	return &rsa.PublicKey{N: n, E: e}
}

// googleKeyLifetime takes the remaining server cache age with a one-day upper bound.
func googleKeyLifetime(header http.Header) time.Duration {
	maxAge := uint64(3600)
	for _, line := range header.Values("Cache-Control") {
		for _, directive := range strings.Split(line, ",") {
			key, value, _ := strings.Cut(strings.TrimSpace(directive), "=")
			switch strings.ToLower(key) {
			case "no-cache", "no-store":
				return 0
			case "max-age":
				if seconds, err := strconv.ParseUint(strings.Trim(value, `"`), 10, 64); err == nil {
					maxAge = min(seconds, 86_400)
				}
			}
		}
	}
	age, _ := strconv.ParseUint(header.Get("Age"), 10, 64)
	return time.Duration(maxAge-min(age, maxAge)) * time.Second
}
