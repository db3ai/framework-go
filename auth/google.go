package auth

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

// GoogleProvider is the stable namespace for a verified Google account subject.
const GoogleProvider = "google"

const googleCredentialLimit = 16_384

// GoogleOptions configures proof verification independently of accounts and session policy.
type GoogleOptions struct {
	// ClientIDs lists trusted audiences. The first ID is the browser client when an app needs one.
	ClientIDs []string
	// HostedDomain optionally restricts authentication to a signed Google Workspace domain.
	HostedDomain string
	// JWKSURL overrides Google's public key endpoint with a trusted HTTPS or loopback URL.
	JWKSURL string
	// StaticKeys supplies trusted public keys for offline verification. A nil slice fetches the key set.
	StaticKeys []GoogleJWK
	// HTTPClient optionally supplies a transport, for example with fixture root certificates.
	HTTPClient *http.Client
	// ClockSkew defaults to one minute. An explicit zero requires an unexpired token.
	ClockSkew *time.Duration
	// Now supplies the token clock. A nil function reads wall time.
	Now func() time.Time
}

// GoogleAuthProvider verifies RS256 identity proofs using a bounded shared key cache.
type GoogleAuthProvider struct {
	primaryClient string
	clientIDs     map[string]struct{}
	hostedDomain  string
	clockSkew     time.Duration
	now           func() time.Time
	keys          *googleSigningKeys
}

// NewGoogleAuthProvider validates Google options and prepares a proof-only provider.
func NewGoogleAuthProvider(options GoogleOptions) (*GoogleAuthProvider, error) {
	provider := &GoogleAuthProvider{
		clientIDs:    make(map[string]struct{}, len(options.ClientIDs)),
		hostedDomain: strings.TrimSpace(options.HostedDomain),
		clockSkew:    time.Minute,
		now:          time.Now,
	}
	for _, id := range options.ClientIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if provider.primaryClient == "" {
			provider.primaryClient = id
		}
		provider.clientIDs[id] = struct{}{}
	}
	if provider.primaryClient == "" {
		return nil, errors.New("Google sign-in requires at least one client ID")
	}
	if options.ClockSkew != nil {
		provider.clockSkew = *options.ClockSkew
	}
	if provider.clockSkew < 0 || provider.clockSkew > 5*time.Minute {
		return nil, errors.New("Google sign-in clock skew must be between zero and five minutes")
	}
	if options.Now != nil {
		provider.now = options.Now
	}
	keys, err := newGoogleSigningKeys(options)
	if err != nil {
		return nil, err
	}
	provider.keys = keys
	return provider, nil
}

// Provider returns the Google namespace registered with Auth.
func (*GoogleAuthProvider) Provider() string { return GoogleProvider }

// ClientID returns the primary configured public client ID for a browser.
func (provider *GoogleAuthProvider) ClientID() string { return provider.primaryClient }

// Verify accepts a Google Identity Services credential or explicit ID token.
// Optional CSRF values must be supplied together. The host reads the cookie and checks request origin.
func (provider *GoogleAuthProvider) Verify(ctx context.Context, input json.RawMessage) (*ProviderProfile, error) {
	var proof map[string]any
	if len(input) > 32*1024 || json.Unmarshal(input, &proof) != nil || !googleCSRFMatches(proof) {
		return nil, nil
	}
	token := proof["credential"]
	if token == nil {
		token = proof["idToken"]
	}
	credential, ok := token.(string)
	if !ok || len(credential) > googleCredentialLimit || strings.ContainsAny(credential, "\r\n") {
		return nil, nil
	}
	headerPart, bodyAndSignature, found := strings.Cut(credential, ".")
	if !found {
		return nil, nil
	}
	bodyPart, signaturePart, found := strings.Cut(bodyAndSignature, ".")
	if !found {
		return nil, nil
	}
	header := decodeGoogleJWTPart(headerPart)
	kid, _ := header["kid"].(string)
	_, critical := header["crit"]
	if header["alg"] != "RS256" || kid == "" || critical {
		return nil, nil
	}
	claims := decodeGoogleJWTPart(bodyPart)
	now := provider.now()
	if !provider.claimsAreValid(claims, now) {
		return nil, nil
	}
	signature, err := base64.RawURLEncoding.Strict().DecodeString(signaturePart)
	if err != nil || len(signature) < 256 || len(signature) > 1024 {
		return nil, nil
	}
	keys, err := provider.keys.load(ctx)
	if err != nil {
		return nil, err
	}
	key := keys[kid]
	digest := sha256.Sum256([]byte(headerPart + "." + bodyPart))
	if key == nil || rsa.VerifyPKCS1v15(key, crypto.SHA256, digest[:], signature) != nil {
		return nil, nil
	}
	if expected, supplied := proof["expectedNonce"]; supplied {
		claimNonce, _ := claims["nonce"].(string)
		if nonce, ok := expected.(string); !ok || nonce == "" || claimNonce != nonce {
			return nil, nil
		}
	}
	return googleProfile(claims, now), nil
}

// claimsAreValid requires an exact issuer, trusted audience and authorized party, expiry and optional domain.
func (provider *GoogleAuthProvider) claimsAreValid(claims map[string]any, now time.Time) bool {
	subject, _ := claims["sub"].(string)
	if subject == "" || len(subject) > 255 {
		return false
	}
	if claims["iss"] != "accounts.google.com" && claims["iss"] != "https://accounts.google.com" {
		return false
	}
	if !provider.acceptsAudience(claims["aud"]) {
		return false
	}
	if authorized, supplied := claims["azp"]; supplied && !provider.trustsClient(authorized) {
		return false
	}
	expires, valid := googleInteger(claims["exp"])
	if !valid || expires <= 0 || expires < now.Unix()-int64(provider.clockSkew/time.Second) {
		return false
	}
	return provider.hostedDomain == "" || provider.hostedDomain == googleText(claims["hd"])
}

// acceptsAudience verifies a single client ID or an array containing only trusted client IDs.
func (provider *GoogleAuthProvider) acceptsAudience(audience any) bool {
	if values, ok := audience.([]any); ok {
		if len(values) == 0 {
			return false
		}
		for _, client := range values {
			if !provider.trustsClient(client) {
				return false
			}
		}
		return true
	}
	return provider.trustsClient(audience)
}

// trustsClient matches a claim against the exact configured client identifiers.
func (provider *GoogleAuthProvider) trustsClient(claim any) bool {
	id, _ := claim.(string)
	_, ok := provider.clientIDs[id]
	return ok
}

// googleCSRFMatches compares the host's double-submit values when present.
func googleCSRFMatches(proof map[string]any) bool {
	body := proof["g_csrf_token"]
	if body == nil {
		body = proof["csrfToken"]
	}
	cookie := proof["csrfCookie"]
	if body == nil && cookie == nil {
		return true
	}
	bodyValue, bodyOK := body.(string)
	cookieValue, cookieOK := cookie.(string)
	return bodyOK && cookieOK && bodyValue != "" && subtle.ConstantTimeCompare([]byte(bodyValue), []byte(cookieValue)) == 1
}

// decodeGoogleJWTPart reads one object without coercing string or numeric claims.
func decodeGoogleJWTPart(encoded string) map[string]any {
	bytes, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil {
		return nil
	}
	decoder := json.NewDecoder(strings.NewReader(string(bytes)))
	decoder.UseNumber()
	var value map[string]any
	if decoder.Decode(&value) != nil || decoder.Decode(new(any)) != io.EOF {
		return nil
	}
	return value
}

// googleInteger reads the integral Unix time representation used by Google tokens.
func googleInteger(value any) (int64, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	result, err := number.Int64()
	return result, err == nil
}

// googleText trims optional display text without interpreting other JSON types.
func googleText(value any) string {
	text, _ := value.(string)
	return strings.TrimSpace(text)
}

// googleProfile projects signed claims and distinguishes authoritative Google email addresses.
func googleProfile(claims map[string]any, now time.Time) *ProviderProfile {
	email := strings.ToLower(googleText(claims["email"]))
	domain := googleText(claims["hd"])
	verified := claims["email_verified"] == true || claims["email_verified"] == "true"
	profile := &ProviderProfile{
		Subject:   claims["sub"].(string),
		Email:     email,
		Name:      googleText(claims["name"]),
		AvatarURL: googleText(claims["picture"]),
		Label:     "Google",
		Profile:   map[string]any{"emailVerified": verified},
	}
	for name, value := range map[string]string{
		"hostedDomain": domain,
		"givenName":    googleText(claims["given_name"]),
		"familyName":   googleText(claims["family_name"]),
		"locale":       googleText(claims["locale"]),
	} {
		profile.Profile[name] = nil
		if value != "" {
			profile.Profile[name] = value
		}
	}
	if email != "" {
		profile.Label += ": " + email
	}
	if verified && email != "" && (strings.HasSuffix(email, "@gmail.com") || domain != "") {
		issued := now.UTC()
		if timestamp, ok := googleInteger(claims["iat"]); ok && timestamp > 0 && timestamp <= now.Unix()+300 {
			issued = time.Unix(timestamp, 0).UTC()
		}
		profile.EmailVerifiedAt = &issued
	}
	return profile
}
