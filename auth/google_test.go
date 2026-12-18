package auth

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// googleFixture creates one synthetic identity and a disposable signing key.
func googleFixture(t *testing.T, id string) (*rsa.PrivateKey, GoogleJWK, map[string]any) {
	t.Helper()
	private, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	return private, GoogleJWK{
		KeyID: id, KeyType: "RSA", Use: "sig", Algorithm: "RS256",
		Modulus:  base64.RawURLEncoding.EncodeToString(private.N.Bytes()),
		Exponent: base64.RawURLEncoding.EncodeToString(big.NewInt(int64(private.E)).Bytes()),
	}, map[string]any{
		"iss": "https://accounts.google.com", "aud": "notes-fixture-client", "sub": "synthetic-subject",
		"iat": now, "exp": now + 300, "email": "Owner@gmail.com", "email_verified": true, "given_name": "Owner",
	}
}

// googleProof signs a local fixture and optionally includes browser-owned CSRF input.
func googleProof(t *testing.T, private *rsa.PrivateKey, id string, claims map[string]any, csrf map[string]any) json.RawMessage {
	t.Helper()
	header, err := json.Marshal(map[string]string{"alg": "RS256", "kid": id})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	content := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(payload)
	digest := sha256.Sum256([]byte(content))
	signature, err := rsa.SignPKCS1v15(rand.Reader, private, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	proof := map[string]any{"credential": content + "." + base64.RawURLEncoding.EncodeToString(signature)}
	maps.Copy(proof, csrf)
	encoded, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

// TestGoogleProviderProfile checks actual proof, optional CSRF, and email authority.
func TestGoogleProviderProfile(t *testing.T) {
	private, jwk, claims := googleFixture(t, "configured")
	provider, err := NewGoogleAuthProvider(GoogleOptions{ClientIDs: []string{"notes-fixture-client"}, StaticKeys: []GoogleJWK{jwk}})
	if err != nil {
		t.Fatal(err)
	}
	proof := googleProof(t, private, jwk.KeyID, claims, map[string]any{"g_csrf_token": "test-csrf", "csrfCookie": "test-csrf"})
	profile, err := provider.Verify(t.Context(), proof)
	if err != nil || profile == nil || profile.Email != "owner@gmail.com" || profile.Subject != "synthetic-subject" ||
		profile.EmailVerifiedAt == nil || profile.EmailVerifiedAt.Unix() != claims["iat"] || profile.Profile["givenName"] != "Owner" {
		t.Fatalf("valid Google proof was not correctly projected: %v", err)
	}
	claims["email"] = "owner@example.test"
	profile, err = provider.Verify(t.Context(), googleProof(t, private, jwk.KeyID, claims, nil))
	if err != nil || profile == nil || profile.EmailVerifiedAt != nil {
		t.Fatal("a third-party email must not be treated as authoritative")
	}
	proof = googleProof(t, private, jwk.KeyID, claims, map[string]any{"csrfToken": "first", "csrfCookie": "second"})
	if profile, err := provider.Verify(t.Context(), proof); profile != nil || err != nil {
		t.Fatal("mismatched CSRF proof must be refused")
	}
	wrongKey, _, _ := googleFixture(t, jwk.KeyID)
	proof = googleProof(t, wrongKey, jwk.KeyID, claims, nil)
	if profile, err := provider.Verify(t.Context(), proof); profile != nil || err != nil {
		t.Fatal("identity proof requires an actual trusted signature")
	}
}

// TestGoogleSigningKeyCache exercises shared lookups, rotation and the remote response limits.
func TestGoogleSigningKeyCache(t *testing.T) {
	first, firstJWK, claims := googleFixture(t, "first")
	second, secondJWK, _ := googleFixture(t, "second")
	var requests, forwarded, action atomic.Uint32
	keys := httptest.NewServer(http.HandlerFunc(func(reply http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/redirect-target" {
			forwarded.Add(1)
			return
		}
		requests.Add(1)
		key := firstJWK
		reply.Header().Set("Cache-Control", "public,max-age=3600")
		switch action.Load() {
		case 1:
			reply.Header().Set("Cache-Control", "no-store")
		case 2:
			key = secondJWK
		case 3:
			http.Redirect(reply, request, "/redirect-target", http.StatusTemporaryRedirect)
			return
		case 4:
			_, _ = reply.Write([]byte(strings.Repeat("x", googleKeyBytes+1)))
			return
		}
		_ = json.NewEncoder(reply).Encode(map[string][]GoogleJWK{"keys": {key}})
	}))
	defer keys.Close()
	options := GoogleOptions{ClientIDs: []string{"notes-fixture-client"}, JWKSURL: keys.URL}
	provider, err := NewGoogleAuthProvider(options)
	if err != nil {
		t.Fatal(err)
	}
	proof := googleProof(t, first, firstJWK.KeyID, claims, nil)
	var verified sync.WaitGroup
	for range 8 {
		verified.Go(func() {
			if profile, err := provider.Verify(t.Context(), proof); profile == nil || err != nil {
				t.Errorf("verification failed with the cached keys: %v", err)
			}
		})
	}
	verified.Wait()
	if requests.Load() != 1 {
		t.Fatalf("concurrent proofs fetched the public keys %d times", requests.Load())
	}
	action.Store(1)
	rotating, err := NewGoogleAuthProvider(options)
	if err != nil {
		t.Fatal(err)
	}
	if profile, err := rotating.Verify(t.Context(), proof); profile == nil || err != nil {
		t.Fatalf("the original key was not verified: %v", err)
	}
	action.Store(2)
	if profile, err := rotating.Verify(t.Context(), googleProof(t, second, secondJWK.KeyID, claims, nil)); profile == nil || err != nil {
		t.Fatalf("the rotated key was not verified: %v", err)
	}
	for _, rejected := range []uint32{3, 4} {
		action.Store(rejected)
		provider, err := NewGoogleAuthProvider(options)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := provider.Verify(t.Context(), proof); !errors.Is(err, ErrProviderVerification) {
			t.Fatalf("an unsafe key response should fail verification: %v", err)
		}
	}
	if forwarded.Load() != 0 {
		t.Fatal("a signing key request followed a redirect")
	}
}
