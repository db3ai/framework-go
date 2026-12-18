package push

import (
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/security"
)

// contract is a synthetic browser and ciphertext shared with the other editions.
type contract struct {
	ApplicationKey    string
	PublicKey         string
	ZeroSeedPublicKey string
	Subject           string
	ProviderHost      string
	ReceiverPublic    string
	Auth              string
	SenderPrivate     string
	Salt              string
	Wire              string
	Message           Message
	TTL               int
	Urgency           string
}

// loadContract retrieves the versioned fixture from the conformance runner.
func loadContract(t *testing.T) contract {
	t.Helper()
	dir := os.Getenv("DB3_CONTRACTS_DIR")
	if dir == "" {
		t.Skip("set DB3_CONTRACTS_DIR to run shared Web Push cases")
	}
	bytes, err := os.ReadFile(filepath.Join(dir, "fixtures", "web-push-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture contract
	if err := json.Unmarshal(bytes, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

// fixtureBytes decodes one versioned, synthetic cryptographic value.
func fixtureBytes(t *testing.T, value string) []byte {
	t.Helper()
	bytes, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		t.Fatal(err)
	}
	return bytes
}

// TestWebPushCryptoContract matches the app identity, signed audience and encrypted record.
func TestWebPushCryptoContract(t *testing.T) {
	fixture := loadContract(t)
	encryption, err := security.EncryptionFromKey(fixture.ApplicationKey)
	if err != nil {
		t.Fatal(err)
	}
	seed, err := encryption.Derive("push.vapid", 32)
	if err != nil {
		t.Fatal(err)
	}
	key, err := keyFromSeed(seed)
	if err != nil || key.public != fixture.PublicKey {
		t.Fatalf("VAPID identity = %s, %v", key.public, err)
	}
	retry, err := keyFromSeed(make([]byte, 32))
	if err != nil || retry.public != fixture.ZeroSeedPublicKey {
		t.Fatalf("retried VAPID identity = %s, %v", retry.public, err)
	}
	const now = 1700000000
	audience := "https://" + fixture.ProviderHost
	header, err := key.authorization(audience, fixture.Subject, time.Unix(now, 0))
	if err != nil {
		t.Fatal(err)
	}
	token, public, cut := strings.Cut(strings.TrimPrefix(header, "vapid t="), ", k=")
	parts := strings.Split(token, ".")
	if !cut || public != fixture.PublicKey || len(parts) != 3 {
		t.Fatalf("invalid VAPID authorization: %s", header)
	}
	var claims map[string]any
	if err := json.Unmarshal(fixtureBytes(t, parts[1]), &claims); err != nil ||
		claims["aud"] != audience || claims["sub"] != fixture.Subject || claims["exp"] != float64(now+43200) {
		t.Fatalf("claims = %v, %v", claims, err)
	}
	verifier, err := ecdsa.ParseUncompressedPublicKey(elliptic.P256(), fixtureBytes(t, public))
	if err != nil {
		t.Fatal(err)
	}
	signature := fixtureBytes(t, parts[2])
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if len(signature) != 64 || !ecdsa.Verify(verifier, digest[:], new(big.Int).SetBytes(signature[:32]),
		new(big.Int).SetBytes(signature[32:])) {
		t.Fatal("VAPID signature did not verify")
	}
	receiver, err := ecdh.P256().NewPublicKey(fixtureBytes(t, fixture.ReceiverPublic))
	if err != nil {
		t.Fatal(err)
	}
	sender, err := ecdh.P256().NewPrivateKey(fixtureBytes(t, fixture.SenderPrivate))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(fixture.Message)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := sealPayload(payload, receiver, fixtureBytes(t, fixture.Auth), sender, [16]byte(fixtureBytes(t, fixture.Salt)))
	if err != nil || encode(wire) != fixture.Wire {
		t.Fatalf("Web Push record differs from the portable vector: %v", err)
	}
}
