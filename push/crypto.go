package push

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const maxPayloadBytes = 3993

var encode = base64.RawURLEncoding.EncodeToString

// signingKey owns the app's stable VAPID identity and its encoded browser key.
type signingKey struct {
	private *ecdsa.PrivateKey
	public  string
}

// keyFromSeed applies the same rare invalid-scalar retry as the TypeScript framework.
func keyFromSeed(seed []byte) (signingKey, error) {
	private, err := ecdsa.ParseRawPrivateKey(elliptic.P256(), seed)
	for round := 0; err != nil; round++ {
		scalar, deriveErr := hkdf.Key(sha256.New, seed, nil, fmt.Sprintf("db3 vapid retry %d", round), 32)
		if deriveErr != nil {
			return signingKey{}, deriveErr
		}
		private, err = ecdsa.ParseRawPrivateKey(elliptic.P256(), scalar)
		clear(scalar)
	}
	public, err := private.PublicKey.Bytes()
	if err != nil {
		return signingKey{}, err
	}
	return signingKey{private: private, public: encode(public)}, nil
}

// authorization signs a twelve-hour VAPID assertion for the exact push-service origin.
func (key signingKey) authorization(audience, subject string, at time.Time) (string, error) {
	claims, err := json.Marshal(struct {
		Audience string `json:"aud"`
		Expiry   int64  `json:"exp"`
		Subject  string `json:"sub"`
	}{audience, at.Add(12 * time.Hour).Unix(), subject})
	if err != nil {
		return "", err
	}
	unsigned := encode([]byte(`{"typ":"JWT","alg":"ES256"}`)) + "." + encode(claims)
	digest := sha256.Sum256([]byte(unsigned))
	r, s, err := ecdsa.Sign(rand.Reader, key.private, digest[:])
	if err != nil {
		return "", err
	}
	var signature [64]byte
	r.FillBytes(signature[:32])
	s.FillBytes(signature[32:])
	return "vapid t=" + unsigned + "." + encode(signature[:]) + ", k=" + key.public, nil
}

// encryptPayload uses a fresh sender key and salt for each device and delivery.
func encryptPayload(payload []byte, receiver *ecdh.PublicKey, auth []byte) ([]byte, error) {
	sender, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	var salt [16]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return nil, err
	}
	return sealPayload(payload, receiver, auth, sender, salt)
}

// sealPayload encodes one final RFC 8291 aes128gcm record with no additional padding.
func sealPayload(payload []byte, receiver *ecdh.PublicKey, auth []byte, sender *ecdh.PrivateKey, salt [16]byte) ([]byte, error) {
	if len(payload) > maxPayloadBytes || len(auth) != 16 {
		return nil, errors.New("invalid web push payload or device authentication secret")
	}
	public := sender.PublicKey().Bytes()
	shared, err := sender.ECDH(receiver)
	if err != nil {
		return nil, err
	}
	defer clear(shared)
	info := append([]byte("WebPush: info\x00"), receiver.Bytes()...)
	info = append(info, public...)
	inputKey, err := hkdf.Key(sha256.New, shared, auth, string(info), 32)
	if err != nil {
		return nil, err
	}
	defer clear(inputKey)
	contentKey, err := hkdf.Key(sha256.New, inputKey, salt[:], "Content-Encoding: aes128gcm\x00", 16)
	if err != nil {
		return nil, err
	}
	defer clear(contentKey)
	nonce, err := hkdf.Key(sha256.New, inputKey, salt[:], "Content-Encoding: nonce\x00", 12)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(contentKey)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	header := make([]byte, 21, 21+len(public)+len(payload)+1+aead.Overhead())
	copy(header, salt[:])
	binary.BigEndian.PutUint32(header[16:], 4096)
	header[20] = byte(len(public))
	header = append(header, public...)
	record := append(append(make([]byte, 0, len(payload)+1), payload...), 2)
	defer clear(record)
	return aead.Seal(header, nonce, record, nil), nil
}
