package security

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
)

const envelope = "security:1:aes-256-gcm:"

// ErrEncryptedValue identifies a malformed or unauthenticated encrypted value.
var ErrEncryptedValue = errors.New("encrypted value could not be authenticated")

// Encryption protects reversible application secrets with a versioned AES-GCM format.
type Encryption struct {
	cipher cipher.AEAD
	key    [32]byte
}

// NewEncryption copies a 32-byte key into the cipher implementation.
func NewEncryption(key []byte) (*Encryption, error) {
	if len(key) != 32 {
		return nil, errors.New("application encryption requires a 32-byte key")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &Encryption{cipher: aead, key: [32]byte(key)}, nil
}

// GenerateKey creates a random secret in the portable db3 APP_KEY format.
func GenerateKey() (string, error) {
	var key [32]byte
	defer clear(key[:])
	if _, err := rand.Read(key[:]); err != nil {
		return "", errors.New("unable to generate an application encryption key")
	}
	return "base64:" + base64.StdEncoding.EncodeToString(key[:]), nil
}

// EncryptionFromKey validates a raw 32-byte UTF-8 key or the portable base64: format.
func EncryptionFromKey(input string) (*Encryption, error) {
	input = strings.TrimSpace(input)
	if encoded, ok := strings.CutPrefix(input, "base64:"); ok {
		bytes, err := base64.StdEncoding.Strict().DecodeString(encoded)
		if err != nil {
			return nil, errors.New("application encryption requires a 32-byte key")
		}
		defer clear(bytes)
		return NewEncryption(bytes)
	}
	bytes := []byte(input)
	defer clear(bytes)
	return NewEncryption(bytes)
}

// Derive returns purpose-specific bytes compatible with the TypeScript and Rust editions.
func (e *Encryption) Derive(purpose string, length int) ([]byte, error) {
	if strings.TrimSpace(purpose) == "" || length < 1 || length > 64 {
		return nil, errors.New("key derivation requires a purpose and 1 to 64 bytes")
	}
	return hkdf.Key(sha256.New, e.key[:], nil, "db3:"+purpose, length)
}

// Encrypt seals bytes with a fresh nonce and authenticates the caller's ownership context.
func (e *Encryption) Encrypt(plaintext, context []byte) (string, error) {
	nonce := make([]byte, e.cipher.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", errors.New("unable to generate an encryption nonce")
	}
	sealed := e.cipher.Seal(nil, nonce, plaintext, context)
	end := len(sealed) - e.cipher.Overhead()
	encode := base64.RawURLEncoding.EncodeToString
	return envelope + encode(nonce) + ":" + encode(sealed[end:]) + ":" + encode(sealed[:end]), nil
}

// Decrypt checks the version, integrity and ownership context before returning bytes.
func (e *Encryption) Decrypt(encoded string, context []byte) ([]byte, error) {
	payload, ok := strings.CutPrefix(encoded, envelope)
	if !ok {
		return nil, ErrEncryptedValue
	}
	parts := strings.SplitN(payload, ":", 4)
	if len(parts) != 3 {
		return nil, ErrEncryptedValue
	}
	decode := base64.RawURLEncoding.Strict().DecodeString
	nonce, nonceErr := decode(parts[0])
	tag, tagErr := decode(parts[1])
	body, bodyErr := decode(parts[2])
	if nonceErr != nil || tagErr != nil || bodyErr != nil ||
		len(nonce) != e.cipher.NonceSize() || len(tag) != e.cipher.Overhead() {
		return nil, ErrEncryptedValue
	}
	plaintext, err := e.cipher.Open(nil, nonce, append(body, tag...), context)
	if err != nil {
		return nil, ErrEncryptedValue
	}
	return plaintext, nil
}

// EncryptJSON serializes one application value and encrypts the JSON bytes.
func (e *Encryption) EncryptJSON(value any, context []byte) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", errors.New("secret could not be serialized as JSON")
	}
	defer clear(data)
	return e.Encrypt(data, context)
}

// DecryptJSON verifies the ownership context and unmarshals a secret into the destination.
func (e *Encryption) DecryptJSON(encoded string, context []byte, destination any) error {
	plaintext, err := e.Decrypt(encoded, context)
	if err != nil {
		return err
	}
	defer clear(plaintext)
	if err := json.Unmarshal(plaintext, destination); err != nil {
		return errors.New("encrypted value does not contain the expected JSON")
	}
	return nil
}
