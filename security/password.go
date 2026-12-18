// Package security implements application-owned credential and encryption services.
package security

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"golang.org/x/crypto/scrypt"
)

// PasswordHash hashes new credentials and verifies credentials read from storage.
type PasswordHash interface {
	Hash(ctx context.Context, plaintext string) (string, error)
	Verify(ctx context.Context, plaintext, encoded string) (bool, error)
}

// ScryptPasswordHash uses the versioned wire format used by db3 application records.
// The zero value uses the framework defaults.
type ScryptPasswordHash struct{}

var passwordSlots = make(chan struct{}, 2)

// Hash creates a salted db3 scrypt credential without retaining the plaintext.
func (ScryptPasswordHash) Hash(ctx context.Context, plaintext string) (string, error) {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return "", errors.New("unable to generate a password salt")
	}
	saltText := hex.EncodeToString(salt)
	digest, err := derive(ctx, plaintext, saltText, 16384, 8, 1, 64)
	if err != nil {
		return "", err
	}
	defer clear(digest)
	return fmt.Sprintf("scrypt$1$16384$8$1$64$%s$%x", saltText, digest), nil
}

// Verify checks a password while rejecting invalid or over-budget stored credentials.
func (ScryptPasswordHash) Verify(ctx context.Context, plaintext, encoded string) (bool, error) {
	if len(encoded) > 4096 {
		return false, nil
	}
	parts := strings.Split(encoded, "$")
	if len(parts) != 8 || parts[0] != "scrypt" || parts[1] != "1" {
		return false, nil
	}
	n, nErr := strconv.ParseUint(parts[2], 10, 32)
	r, rErr := strconv.ParseUint(parts[3], 10, 32)
	p, pErr := strconv.ParseUint(parts[4], 10, 32)
	length, lengthErr := strconv.ParseUint(parts[5], 10, 32)
	if nErr != nil || rErr != nil || pErr != nil || lengthErr != nil ||
		n < 2 || n&(n-1) != 0 || r < 1 || p < 1 || length < 1 || length > 1024 ||
		r > (64<<20)/128/(n+p+2) || p > (16<<20)/n/r ||
		len(parts[6]) == 0 || len(parts[6]) > 1024 || len(parts[7]) != int(length)*2 {
		return false, nil
	}
	if _, err := hex.DecodeString(parts[6]); err != nil {
		return false, nil
	}
	expected, err := hex.DecodeString(parts[7])
	if err != nil {
		return false, nil
	}
	defer clear(expected)
	actual, err := derive(ctx, plaintext, parts[6], int(n), int(r), int(p), int(length))
	if err != nil {
		return false, err
	}
	defer clear(actual)
	return subtle.ConstantTimeCompare(actual, expected) == 1, nil
}

// derive holds a process-wide permit for all running derivations, including after
// cancellation, so a large number of requests cannot multiply active scrypt work.
func derive(ctx context.Context, plaintext, salt string, n, r, p, length int) ([]byte, error) {
	select {
	case passwordSlots <- struct{}{}:
		defer func() { <-passwordSlots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	password := []byte(plaintext)
	defer clear(password)
	// The salt used for key derivation is the hexadecimal text used by Node.
	digest, err := scrypt.Key(password, []byte(salt), n, r, p, length)
	if err != nil {
		return nil, errors.New("unable to derive password credential")
	}
	if err := ctx.Err(); err != nil {
		clear(digest)
		return nil, err
	}
	return digest, nil
}
