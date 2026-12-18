package auth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base32"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
	"unicode"
)

var authenticatorBase32 = base32.StdEncoding.WithPadding(base32.NoPadding)

// newTOTPSecret generates the portable 160-bit authenticator secret.
func newTOTPSecret() (string, error) {
	var key [20]byte
	defer clear(key[:])
	if _, err := rand.Read(key[:]); err != nil {
		return "", err
	}
	return authenticatorBase32.EncodeToString(key[:]), nil
}

// totpCode generates the six-digit RFC 6238 SHA-1 code for a 30-second step.
func totpCode(key []byte, step int64) string {
	var counter [8]byte
	binary.BigEndian.PutUint64(counter[:], uint64(step))
	mac := hmac.New(sha1.New, key)
	_, _ = mac.Write(counter[:])
	digest := mac.Sum(nil)
	offset := int(digest[len(digest)-1] & 15)
	return fmt.Sprintf("%06d", (binary.BigEndian.Uint32(digest[offset:])&0x7fffffff)%1_000_000)
}

// TOTPCode calculates the six-digit authenticator code for a Base32 seed and 30-second step.
func TOTPCode(secret string, step int64) (string, error) {
	clean := strings.Map(func(value rune) rune {
		if unicode.IsSpace(value) || value == '=' || value == '-' {
			return -1
		}
		return unicode.ToUpper(value)
	}, secret)
	key, err := authenticatorBase32.DecodeString(clean)
	defer clear(key)
	if err != nil || len(key) == 0 || step < 0 {
		return "", errors.New("invalid authenticator seed or step")
	}
	return totpCode(key, step), nil
}

// matchTOTP accepts one step of clock drift and rejects previously used steps.
func matchTOTP(secret, submitted string, after int64, now time.Time) (int64, bool) {
	code := strings.Map(func(value rune) rune {
		if unicode.IsSpace(value) {
			return -1
		}
		return value
	}, submitted)
	if len(code) != 6 || strings.ContainsFunc(code, func(value rune) bool { return value < '0' || value > '9' }) {
		return 0, false
	}
	key, err := authenticatorBase32.DecodeString(secret)
	if err != nil || len(key) != 20 {
		return 0, false
	}
	defer clear(key)
	current := now.Unix() / 30
	for step := current - 1; step <= current+1; step++ {
		if step >= 0 && step > after && subtle.ConstantTimeCompare([]byte(code), []byte(totpCode(key, step))) == 1 {
			return step, true
		}
	}
	return 0, false
}

// totpURI supplies a scanner-ready address without exposing any other account data.
func totpURI(secret, issuer, account string) string {
	escape := func(value string) string { return strings.ReplaceAll(url.QueryEscape(value), "+", "%20") }
	return "otpauth://totp/" + escape(issuer+":"+account) + "?secret=" + secret + "&issuer=" + escape(issuer) + "&algorithm=SHA1&digits=6&period=30"
}

// recoveryCodes generates ten independent 80-bit codes and their persisted hashes.
func recoveryCodes() ([]string, []string, error) {
	codes, hashes := make([]string, 10), make([]string, 10)
	for index := range codes {
		var key [10]byte
		if _, err := rand.Read(key[:]); err != nil {
			return nil, nil, err
		}
		text := strings.ToLower(authenticatorBase32.EncodeToString(key[:]))
		clear(key[:])
		codes[index] = text[:4] + "-" + text[4:8] + "-" + text[8:12] + "-" + text[12:]
		hashes[index] = recoveryHash(codes[index])
	}
	return codes, hashes, nil
}

// recoveryHash normalizes both current and older printable recovery codes.
func recoveryHash(code string) string {
	clean := strings.Map(func(value rune) rune {
		if unicode.IsSpace(value) || value == '-' {
			return -1
		}
		return unicode.ToLower(value)
	}, code)
	return factorDigest(clean)
}

// factorDigest stores a one-way digest of a random recovery or challenge value.
func factorDigest(value string) string {
	bytes := sha256.Sum256([]byte(value))
	return hex.EncodeToString(bytes[:])
}
