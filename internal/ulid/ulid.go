// Package ulid implements the canonical identities used by public references and records.
package ulid

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"math/big"
	"strings"
	"time"
)

const alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// LowerBound returns the first ULID at the supplied millisecond for an exclusive range query.
func LowerBound(milliseconds int64) (string, error) {
	if milliseconds < 0 || milliseconds > (1<<48)-1 {
		return "", errors.New("ULID timestamp must be between 0 and 281474976710655")
	}
	var timestamp [10]byte
	for index := len(timestamp) - 1; index >= 0; index-- {
		timestamp[index] = alphabet[milliseconds&31]
		milliseconds >>= 5
	}
	return string(timestamp[:]) + "0000000000000000", nil
}

// New returns a canonical ULID with a millisecond timestamp and 80 random bits.
func New() (string, error) {
	var timestamp [8]byte
	var raw [16]byte
	binary.BigEndian.PutUint64(timestamp[:], uint64(time.Now().UnixMilli()))
	copy(raw[:6], timestamp[2:])
	if _, err := rand.Read(raw[6:]); err != nil {
		return "", errors.New("unable to generate record identity")
	}
	number := new(big.Int).SetBytes(raw[:])
	var id [26]byte
	for index := len(id) - 1; index >= 0; index-- {
		id[index] = alphabet[number.Uint64()&31]
		number.Rsh(number, 5)
	}
	return string(id[:]), nil
}

// Valid checks the canonical alphabet and the upper bound for a 128-bit ULID.
func Valid(value string) bool {
	if len(value) != 26 || value[0] > '7' {
		return false
	}
	for index := range len(value) {
		if !strings.ContainsRune(alphabet, rune(value[index])) {
			return false
		}
	}
	return true
}

// ValidText checks the same identifier alphabet in either ASCII case.
func ValidText(value string) bool {
	if len(value) != 26 {
		return false
	}
	var upper [26]byte
	for index := range upper {
		character := value[index]
		if character >= 'a' && character <= 'z' {
			character -= 'a' - 'A'
		}
		upper[index] = character
	}
	return Valid(string(upper[:]))
}

// TimestampMillis decodes the immutable creation time of a canonical ULID.
func TimestampMillis(value string) (int64, bool) {
	if !Valid(value) {
		return 0, false
	}
	var milliseconds int64
	for index := range 10 {
		milliseconds = milliseconds<<5 | int64(strings.IndexByte(alphabet, value[index]))
	}
	return milliseconds, true
}
