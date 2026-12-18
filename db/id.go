package db

import "github.com/db3ai/framework-go/internal/ulid"

// NewID returns a canonical ULID with a millisecond timestamp and 80 random bits.
func NewID() (string, error) { return ulid.New() }

// ValidID checks the canonical alphabet and the upper bound for a 128-bit ULID.
func ValidID(value string) bool { return ulid.Valid(value) }
