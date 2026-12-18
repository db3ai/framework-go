// Package uuid contains the framework's textual UUID format and generation rules.
package uuid

import (
	"crypto/rand"
	"fmt"
	"regexp"
)

var textPattern = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// ValidText reports whether text uses the framework's supported UUID versions and variant.
func ValidText(text string) bool { return textPattern.MatchString(text) }

// NewV4 returns a lowercase version 4 UUID backed by the system random source.
func NewV4() string {
	var bytes [16]byte
	rand.Read(bytes[:])
	bytes[6] = bytes[6]&0x0f | 0x40
	bytes[8] = bytes[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", bytes[:4], bytes[4:6], bytes[6:8], bytes[8:10], bytes[10:])
}
