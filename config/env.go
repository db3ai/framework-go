package config

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"

	"github.com/db3ai/framework-go/internal/ecmascript"
)

// Env reads an environment-like source on each access.
type Env struct {
	lookup func(string) (string, bool)
}

// NewEnv reads from the supplied application-owned values.
func NewEnv(values map[string]string) Env {
	return EnvFromSource(func(name string) (string, bool) {
		value, found := values[name]
		return value, found
	})
}

// EnvFromSource adapts a live setting lookup supplied by the application.
func EnvFromSource(lookup func(string) (string, bool)) Env {
	return Env{lookup: lookup}
}

// ProcessEnv explicitly reads the inherited process environment.
func ProcessEnv() Env {
	return EnvFromSource(os.LookupEnv)
}

// String returns a raw value, including a present empty string.
func (env Env) String(name string) (string, bool) {
	if env.lookup == nil {
		return "", false
	}
	return env.lookup(name)
}

// Required requires an existing, nonempty raw value and preserves its original whitespace.
func (env Env) Required(name string) (string, error) {
	value, found := env.String(name)
	if !found || value == "" {
		return "", envError(name, "is required")
	}
	return value, nil
}

// Boolean reads a case-insensitive form boolean and treats blank input as absent.
func (env Env) Boolean(name string) (bool, bool, error) {
	value := env.optional(name)
	switch strings.ToLower(value) {
	case "":
		return false, false, nil
	case "1", "true", "yes", "on":
		return true, true, nil
	case "0", "false", "no", "off":
		return false, true, nil
	default:
		return false, false, envError(name, "must be a boolean")
	}
}

// Number parses finite decimal, scientific and unsigned radix notation.
func (env Env) Number(name string) (float64, bool, error) {
	value := env.optional(name)
	if value == "" {
		return 0, false, nil
	}
	if number, valid := ecmascript.ParseNumber(value); valid {
		return number, true, nil
	}
	return 0, false, envError(name, "must be a finite number")
}

// IntegerNumber matches the TypeScript integer reader's double-precision representation.
func (env Env) IntegerNumber(name string) (float64, bool, error) {
	value, found, err := env.Number(name)
	if err != nil || !found {
		return 0, false, err
	}
	if math.Trunc(value) != value {
		return 0, false, envError(name, "must be an integer")
	}
	return value, true, nil
}

// Integer reads a signed 64-bit setting, preserving exact decimal integers.
func (env Env) Integer(name string) (int64, bool, error) {
	value := env.optional(name)
	if value == "" {
		return 0, false, nil
	}
	if exact, err := strconv.ParseInt(value, 10, 64); err == nil {
		return exact, true, nil
	}
	if number, valid := ecmascript.ParseNumber(value); valid && math.Trunc(number) == number && number >= -0x1p63 && number < 0x1p63 {
		return int64(number), true, nil
	}
	return 0, false, envError(name, "must be an integer in signed 64-bit range")
}

// Array splits comma-separated values and removes empty trimmed entries.
func (env Env) Array(name string) ([]string, bool) {
	value := env.optional(name)
	if value == "" {
		return nil, false
	}
	parts := strings.Split(value, ",")
	items := parts[:0]
	for _, part := range parts {
		if item := ecmascript.TrimSpace(part); item != "" {
			items = append(items, item)
		}
	}
	return items, true
}

// JSON parses a JSON value and preserves the presence of an explicit null.
func (env Env) JSON(name string) (any, bool, error) {
	value := env.optional(name)
	if value == "" {
		return nil, false, nil
	}
	var decoded any
	if json.Unmarshal([]byte(value), &decoded) != nil {
		return nil, false, envError(name, "must contain valid JSON")
	}
	return decoded, true, nil
}

// optional normalizes input for parsed values while String supplies the original data.
func (env Env) optional(name string) string {
	value, found := env.String(name)
	if !found {
		return ""
	}
	return ecmascript.TrimSpace(value)
}

// envError identifies the setting and the expected shape.
func envError(name, requirement string) error {
	return fmt.Errorf("environment variable %q %s", name, requirement)
}
