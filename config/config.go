// Package config supplies an application-owned configuration repository and environment readers.
package config

import (
	"errors"
	"strings"
)

// Values stores directly owned settings and nested objects.
type Values = map[string]any

// Config holds the settings that the application composed at startup.
// The application treats the supplied values as read-only after construction.
type Config struct {
	values Values
}

// New exposes the supplied configuration without converting its values.
func New(values Values) Config {
	return Config{values: values}
}

// All returns the application-owned map and represents an empty configuration as an object.
func (configuration Config) All() Values {
	if configuration.values == nil {
		return Values{}
	}
	return configuration.values
}

// Lookup traverses nested maps and distinguishes an explicit nil from a missing path.
func (configuration Config) Lookup(path string) (any, bool, error) {
	parts := strings.Split(path, ".")
	for _, part := range parts {
		if part == "" {
			return nil, false, errors.New("configuration path contains an empty segment")
		}
	}
	var current any = configuration.values
	for _, part := range parts {
		object, ok := current.(Values)
		if !ok {
			return nil, false, nil
		}
		current, ok = object[part]
		if !ok {
			return nil, false, nil
		}
	}
	return current, true, nil
}

// Get applies a fallback only when the requested path is absent.
func (configuration Config) Get(path string, fallback any) (any, error) {
	value, found, err := configuration.Lookup(path)
	if err != nil {
		return nil, err
	}
	if !found {
		return fallback, nil
	}
	return value, nil
}

// Has reports whether the object contains the requested path, including a stored nil.
func (configuration Config) Has(path string) (bool, error) {
	_, found, err := configuration.Lookup(path)
	return found, err
}
