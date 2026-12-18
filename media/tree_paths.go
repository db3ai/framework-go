package media

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// placementSegments normalizes a browser path and checks the entire request before mutation.
func placementSegments(path string) ([]string, error) {
	if !utf8.ValidString(path) || strings.ContainsAny(path, `\`) || strings.IndexFunc(path, unicode.IsControl) >= 0 {
		return nil, ErrInvalidPlacement
	}
	parts := strings.FieldsFunc(strings.TrimFunc(path, uploadNameSpace), func(char rune) bool { return char == '/' })
	for index, part := range parts {
		part = strings.TrimFunc(part, uploadNameSpace)
		if !validMediaName(part) || trimPlacementUnits(part, 255) != part {
			return nil, ErrInvalidPlacement
		}
		parts[index] = part
	}
	if !validPlacementLength("/" + strings.Join(parts, "/")) {
		return nil, ErrInvalidPlacement
	}
	return parts, nil
}

// placementName normalizes the optional display name without using it as a storage key.
func placementName(name, fallback string) (string, error) {
	if !utf8.ValidString(name) || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return "", ErrInvalidPlacement
	}
	name = strings.Join(strings.FieldsFunc(name, uploadNameSpace), " ")
	if name == "" {
		name = strings.Join(strings.FieldsFunc(fallback, uploadNameSpace), " ")
	}
	var display strings.Builder
	separator := false
	for _, char := range name {
		if char == '/' || char == '\\' {
			if !separator {
				display.WriteByte('-')
			}
			separator = true
			continue
		}
		separator = false
		display.WriteRune(char)
	}
	name = display.String()
	if !validMediaName(name) || trimPlacementUnits(name, 255) != name {
		return "", ErrInvalidPlacement
	}
	return name, nil
}

// numberedPlacementName keeps the first spelling and inserts later numbers before the extension.
func numberedPlacementName(name string, number int) (string, error) {
	if number == 1 {
		return name, nil
	}
	var extension string
	if index := strings.LastIndexByte(name, '.'); index > 0 {
		name, extension = name[:index], name[index:]
	}
	suffix := "-" + strconv.Itoa(number)
	room := 255 - placementUnits(extension) - len(suffix)
	stem := trimPlacementUnits(name, room)
	if stem == "" {
		return "", ErrInvalidPlacement
	}
	return stem + suffix + extension, nil
}

// validPlacementLength enforces the reference path's text-length limit.
func validPlacementLength(path string) bool { return placementUnits(path) <= 2048 }

// placementUnits counts the UTF-16 units used by the reference validation.
func placementUnits(value string) int {
	units := 0
	for _, char := range value {
		units++
		if char > 0xffff {
			units++
		}
	}
	return units
}

// trimPlacementUnits cuts a display stem at a complete Unicode character.
func trimPlacementUnits(value string, limit int) string {
	for index, char := range value {
		limit--
		if char > 0xffff {
			limit--
		}
		if limit < 0 {
			return value[:index]
		}
	}
	return value
}

// validItemMeta accepts omitted metadata, JSON null or an app-owned object.
func validItemMeta(value json.RawMessage) bool {
	value = bytes.TrimSpace(value)
	return len(value) == 0 || bytes.Equal(value, []byte("null")) || value[0] == '{' && json.Valid(value)
}
