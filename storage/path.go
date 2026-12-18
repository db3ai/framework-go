package storage

import (
	"io/fs"
	"slices"
	"strings"
	"unicode/utf8"
)

// NormalizePath resolves a portable disk-relative key before the provider sees it.
// An explicit directory root resolves to the empty prefix.
func NormalizePath(value string, directory bool) (string, error) {
	if !utf8.ValidString(value) || strings.ContainsRune(value, 0) {
		return "", fs.ErrInvalid
	}
	value = strings.ReplaceAll(value, "\\", "/")
	if strings.HasPrefix(value, "/") {
		return "", fs.ErrInvalid
	}
	var parts []string
	for part := range strings.SplitSeq(value, "/") {
		switch part {
		case "", ".":
			continue
		case "..":
			if len(parts) == 0 {
				return "", fs.ErrInvalid
			}
			parts = parts[:len(parts)-1]
		default:
			if !portableSegment(part) {
				return "", fs.ErrInvalid
			}
			parts = append(parts, part)
		}
	}
	if len(parts) == 0 && !(directory && (value == "" || value == "." || strings.HasSuffix(value, "/"))) {
		return "", fs.ErrInvalid
	}
	key := strings.Join(parts, "/")
	if strings.IndexFunc(key, rejectedStorageRune) >= 0 {
		return "", fs.ErrInvalid
	}
	return key, nil
}

// portableSegment rejects names that are ambiguous or unavailable across the supported disks.
func portableSegment(part string) bool {
	if strings.ContainsAny(part, `<>:"|?*`) || strings.HasSuffix(part, ".") || strings.HasSuffix(part, " ") ||
		strings.IndexFunc(part, asciiControl) >= 0 {
		return false
	}
	base, _, _ := strings.Cut(part, ".")
	base = strings.Map(func(value rune) rune {
		if 'A' <= value && value <= 'Z' {
			return value + ('a' - 'A')
		}
		return value
	}, base)
	switch base {
	case "con", "prn", "aux", "nul", "conin$", "conout$":
		return false
	}
	if strings.HasPrefix(base, "com") || strings.HasPrefix(base, "lpt") {
		return !slices.Contains([]string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "¹", "²", "³"}, base[3:])
	}
	return true
}

// asciiControl checks controls rejected before the adapter resolves path aliases.
func asciiControl(value rune) bool {
	return value < 32 || value == 127
}

// rejectedStorageRune implements the pinned storage adapter's Unicode Other category check.
func rejectedStorageRune(value rune) bool {
	if value < 128 {
		return asciiControl(value)
	}
	_, rejected := slices.BinarySearchFunc(nonportableRuneRanges[:], value, func(interval [2]rune, target rune) int {
		switch {
		case target < interval[0]:
			return 1
		case target > interval[1]:
			return -1
		default:
			return 0
		}
	})
	return rejected
}
