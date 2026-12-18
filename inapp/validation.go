package inapp

import (
	"maps"
	"net/url"
	"regexp"
	"strings"
	"unicode"
)

var scopeType = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.-]{0,79}$`)
var messageType = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,120}$`)
var labelKey = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{0,39}$`)
var position = regexp.MustCompile(`^[0-9A-HJKMNP-TV-Z]{26}$`)

// validScope distinguishes an account from an application-owned scope identifier.
func validScope(scope Scope) bool {
	if scope.Type == "account" {
		return scope.ID == ""
	}
	return scopeType.MatchString(scope.Type) && identifier(scope.ID)
}

// validSend checks the occurrence identity before transaction work begins.
func validSend(input SendOptions) bool {
	return validScope(input.Scope) && messageType.MatchString(input.Type) && utf16Length(input.Key) <= 255 &&
		(input.Subject == "" || identifier(input.Subject))
}

// recipients validates the bounded batch and preserves its first input order.
func recipients(input []string) ([]string, error) {
	if len(input) > 100 {
		return nil, ErrInvalid
	}
	list := make([]string, 0, len(input))
	seen := make(map[string]bool, len(input))
	for _, id := range input {
		if !identifier(id) {
			return nil, ErrInvalid
		}
		if !seen[id] {
			list = append(list, id)
			seen[id] = true
		}
	}
	return list, nil
}

// normalizeMessage copies and validates the app-authored content without interpreting markup.
func normalizeMessage(message Message) (Message, error) {
	message.Title = strings.TrimSpace(message.Title)
	message.Body = strings.TrimSpace(message.Body)
	if !bounded(message.Title, 255) || !bounded(message.Body, 10_000) {
		return Message{}, ErrInvalid
	}
	if message.BodyHTML != "" {
		message.BodyHTML = strings.TrimSpace(message.BodyHTML)
		if !bounded(message.BodyHTML, 50_000) {
			return Message{}, ErrInvalid
		}
	}
	if message.Severity == "" {
		message.Severity = "info"
	}
	switch message.Severity {
	case "info", "success", "warning", "error":
	default:
		return Message{}, ErrInvalid
	}
	if message.Presentation == "" {
		message.Presentation = "toast"
	}
	switch message.Presentation {
	case "inbox", "toast", "banner":
	default:
		return Message{}, ErrInvalid
	}
	if message.Action != nil {
		action := *message.Action
		action.Label = strings.TrimSpace(action.Label)
		if !bounded(action.Label, 120) || !safeAction(action.Href) {
			return Message{}, ErrInvalid
		}
		message.Action = &action
	}
	message.Context = maps.Clone(message.Context)
	if len(message.Context) > 8 {
		return Message{}, ErrInvalid
	}
	for label, value := range message.Context {
		if !labelKey.MatchString(label) || utf16Length(value) > 255 {
			return Message{}, ErrInvalid
		}
	}
	return message, nil
}

// safeAction accepts root-relative and credential-free HTTP(S) destinations.
func safeAction(href string) bool {
	if !bounded(href, 2048) || strings.ContainsRune(href, '\\') || strings.IndexFunc(href, func(value rune) bool {
		return unicode.IsSpace(value) || value == '\uFEFF' || value < 32 || value == 127
	}) >= 0 {
		return false
	}
	if strings.HasPrefix(href, "/") {
		return !strings.HasPrefix(href, "//")
	}
	parsed, err := url.Parse(href)
	return err == nil && parsed.Hostname() != "" && parsed.User == nil &&
		(strings.EqualFold(parsed.Scheme, "http") || strings.EqualFold(parsed.Scheme, "https"))
}

// identifier accepts an opaque non-whitespace recipient, subject or scope ID.
func identifier(value string) bool {
	return bounded(value, 255) && strings.IndexFunc(value, func(value rune) bool {
		return unicode.IsSpace(value) || value == '\uFEFF'
	}) < 0
}

// bounded enforces the JavaScript-facing text size in UTF-16 units.
func bounded(value string, maximum int) bool { return value != "" && utf16Length(value) <= maximum }

// utf16Length counts characters using the public contract's browser string units.
func utf16Length(value string) int {
	units := 0
	for _, character := range value {
		units++
		if character > 0xffff {
			units++
		}
	}
	return units
}
