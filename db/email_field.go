package db

import (
	"strings"
	"unicode/utf8"

	"github.com/db3ai/framework-go/internal/ecmascript"
	"github.com/db3ai/framework-go/validation"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"
)

// EmailOptions configures a model address. Storage width and the write limit each default to 255.
type EmailOptions struct {
	StringOptions
	// Lowercase defaults to true and applies to assignments and query operands.
	Lowercase *bool
}

// EmailAddress declares an email column with literal defaults and code-owned request and write rules.
func EmailAddress(name string, options EmailOptions) Field {
	textOptions := options.StringOptions
	defaultSize := 255
	if textOptions.Length == nil {
		textOptions.Length = &defaultSize
	}
	if textOptions.MaxLength == nil {
		textOptions.MaxLength = &defaultSize
	}
	definition := textFieldDefinition{name: name, valid: validModelEmail, formatRule: validation.Email}
	if options.Lowercase == nil || *options.Lowercase {
		definition.normalize = lowercaseEmail
	}
	return definition.varchar(textOptions, FieldSettingEmail)
}

// lowercaseEmail applies the model's Unicode lowercase policy without altering stored addresses.
func lowercaseEmail(address string) (string, bool) {
	return cases.Lower(language.Und).String(address), true
}

// validModelEmail requires a local part, one separator, and a dot inside the domain.
func validModelEmail(address string) bool {
	local, domain, separated := strings.Cut(address, "@")
	if !separated || local == "" || strings.Contains(domain, "@") ||
		strings.ContainsFunc(address, ecmascript.IsSpace) {
		return false
	}
	_, first := utf8.DecodeRuneInString(domain)
	_, last := utf8.DecodeLastRuneInString(domain)
	return len(domain) > first+last && strings.ContainsRune(domain[first:len(domain)-last], '.')
}
