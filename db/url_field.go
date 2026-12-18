package db

import (
	"slices"
	"strings"

	"github.com/db3ai/framework-go/internal/browserurl"
	"github.com/db3ai/framework-go/validation"
)

// URLOptions configures a nullable URL field, its model input policy and its application default.
type URLOptions struct {
	Column   string
	Required bool
	// Trim defaults to true and applies before parsing model inputs.
	Trim *bool
	// MaxLength defaults to 2000 UTF-16 code units. Unbounded omits the application limit.
	MaxLength *int
	Unbounded bool
	// AllowedProtocols uses browser protocol spellings such as "https:". Nil allows HTTP and HTTPS.
	AllowedProtocols []string
	// DefaultProtocol is the prefix for input without a scheme, ordinarily "https://" or "http://".
	DefaultProtocol string
	// RequirePublicHostname defaults to true and requires a dot in the parsed hostname.
	RequirePublicHostname *bool
	// Default supplies the literal application value on new records or SQL NULL.
	Default *string
	// DefaultFactory supplies a per-record application default when Default is absent.
	DefaultFactory func() *string
}

// URL stores canonicalized model input in LONGTEXT and retains older stored text on reads.
func URL(name string, options URLOptions) Field {
	maximum := 2000
	if options.MaxLength != nil {
		maximum = *options.MaxLength
	}
	policy := urlPolicy{
		requireDottedHost: options.RequirePublicHostname == nil || *options.RequirePublicHostname,
		protocolPrefix:    options.DefaultProtocol,
		protocols:         slices.Clone(options.AllowedProtocols),
	}
	if policy.protocols == nil {
		policy.protocols = []string{"http:", "https:"}
	}
	if policy.protocolPrefix == "" {
		policy.protocolPrefix = "https://"
	}
	definition := textFieldDefinition{
		name: name, required: options.Required, trim: options.Trim == nil || *options.Trim,
		fallback:   textFallback(options.Default, options.DefaultFactory),
		normalize:  policy.normalize,
		valid:      policy.valid,
		formatRule: validation.URL,
	}
	if !options.Unbounded {
		definition.maxLength = &maximum
	}
	field := definition.field(options.Column, "longtext", FieldSettingURL)
	field.Storage.Charset = ""
	return field
}

type urlPolicy struct {
	requireDottedHost bool
	protocolPrefix    string
	protocols         []string
}

// valid checks URL format for model writes, including writes of configured defaults.
func (policy urlPolicy) valid(text string) bool {
	_, valid := policy.normalize(text)
	return valid
}

// normalize applies browser parsing and the model's configured scheme and hostname checks.
func (policy urlPolicy) normalize(text string) (string, bool) {
	address, err := browserurl.ParseForm(text, policy.protocolPrefix)
	if err != nil || !slices.Contains(policy.protocols, address.Scheme()+":") ||
		policy.requireDottedHost && !strings.Contains(address.Hostname(), ".") {
		return "", false
	}
	return address.Href(false), true
}
