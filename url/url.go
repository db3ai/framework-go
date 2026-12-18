// Package url builds canonical application links for HTTP, workers and console processes.
package url

import (
	"errors"
	"strconv"
	"strings"

	"github.com/db3ai/framework-go/config"
	"github.com/db3ai/framework-go/internal/ecmascript"
	browserurl "github.com/nlnwa/whatwg-url/url"
)

// Options selects an explicit browser-facing URL or an optional localhost port.
type Options struct {
	BaseURL   string
	LocalPort *int
}

var (
	// ErrMissingBase means the host supplied neither a canonical URL nor a development port.
	ErrMissingBase = errors.New("application base URL is not configured")
	// ErrInvalidBase means the chosen application URL could not be parsed.
	ErrInvalidBase = errors.New("application base URL is invalid")
	// ErrInvalidScheme identifies an application base outside HTTP and HTTPS.
	ErrInvalidScheme = errors.New("application base URL must use http or https")
	// ErrInvalidPort identifies a development port outside the supported range.
	ErrInvalidPort = errors.New("application local port must be between 1 and 65535")
	// ErrInvalidReference means the reference could not be resolved.
	ErrInvalidReference = errors.New("application URL reference is invalid")
)

// Generator holds a canonical base supplied by the application at startup.
type Generator struct {
	baseURL string
}

// New resolves the configured URL with fallback to the process environment.
func New(options Options) (Generator, error) {
	return FromEnv(options, config.ProcessEnv())
}

// FromEnv selects the explicit base, APP_URL, PUBLIC_APP_URL or localhost in that order.
func FromEnv(options Options, env config.Env) (Generator, error) {
	base := options.BaseURL
	for _, name := range []string{"APP_URL", "PUBLIC_APP_URL"} {
		if base != "" {
			break
		}
		if value, present := env.String(name); present {
			base = value
		}
	}
	if base == "" {
		if options.LocalPort == nil {
			return Generator{}, ErrMissingBase
		}
		port := *options.LocalPort
		if port < 1 || port > 65535 {
			return Generator{}, ErrInvalidPort
		}
		return Generator{baseURL: "http://localhost:" + strconv.Itoa(port)}, nil
	}
	base = strings.TrimRight(ecmascript.TrimSpace(base), "/")
	parsed, err := browserurl.Parse(base)
	if err != nil {
		return Generator{}, ErrInvalidBase
	}
	if parsed.Scheme() != "http" && parsed.Scheme() != "https" {
		return Generator{}, ErrInvalidScheme
	}
	return Generator{baseURL: base}, nil
}

// BaseURL returns the configured base without outer whitespace or trailing slashes.
func (generator Generator) BaseURL() string {
	return generator.baseURL
}

// To resolves a URL reference with browser URL semantics.
func (generator Generator) To(reference string) (string, error) {
	if generator.baseURL == "" {
		return "", ErrMissingBase
	}
	resolved, err := browserurl.ParseRef(generator.baseURL+"/", reference)
	if err != nil {
		return "", ErrInvalidReference
	}
	return resolved.Href(false), nil
}
