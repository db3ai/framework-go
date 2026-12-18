// Package browserurl parses user-supplied addresses with browser URL semantics.
package browserurl

import (
	"regexp"

	"github.com/nlnwa/whatwg-url/url"
)

var explicitScheme = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9+.-]*://`)

// ParseForm prepends the supplied protocol prefix when input omits a scheme and authority separator.
// The caller chooses whether to trim raw input and which parsed schemes and hostnames to accept.
func ParseForm(input, protocolPrefix string) (*url.Url, error) {
	if !explicitScheme.MatchString(input) {
		input = protocolPrefix + input
	}
	return url.Parse(input)
}
