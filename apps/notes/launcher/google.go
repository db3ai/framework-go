package launcher

import (
	"errors"
	"net"
	"net/url"
	"strings"

	"github.com/db3ai/framework-go/auth"
)

// googleSignIn reads the trusted audiences and constrains synthetic signing keys to loopback.
func googleSignIn(origin, address string) (*auth.GoogleOptions, error) {
	primary := defaultEnvironment("GOOGLE_AUTH_CLIENT_ID", "")
	additional := defaultEnvironment("GOOGLE_AUTH_CLIENT_IDS", "")
	fixture := defaultEnvironment("DB3_NOTES_GOOGLE_JWKS_URL", "")
	if primary == "" && additional == "" && fixture == "" {
		return nil, nil
	}
	if fixture != "" {
		originURL, originErr := url.Parse(origin)
		keysURL, keysErr := url.Parse(fixture)
		host, _, listenerErr := net.SplitHostPort(address)
		if originErr != nil || keysErr != nil || listenerErr != nil ||
			!localGoogleHost(originURL.Hostname()) || !localGoogleHost(host) || !localGoogleHost(keysURL.Hostname()) {
			return nil, errors.New("the Notes Google key fixture requires loopback app and provider addresses")
		}
	}
	return &auth.GoogleOptions{
		ClientIDs:    append([]string{primary}, strings.Split(additional, ",")...),
		HostedDomain: defaultEnvironment("GOOGLE_AUTH_HOSTED_DOMAIN", ""),
		JWKSURL:      fixture,
	}, nil
}

// localGoogleHost recognizes the loopback listener and provider hosts used by the Notes fixture.
func localGoogleHost(host string) bool {
	return host == "localhost" || net.ParseIP(host).IsLoopback()
}
