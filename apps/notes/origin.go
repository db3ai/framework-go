package notes

import (
	"errors"
	"net"
	"net/url"
	"regexp"
	"strconv"
)

// cloudServiceHost identifies the service URL assigned to a private db3 Cloud
// environment. Its namespace ends in the environment's lowercase ULID.
var cloudServiceHost = regexp.MustCompile(`^[a-z](?:[a-z0-9-]{0,30}[a-z0-9])?\.db3-[0-7][0-9abcdefghjkmnpqrstvwxyz]{25}\.svc\.cluster\.local$`)

// CheckListenerOrigin validates the browser origin before starting a web role.
// Local development origins require a loopback listener. Cloud's private HTTP
// origins and public HTTPS origins can use the platform's assigned listener.
func CheckListenerOrigin(origin, address string) error {
	parsed, err := parseOrigin(origin)
	if err != nil {
		return err
	}
	if parsed.Scheme == "http" && localOriginHost(parsed.Hostname()) {
		host, _, err := net.SplitHostPort(address)
		if err != nil || !net.ParseIP(host).IsLoopback() {
			return errors.New("a local HTTP origin requires a loopback IP listener")
		}
	}
	return nil
}

// parseOrigin keeps one exact browser origin for requests, sessions and sockets.
func parseOrigin(origin string) (*url.URL, error) {
	parsed, err := url.Parse(origin)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil ||
		parsed.Path != "" || parsed.ForceQuery || parsed.RawQuery != "" || parsed.Fragment != "" ||
		(parsed.Scheme != "https" && parsed.Scheme != "http") {
		return nil, errors.New("the Notes service requires an explicit app origin")
	}
	if parsed.Scheme == "http" && !localOriginHost(parsed.Hostname()) {
		port, err := strconv.ParseUint(parsed.Port(), 10, 16)
		if err != nil || port == 0 || !cloudServiceHost.MatchString(parsed.Hostname()) {
			return nil, errors.New("plain HTTP requires a local or private db3 Cloud origin")
		}
	}
	return parsed, nil
}

// localOriginHost recognizes the supported loopback development origins.
func localOriginHost(host string) bool {
	return host == "127.0.0.1" || host == "::1" || host == "localhost"
}
