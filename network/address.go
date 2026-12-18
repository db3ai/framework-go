package network

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
)

var deniedIPv4 = [...]netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"), netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("169.254.0.0/16"), netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("224.0.0.0/3"),
}

var deniedIPv6 = [...]netip.Prefix{
	netip.MustParsePrefix("::/96"), netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("100::/64"), netip.MustParsePrefix("2001::/32"),
	netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("fe80::/10"), netip.MustParsePrefix("fec0::/10"), netip.MustParsePrefix("ff00::/8"),
}

var nat64 = netip.MustParsePrefix("64:ff9b::/96")
var sixToFour = netip.MustParsePrefix("2002::/16")

// IsPrivateIP reports whether an address is refused by the public destination policy.
// It classifies mapped IPv4 and the standard address translations by their embedded IPv4.
func IsPrivateIP(address netip.Addr) bool {
	if !address.IsValid() || address.Zone() != "" {
		return true
	}
	address = address.Unmap()
	if address.Is4() {
		return privateIPv4(address)
	}
	if nat64.Contains(address) {
		value := address.As16()
		return privateIPv4(netip.AddrFrom4([4]byte(value[12:16])))
	}
	if sixToFour.Contains(address) {
		value := address.As16()
		return privateIPv4(netip.AddrFrom4([4]byte(value[2:6])))
	}
	for _, prefix := range deniedIPv6 {
		if prefix.Contains(address) {
			return true
		}
	}
	return false
}

// privateIPv4 applies the shared policy to a native IPv4 address.
func privateIPv4(address netip.Addr) bool {
	for _, prefix := range deniedIPv4 {
		if prefix.Contains(address) {
			return true
		}
	}
	return false
}

// IsPrivateHostname recognizes names reserved for the local machine.
func IsPrivateHostname(host string) bool {
	host = strings.ToLower(strings.TrimRight(host, "."))
	return host == "localhost" || strings.HasSuffix(host, ".localhost")
}

// ValidateURL checks URL syntax and any literal address. DNS policy is applied
// to every actual connection made by Client.
func ValidateURL(raw string, allowPrivate bool) (*url.URL, error) {
	address, err := url.Parse(raw)
	if err != nil || address.Opaque != "" || address.Hostname() == "" || address.User != nil ||
		(address.Scheme != "http" && address.Scheme != "https") {
		return nil, ErrInvalidURL
	}
	if port := address.Port(); port != "" {
		value, err := strconv.ParseUint(port, 10, 16)
		if err != nil || value == 0 {
			return nil, ErrInvalidURL
		}
	}
	host := strings.TrimRight(address.Hostname(), ".")
	literal, literalError := netip.ParseAddr(host)
	if host == "" || literal.Zone() != "" || literalError != nil && strings.ContainsAny(host, ":%") {
		return nil, ErrInvalidURL
	}
	if !allowPrivate && (IsPrivateHostname(host) || literalError == nil && IsPrivateIP(literal)) {
		return nil, ErrDestinationDenied
	}
	return address, nil
}

// origin compares HTTP origins with their effective port and canonical IP spelling.
func origin(address *url.URL) string {
	host := strings.ToLower(address.Hostname())
	if literal, err := netip.ParseAddr(host); err == nil {
		host = literal.String()
	}
	port := address.Port()
	if port == "" {
		port = "80"
		if address.Scheme == "https" {
			port = "443"
		}
	} else {
		number, _ := strconv.Atoi(port)
		port = strconv.Itoa(number)
	}
	return address.Scheme + "://" + net.JoinHostPort(host, port)
}

// parseAllowedOrigin checks the exact origin chosen by trusted configuration.
func parseAllowedOrigin(raw string, allowPrivate bool) (string, error) {
	if raw == "" {
		return "", nil
	}
	allowed, err := ValidateURL(raw, allowPrivate)
	if err != nil || (allowed.EscapedPath() != "" && allowed.EscapedPath() != "/") ||
		allowed.RawQuery != "" || allowed.ForceQuery || allowed.Fragment != "" {
		return "", errors.New("invalid outbound origin policy")
	}
	return origin(allowed), nil
}

// Resolver supplies addresses to the guarded connector. All returned addresses
// are still checked. The zero-value client options use the system resolver.
type Resolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// guardedDial resolves once, checks every answer, and connects by checked address.
func guardedDial(options Options) func(context.Context, string, string) (net.Conn, error) {
	resolver := options.Resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	dialer := net.Dialer{Timeout: min(options.Timeout, 8*time.Second), KeepAlive: 30 * time.Second}
	return func(ctx context.Context, tcp, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, ErrInvalidURL
		}
		// Bound a transport-owned dial even if the initiating request releases its wait.
		ctx, cancel := context.WithTimeout(ctx, options.Timeout)
		defer cancel()
		if !options.AllowPrivate && IsPrivateHostname(host) {
			return nil, ErrDestinationDenied
		}
		var addresses []netip.Addr
		if literal, err := netip.ParseAddr(host); err == nil {
			addresses = []netip.Addr{literal}
		} else {
			addresses, err = resolver.LookupNetIP(ctx, "ip", host)
			if err != nil {
				return nil, classifyNetworkError(ctx, err)
			}
		}
		if len(addresses) == 0 {
			return nil, ErrTransport
		}
		for _, destination := range addresses {
			if !destination.IsValid() || destination.Zone() != "" || !options.AllowPrivate && IsPrivateIP(destination) {
				return nil, ErrDestinationDenied
			}
		}
		for _, destination := range addresses {
			conn, err := dialer.DialContext(ctx, tcp, net.JoinHostPort(destination.String(), port))
			if err == nil {
				return conn, nil
			}
			if ctx.Err() != nil {
				break
			}
		}
		return nil, classifyNetworkError(ctx, ErrTransport)
	}
}
