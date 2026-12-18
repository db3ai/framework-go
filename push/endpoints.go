package push

import (
	"crypto/ecdh"
	"encoding/base64"
	"net/url"
	"strings"
	"unicode/utf16"
)

var defaultHosts = []string{"fcm.googleapis.com", "*.push.services.mozilla.com", "*.push.apple.com", "*.notify.windows.com"}

// endpoint canonicalizes an HTTPS push-service URL, with the same host policy at save and send.
func (service *Service) endpoint(value string) (*url.URL, error) {
	if len(utf16.Encode([]rune(value))) > 2048 {
		return nil, ErrInvalid
	}
	target, err := url.Parse(strings.TrimSpace(value))
	if err != nil || target.Opaque != "" || target.User != nil ||
		strings.ToLower(target.Scheme) != "https" || (target.Port() != "" && target.Port() != "443") {
		return nil, ErrInvalid
	}
	host := strings.ToLower(target.Hostname())
	if host == "" {
		return nil, ErrInvalid
	}
	for _, pattern := range service.hosts {
		suffix, wildcard := strings.CutPrefix(pattern, "*.")
		if (!wildcard && host == pattern) || (wildcard && len(host) > len(suffix)+1 && strings.HasSuffix(host, "."+suffix)) {
			target.Scheme, target.Host = "https", host
			if strings.Contains(host, ":") {
				target.Host = "[" + host + "]"
			}
			if target.Path == "" {
				target.Path = "/"
			}
			return target, nil
		}
	}
	return nil, ErrInvalid
}

// parseKeys accepts browser keys in URL-safe form and reads padded or standard base64 stored by older runtimes.
func parseKeys(keys BrowserKeys) (*ecdh.PublicKey, []byte, error) {
	if len(keys.P256DH) > 128 || len(keys.Auth) > 64 {
		return nil, nil, ErrInvalid
	}
	raw := decodeKey(keys.P256DH, 65)
	secret := decodeKey(keys.Auth, 16)
	if len(raw) != 65 || len(secret) != 16 {
		return nil, nil, ErrInvalid
	}
	receiver, err := ecdh.P256().NewPublicKey(raw)
	if err != nil {
		return nil, nil, ErrInvalid
	}
	return receiver, secret, nil
}

// decodeKey reads an exact-length binary key from a base64 browser field.
func decodeKey(value string, length int) []byte {
	for _, encoding := range []*base64.Encoding{base64.RawURLEncoding, base64.URLEncoding, base64.RawStdEncoding, base64.StdEncoding} {
		raw, err := encoding.DecodeString(value)
		if err == nil && len(raw) == length {
			return raw
		}
	}
	return nil
}

// limitText truncates at a Unicode character boundary within the shared UTF-16 limit.
func limitText(value string, units int) string {
	for offset, character := range value {
		units -= utf16.RuneLen(character)
		if units < 0 {
			return value[:offset]
		}
	}
	return value
}
