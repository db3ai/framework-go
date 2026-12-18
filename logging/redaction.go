package logging

import (
	"strconv"
	"strings"
)

var credentialSeparators = strings.NewReplacer("-", "", "_", "")
var pathSeparators = strings.NewReplacer("[", ".", "]", "")

// removeCredentials removes credentials and reports the private delivery marker from grouped logs.
func removeCredentials(value any) (fromEmail bool) {
	switch data := value.(type) {
	case map[string]any:
		for key, child := range data {
			marker, _ := child.(string)
			if key == emailMarker || credentialField(key) && marker != "[REDACTED]" {
				delete(data, key)
				fromEmail = fromEmail || key == emailMarker && child == true
			} else {
				fromEmail = removeCredentials(child) || fromEmail
			}
		}
	case []any:
		for _, child := range data {
			fromEmail = removeCredentials(child) || fromEmail
		}
	}
	return fromEmail
}

// credentialField recognizes common credential keys across header and JSON naming conventions.
func credentialField(value string) bool {
	switch credentialSeparators.Replace(strings.ToLower(value)) {
	case "password", "passwd", "passphrase", "token", "accesstoken", "refreshtoken",
		"authorization", "proxyauthorization", "cookie", "setcookie",
		"secret", "clientsecret", "apikey", "xapikey":
		return true
	default:
		return false
	}
}

// redactionPaths compiles exact fields, dotted paths and wildcard paths once per logger.
func redactionPaths(paths []string) [][]string {
	compiled := make([][]string, 0, len(paths))
	for _, path := range paths {
		if path != "" {
			compiled = append(compiled, strings.Split(pathSeparators.Replace(path), "."))
		}
	}
	return compiled
}

// removePath removes an exact or wildcard property. An array element is replaced
// with null to preserve the meaning of the remaining positions.
func removePath(value any, path []string) {
	switch data := value.(type) {
	case map[string]any:
		for key, child := range data {
			if path[0] == "*" || path[0] == key {
				if len(path) == 1 {
					delete(data, key)
				} else {
					removePath(child, path[1:])
				}
			}
		}
	case []any:
		for index, child := range data {
			if path[0] == "*" || path[0] == strconv.Itoa(index) {
				if len(path) == 1 {
					data[index] = nil
				} else {
					removePath(child, path[1:])
				}
			}
		}
	}
}
