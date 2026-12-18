package network

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// NginxLocation describes one server location, including any fallback to a named location.
type NginxLocation struct {
	Path      string  `json:"path"`
	ProxyPass *string `json:"proxyPass"`
	Returns   *string `json:"returns"`
	Fallback  *string `json:"fallback"`
}

// NginxServer describes the listeners, names and direct locations of one server block.
type NginxServer struct {
	Listen    []string        `json:"listen"`
	Names     []string        `json:"names"`
	Locations []NginxLocation `json:"locations"`
}

// NginxRoutes is a read-only inventory of upstream hosts and proxy locations from nginx -T.
type NginxRoutes struct {
	Upstreams   map[string][]string `json:"upstreams"`
	ProxyPasses []string            `json:"proxyPasses"`
	Servers     []NginxServer       `json:"servers"`
}

// ParseNginxRoutes reads upstream names, direct destinations and server rules from configuration text.
// Proxy and upstream targets omit numeric ports, and first occurrences determine the order of distinct hosts.
func ParseNginxRoutes(config string) NginxRoutes {
	directives := nginxDirectives(config)
	routes := NginxRoutes{Upstreams: make(map[string][]string), ProxyPasses: []string{}, Servers: []NginxServer{}}
	seen := make(map[string]bool)
	for _, directive := range directives {
		if directive.hidden {
			continue
		}
		switch {
		case directive.name == "upstream" && directive.block:
			routes.Upstreams[nginxFirst(directive.args)] = nginxUpstreamHosts(directives, directive.children)
		case directive.name == "server" && directive.block:
			routes.Servers = append(routes.Servers, nginxServer(directives, directive.children))
		case directive.name == "proxy_pass":
			host := nginxProxyHost(nginxFirst(directive.args))
			if host != "" && !strings.HasPrefix(host, "$") && !seen[host] {
				seen[host] = true
				routes.ProxyPasses = append(routes.ProxyPasses, host)
			}
		}
	}
	return routes
}

// NginxUpstreamRole identifies a route to the active release, preceding release or one direct destination.
type NginxUpstreamRole string

const (
	// NginxActive is an active, live or current upstream.
	NginxActive NginxUpstreamRole = "active"
	// NginxPrevious is a previous, standby, backup or old upstream.
	NginxPrevious NginxUpstreamRole = "previous"
	// NginxDirect is an upstream without a release suffix.
	NginxDirect NginxUpstreamRole = "direct"
)

// UpstreamRole reads the release role from the last underscore- or hyphen-delimited part of the name.
func UpstreamRole(name string) NginxUpstreamRole {
	switch name[strings.LastIndexAny(name, "_-")+1:] {
	case "active", "live", "current":
		return NginxActive
	case "previous", "standby", "backup", "old":
		return NginxPrevious
	default:
		return NginxDirect
	}
}

// nginxDirective stores one parsed header and the indices of its direct children in source order.
type nginxDirective struct {
	name     string
	args     []string
	children []int
	block    bool
	hidden   bool
}

// nginxDirectives builds the directive list iteratively and skips descendants of MIME types tables.
func nginxDirectives(config string) []nginxDirective {
	var directives []nginxDirective
	var parents []int
	var words []string
	tokens := nginxTokens{remaining: config}
	for word, more := tokens.next(); more; word, more = tokens.next() {
		switch word {
		case ";", "{":
			if word == ";" && len(words) == 0 {
				continue
			}
			directive := nginxDirective{name: nginxFirst(words), block: word == "{"}
			if len(words) > 0 {
				directive.args = words[1:]
			}
			index := len(directives)
			if len(parents) > 0 {
				parent := &directives[parents[len(parents)-1]]
				parent.children = append(parent.children, index)
				directive.hidden = parent.hidden || parent.name == "types"
			}
			directives = append(directives, directive)
			words = nil
			if directive.block {
				parents = append(parents, index)
			}
		case "}":
			if len(parents) == 0 {
				return directives
			}
			parents = parents[:len(parents)-1]
			words = nil
		default:
			words = append(words, word)
		}
	}
	return directives
}

// nginxUpstreamHosts retains the first appearance of each nonempty host in an upstream.
func nginxUpstreamHosts(directives []nginxDirective, children []int) []string {
	hosts := []string{}
	seen := make(map[string]bool)
	for _, index := range children {
		child := directives[index]
		if child.name == "server" {
			host := nginxHost(nginxFirst(child.args))
			if host != "" && !seen[host] {
				seen[host] = true
				hosts = append(hosts, host)
			}
		}
	}
	return hosts
}

// nginxServer reads the directives owned directly by one server block.
func nginxServer(directives []nginxDirective, children []int) NginxServer {
	server := NginxServer{Listen: []string{}, Names: []string{}, Locations: []NginxLocation{}}
	for _, index := range children {
		child := directives[index]
		switch child.name {
		case "listen":
			server.Listen = append(server.Listen, strings.Join(child.args, " "))
		case "server_name":
			server.Names = append(server.Names, child.args...)
		case "location":
			if child.block {
				server.Locations = append(server.Locations, nginxLocation(directives, child))
			}
		}
	}
	return server
}

// nginxLocation reads the first proxy, return and named fallback directly inside a location.
func nginxLocation(directives []nginxDirective, location nginxDirective) NginxLocation {
	result := NginxLocation{Path: strings.Join(location.args, " ")}
	seenProxy := false
	for _, index := range location.children {
		child := directives[index]
		switch child.name {
		case "proxy_pass":
			if !seenProxy {
				seenProxy = true
				if host := nginxProxyHost(nginxFirst(child.args)); host != "" {
					result.ProxyPass = &host
				}
			}
		case "return":
			if result.Returns == nil {
				value := strings.Join(child.args, " ")
				result.Returns = &value
			}
		case "error_page":
			if result.Fallback == nil && len(child.args) > 0 {
				name := child.args[len(child.args)-1]
				if strings.HasPrefix(name, "@") {
					result.Fallback = &name
				}
			}
		}
	}
	return result
}

// nginxFirst returns the first argument or the empty name used for an absent argument.
func nginxFirst(words []string) string {
	if len(words) == 0 {
		return ""
	}
	return words[0]
}

// nginxProxyHost extracts the authority from an HTTP destination, retaining variable names in individual rules.
func nginxProxyHost(target string) string {
	var host string
	switch {
	case strings.HasPrefix(target, "http://"):
		host = target[len("http://"):]
	case strings.HasPrefix(target, "https://"):
		host = target[len("https://"):]
	default:
		return ""
	}
	if end := strings.IndexFunc(host, nginxHostEnd); end >= 0 {
		host = host[:end]
	}
	return nginxHost(host)
}

// nginxHostEnd marks a path or whitespace following an HTTP authority.
func nginxHostEnd(char rune) bool { return char == '/' || nginxWhitespace(char) }

// nginxHost removes Unix socket targets and final decimal ports from authority strings.
func nginxHost(target string) string {
	if strings.HasPrefix(target, "unix:") && !strings.ContainsAny(target, "\r\n\u2028\u2029") {
		return ""
	}
	colon := strings.LastIndexByte(target, ':')
	if colon < 0 || colon == len(target)-1 {
		return target
	}
	for _, digit := range target[colon+1:] {
		if digit < '0' || digit > '9' {
			return target
		}
	}
	return target[:colon]
}

// nginxTokens reads the words, quotes and delimiters used in a configuration snapshot.
type nginxTokens struct{ remaining string }

// next skips comments and whitespace and returns one token without copying its text.
func (tokens *nginxTokens) next() (string, bool) {
	for tokens.remaining != "" {
		char, width := utf8.DecodeRuneInString(tokens.remaining)
		switch {
		case nginxWhitespace(char):
			tokens.remaining = tokens.remaining[width:]
		case char == '#':
			if end := strings.IndexByte(tokens.remaining, '\n'); end >= 0 {
				tokens.remaining = tokens.remaining[end+1:]
			} else {
				tokens.remaining = ""
			}
		case char == '{' || char == '}' || char == ';':
			word := tokens.remaining[:1]
			tokens.remaining = tokens.remaining[1:]
			return word, true
		case char == '\'' || char == '"':
			return tokens.quoted(byte(char)), true
		default:
			end := strings.IndexFunc(tokens.remaining, nginxWordEnd)
			if end == -1 {
				end = len(tokens.remaining)
			}
			word := tokens.remaining[:end]
			tokens.remaining = tokens.remaining[end:]
			return word, true
		}
	}
	return "", false
}

// quoted removes the surrounding quotes and preserves the input's escapes verbatim.
func (tokens *nginxTokens) quoted(quote byte) string {
	text := tokens.remaining
	end := 1
	for end < len(text) && text[end] != quote {
		if text[end] == '\\' && end+1 < len(text) {
			end++
		}
		end++
	}
	tokens.remaining = text[min(end+1, len(text)):]
	return text[1:end]
}

// nginxWordEnd detects delimiters outside a quoted word.
func nginxWordEnd(char rune) bool {
	return char == '{' || char == '}' || char == ';' || nginxWhitespace(char)
}

// nginxWhitespace follows the whitespace accepted by the shared TypeScript parser.
func nginxWhitespace(char rune) bool {
	return char == '\ufeff' || (char != '\u0085' && unicode.IsSpace(char))
}
