package server

import (
	"encoding/json"
	"fmt"
	"html/template"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strings"
)

// HeadAttributes supplies text, numbers and boolean flags for a single head element.
// Nil and false values omit the attribute.
type HeadAttributes map[string]any

// HeadScript describes a trusted application script or structured JSON-LD document.
// Use a JSON encoder for data embedded in a script and keep untrusted JavaScript out.
type HeadScript struct {
	Attributes HeadAttributes
	Content    string
}

// DocumentHead holds request-specific metadata for a rendered HTML document.
type DocumentHead struct {
	Title  string
	Meta   []HeadAttributes
	Link   []HeadAttributes
	Script []HeadScript
}

var headAttributeNames = map[string][]string{
	"meta":   {"charset", "content", "itemprop", "name", "property"},
	"link":   {"as", "crossorigin", "fetchpriority", "href", "hreflang", "integrity", "media", "referrerpolicy", "rel", "sizes", "title", "type"},
	"script": {"async", "crossorigin", "defer", "fetchpriority", "integrity", "nonce", "nomodule", "referrerpolicy", "src", "type"},
}
var scriptEnd = regexp.MustCompile(`(?i)</script`)
var scriptSeparators = strings.NewReplacer("\u2028", `\u2028`, "\u2029", `\u2029`)

// RenderDocumentHead writes allowed metadata tags for insertion into a trusted head template.
// The returned fragment escapes all attribute values. Inline scripts still require trusted code.
func RenderDocumentHead(head DocumentHead) template.HTML {
	var result strings.Builder
	if head.Title != "" {
		result.WriteString("<title>" + template.HTMLEscapeString(head.Title) + "</title>\n")
	}
	for _, meta := range head.Meta {
		result.WriteString("<meta" + renderHeadAttributes("meta", meta) + ">\n")
	}
	for _, link := range head.Link {
		result.WriteString("<link" + renderHeadAttributes("link", link) + ">\n")
	}
	for _, script := range head.Script {
		content := scriptEnd.ReplaceAllStringFunc(script.Content, escapeScriptEnd)
		result.WriteString("<script" + renderHeadAttributes("script", script.Attributes) + ">" + scriptSeparators.Replace(content) + "</script>\n")
	}
	return template.HTML(strings.TrimSuffix(result.String(), "\n"))
}

// renderHeadAttributes writes only attributes defined for the selected head element.
func renderHeadAttributes(element string, attributes HeadAttributes) string {
	var result strings.Builder
	keys := make([]string, 0, len(attributes))
	for key := range attributes {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		name := strings.ToLower(key)
		if !slices.Contains(headAttributeNames[element], name) {
			continue
		}
		value := attributes[key]
		if name == "href" || name == "src" {
			text, ok := value.(string)
			if !ok || !safeHeadURL(text, name == "src") {
				continue
			}
		}
		switch typed := value.(type) {
		case bool:
			if typed {
				result.WriteString(" " + name)
			}
		case string, json.Number, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
			result.WriteString(" " + name + `="` + template.HTMLEscapeString(fmt.Sprint(typed)) + `"`)
		}
	}
	return result.String()
}

// safeHeadURL permits HTTP links and confines scripts to relative URLs on the current origin.
func safeHeadURL(value string, localOnly bool) bool {
	if strings.ContainsFunc(value, func(r rune) bool { return r <= 0x1f || r == 0x7f || r == '\\' }) {
		return false
	}
	value = strings.TrimSpace(value)
	if value == "" {
		return false
	}
	if strings.HasPrefix(value, "//") {
		parsed, err := url.Parse("//" + strings.TrimLeft(value, "/"))
		return !localOnly && err == nil && parsed.Hostname() != ""
	}
	parsed, err := url.Parse(value)
	if err != nil {
		return false
	}
	if localOnly {
		return parsed.Scheme == "" && parsed.Host == ""
	}
	return parsed.Scheme == "" || parsed.Hostname() != "" && (strings.EqualFold(parsed.Scheme, "http") || strings.EqualFold(parsed.Scheme, "https"))
}

// escapeScriptEnd keeps the complete input valid inside an HTML script element.
func escapeScriptEnd(marker string) string { return `<\/` + marker[2:] }
