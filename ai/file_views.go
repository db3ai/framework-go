package ai

import (
	"path"
	"strings"
	"unicode"
	"unicode/utf16"
)

// AgentFileCharacters is the maximum UTF-16 length of text supplied to a file write.
const AgentFileCharacters = 1_000_000

// AgentFileUTF8Bytes bounds the encoded bytes for the UTF-16 text write limit.
const AgentFileUTF8Bytes = 3 * AgentFileCharacters

// AgentFileTarget returns an absolute library path and its allowlisted text MIME type.
func AgentFileTarget(value string) (string, string, bool) {
	if !FileTextFits(value, 300) {
		return "", "", false
	}
	raw := strings.ReplaceAll(strings.TrimSpace(value), "\\", "/")
	if strings.HasSuffix(raw, "/") {
		return "", "", false
	}
	for _, segment := range strings.Split(raw, "/") {
		if segment == ".." || len(segment) > 255 || segment != strings.TrimSpace(segment) ||
			strings.IndexFunc(segment, unicode.IsControl) >= 0 {
			return "", "", false
		}
	}
	canonical := path.Clean("/" + raw)
	extension := path.Ext(canonical)
	if extension == path.Base(canonical) {
		return "", "", false
	}
	mimeType := agentFileTypes[strings.ToLower(extension)]
	return canonical, mimeType, mimeType != ""
}

var agentFileTypes = map[string]string{
	".md": "text/markdown", ".html": "text/html", ".svg": "image/svg+xml", ".mmd": "text/vnd.mermaid",
	".csv": "text/csv", ".json": "application/json", ".txt": "text/plain",
}

// FileTextFits checks the browser-facing length limit without allocating a second copy.
func FileTextFits(content string, limit int) bool {
	for _, char := range content {
		limit -= utf16.RuneLen(char)
		if limit < 0 {
			return false
		}
	}
	return true
}
