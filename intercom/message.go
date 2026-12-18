package intercom

import (
	"errors"
	"strings"

	"github.com/db3ai/framework-go/internal/ecmascript"
	browserURL "github.com/nlnwa/whatwg-url/url"
)

// Message describes plain text and an optional action in a direct Messenger message.
type Message struct {
	Title  string  `json:"title"`
	Body   string  `json:"body"`
	Action *Action `json:"action,omitempty"`
}

// Action names an absolute HTTP or HTTPS destination.
type Action struct {
	Label string `json:"label"`
	Href  string `json:"href"`
}

var escapeText = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;", "'", "&#39;")

// renderMessage escapes plain content and canonicalizes the optional safe destination.
func renderMessage(message Message) (string, error) {
	if ecmascript.TrimSpace(message.Title) == "" || ecmascript.TrimSpace(message.Body) == "" {
		return "", errors.New("Intercom requires a title and non-empty plain body.")
	}
	action := ""
	if message.Action != nil {
		address, err := browserURL.Parse(message.Action.Href)
		if err != nil || (address.Scheme() != "http" && address.Scheme() != "https") ||
			address.Username() != "" || address.Password() != "" || ecmascript.TrimSpace(message.Action.Label) == "" {
			return "", errors.New("Intercom actions require an HTTP(S) destination and a label.")
		}
		action = `<p><a href="` + escapeText.Replace(address.Href(false)) + `">` + escapeText.Replace(message.Action.Label) + `</a></p>`
	}
	body := strings.ReplaceAll(escapeText.Replace(message.Body), "\n", "<br>")
	return "<p><strong>" + escapeText.Replace(message.Title) + "</strong></p><p>" + body + "</p>" + action, nil
}
