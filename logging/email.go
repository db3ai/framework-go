package logging

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"log/slog"
	netmail "net/mail"
	"os"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/db3ai/framework-go/mail"
)

// EmailOptions routes admitted records to an operator through the app's Mail service.
// Zero limits select 100 outstanding messages and 60 admissions per minute.
type EmailOptions struct {
	To           []string
	Subject      string
	MaxPending   int
	MaxPerMinute int
	ResolveMail  func() (*mail.Service, error)
}

type emailDeliveryKey struct{}

const emailMarker = "\x00db3-log-email"

// emailContextHandler carries delivery provenance through slog's JSON encoding.
// The destination strips this marker before sending to any route.
type emailContextHandler struct{ slog.Handler }

// Handle marks records produced by the app's mail service so they stay out of email.
func (handler emailContextHandler) Handle(ctx context.Context, record slog.Record) error {
	if ctx.Value(emailDeliveryKey{}) == true {
		record = record.Clone()
		record.AddAttrs(slog.Bool(emailMarker, true))
	}
	return handler.Handler.Handle(ctx, record)
}

// WithAttrs preserves delivery provenance when callers bind application attributes.
func (handler emailContextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return emailContextHandler{handler.Handler.WithAttrs(attrs)}
}

// WithGroup preserves delivery provenance through nested logging groups.
func (handler emailContextHandler) WithGroup(name string) slog.Handler {
	return emailContextHandler{handler.Handler.WithGroup(name)}
}

// openEmailTransport validates admission policy and starts one ordered worker.
func openEmailTransport(options *EmailOptions) (destination, error) {
	if options == nil || options.ResolveMail == nil || len(options.To) == 0 ||
		strings.ContainsAny(options.Subject, "\r\n") {
		return destination{}, errors.New("invalid error email configuration")
	}
	for _, address := range options.To {
		if _, err := netmail.ParseAddress(address); err != nil {
			return destination{}, errors.New("invalid error email recipient")
		}
	}
	settings := *options
	settings.To = append([]string(nil), options.To...)
	if settings.Subject == "" {
		settings.Subject = "Application error"
	}
	if settings.MaxPending == 0 {
		settings.MaxPending = 100
	}
	if settings.MaxPerMinute == 0 {
		settings.MaxPerMinute = 60
	}
	if settings.MaxPending < 1 || settings.MaxPending > 10_000 || settings.MaxPerMinute < 1 {
		return destination{}, errors.New("invalid error email admission limits")
	}
	inbox := make(chan mail.Message, settings.MaxPending)
	done := make(chan struct{})
	base := context.WithValue(context.Background(), emailDeliveryKey{}, true)
	lifetime, cancel := context.WithCancel(base)
	var pending atomic.Int64
	go deliverLogMail(lifetime, settings.ResolveMail, inbox, &pending, done)
	window, admitted := time.Now(), 0
	return destination{
		email: true,
		write: func(_ []byte, record map[string]any) error {
			if time.Since(window) >= time.Minute {
				window, admitted = time.Now(), 0
			}
			if admitted >= settings.MaxPerMinute || pending.Load() >= int64(settings.MaxPending) {
				return nil
			}
			pending.Add(1)
			admitted++
			inbox <- formatLogMail(settings, record)
			return nil
		},
		close: func(ctx context.Context) error {
			defer cancel()
			close(inbox)
			select {
			case <-done:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}, nil
}

// deliverLogMail resolves the app mail service only when the first admitted record is sent.
func deliverLogMail(ctx context.Context, resolve func() (*mail.Service, error), inbox <-chan mail.Message, pending *atomic.Int64, done chan<- struct{}) {
	defer close(done)
	var service *mail.Service
	for message := range inbox {
		if ctx.Err() != nil {
			return
		}
		var err error
		if service == nil {
			service, err = resolve()
		}
		if err == nil && service != nil {
			send, cancel := context.WithTimeout(ctx, 10*time.Second)
			_, err = service.Send(send, message)
			cancel()
		}
		if err != nil || service == nil {
			fmt.Fprintln(os.Stderr, "[logging] Error email delivery failed; original record remains in configured log destinations.")
		}
		pending.Add(-1)
	}
}

// formatLogMail sends operational context and exception text without nested request payloads.
func formatLogMail(options EmailOptions, record map[string]any) mail.Message {
	fields := make(map[string]any)
	for key, value := range record {
		switch value.(type) {
		case string, bool, json.Number, nil:
			if key != "err" {
				fields[key] = value
			}
		}
	}
	contextJSON, _ := json.MarshalIndent(fields, "", "  ")
	var body strings.Builder
	body.WriteString("Log context (JSON):\n")
	body.Write(contextJSON)
	if message, ok := record["err"].(string); ok {
		fmt.Fprintf(&body, "\n\nException: %s", message)
	}
	exception, _ := record["err"].(map[string]any)
	for depth := 0; exception != nil && depth < 4; depth++ {
		fmt.Fprintf(&body, "\n\nException: %s\nMessage: %s\nStack trace:\n%s",
			logMailText(exception["type"], "Error"), logMailText(exception["message"], "Unavailable"),
			logMailText(exception["stack"], "Unavailable"))
		exception, _ = exception["cause"].(map[string]any)
	}
	subject := options.Subject + ": " + logMailText(record["msg"], "Exception logged")
	subject = strings.NewReplacer("\n", " ", "\r", " ").Replace(redactLogMail(subject))
	plain := truncateMail(redactLogMail(body.String()), 64*1024)
	return mail.Message{
		To: options.To, Subject: truncateMail(subject, 200), Text: plain,
		HTML: "<pre style=\"white-space:pre-wrap\">" + html.EscapeString(plain) + "</pre>",
	}
}

// logMailText selects a string field or a safe fallback for operator emails.
func logMailText(value any, fallback string) string {
	if text, ok := value.(string); ok && text != "" {
		return text
	}
	return fallback
}

var logMailRedactions = []struct {
	pattern     *regexp.Regexp
	replacement string
}{
	{regexp.MustCompile(`(?i)\b(?:Bearer|Basic)\s+[^\s"',;]+`), "[REDACTED authorization]"},
	{regexp.MustCompile(`\b(?:sk-|sk_|rk_|ghp_|github_pat_)[A-Za-z0-9_-]+`), "[REDACTED key]"},
	{regexp.MustCompile(`\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+`), "[REDACTED token]"},
	{regexp.MustCompile(`(?i)(["']?(?:password|passwd|api[_-]?key|access[_-]?token|refresh[_-]?token|client[_-]?secret|authorization|token|secret)["']?\s*[:=]\s*)(?:"[^"\n]*"|'[^'\n]*'|[^\s,;]+)`), "${1}[REDACTED]"},
	{regexp.MustCompile(`(?im)((?:set-cookie|cookie)\s*:\s*)[^\r\n]+`), "${1}[REDACTED]"},
	{regexp.MustCompile(`(\b[a-z][a-z0-9+.-]*://)[^/@\s<>"']+@`), "${1}[REDACTED]@"},
	{regexp.MustCompile(`(\b[a-z][a-z0-9+.-]*://[^\s<>"'?#]*)[?#][^\s<>"']*`), "${1}?[REDACTED parameters]"},
}

// redactLogMail independently removes credential-shaped text before mail delivery.
func redactLogMail(text string) string {
	for _, rule := range logMailRedactions {
		text = rule.pattern.ReplaceAllString(text, rule.replacement)
	}
	return text
}

// truncateMail bounds an email field without cutting a UTF-8 character.
func truncateMail(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	for !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit]
}
