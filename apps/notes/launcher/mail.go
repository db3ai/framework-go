package launcher

import (
	"errors"
	"net"
	"net/url"
	"os"
	"strings"

	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/mail"
)

// configureNotificationMail selects the file outbox or a local HTTP simulator before the demo admits work.
func configureNotificationMail(app *notes.HTTP, address, outbox, provider string) (func() error, error) {
	host, _, err := net.SplitHostPort(address)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return nil, errors.New("the Notes notification demo requires a loopback IP listener")
	}
	if provider == "" {
		return app.ConfigureNotificationOutbox(outbox)
	}
	if outbox != "" {
		return nil, errors.New("select a Notes notification outbox or provider")
	}
	sender, _, err := openLoopbackMail(provider)
	if err != nil {
		return nil, err
	}
	return nil, app.ConfigureNotifications(sender)
}

// openLoopbackMail constructs the provider and resolves the sender used by the local Notes fixtures.
func openLoopbackMail(provider string) (*mail.Service, string, error) {
	var endpointName string
	switch provider {
	case "resend":
		endpointName = "RESEND_BASE_URL"
	case "mailgun":
		endpointName = "MAILGUN_BASE_URL"
	default:
		return nil, "", errors.New("select resend or mailgun for the Notes mail provider")
	}
	endpoint := os.Getenv(endpointName)
	if !localMailProvider(endpoint) {
		return nil, "", errors.New("the Notes mail provider requires a loopback " + endpointName)
	}
	// Apply the app-owned provider and the already validated endpoint to the framework factory.
	sender, err := mail.NewFromEnv(func(name string) string {
		switch name {
		case "MAIL_TRANSPORT":
			return provider
		case endpointName:
			return endpoint
		case "MAIL_FROM":
			return strings.TrimSpace(os.Getenv(name))
		default:
			return os.Getenv(name)
		}
	}, "")
	if err != nil {
		return nil, "", err
	}
	return sender, sender.DefaultSender(), nil
}

// localMailProvider permits the explicit loopback simulator used by the Notes reference app.
func localMailProvider(input string) bool {
	endpoint, err := url.Parse(input)
	if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.User != nil ||
		endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return false
	}
	return endpoint.Hostname() == "localhost" || net.ParseIP(endpoint.Hostname()).IsLoopback()
}
