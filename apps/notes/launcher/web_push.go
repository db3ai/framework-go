package launcher

import (
	"fmt"
	"os"
	"strings"

	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/push"
	"github.com/db3ai/framework-go/security"
)

// configureWebPush uses app-owned destination and trust configuration in both process roles.
func configureWebPush(app *notes.HTTP, cipher *security.Encryption) error {
	options := push.Options{Subject: strings.TrimSpace(os.Getenv("DB3_NOTES_PUSH_SUBJECT"))}
	for _, value := range strings.Split(os.Getenv("DB3_NOTES_PUSH_HOSTS"), ",") {
		if host := strings.TrimSpace(value); host != "" {
			options.Hosts = append(options.Hosts, host)
		}
	}
	if path := strings.TrimSpace(os.Getenv("DB3_NOTES_PUSH_CA_FILE")); path != "" {
		client, err := providerHTTPClient(path)
		if err != nil {
			return fmt.Errorf("Notes Web Push: %w", err)
		}
		options.Client = client
	}
	return app.ConfigureWebPush(cipher, options)
}
