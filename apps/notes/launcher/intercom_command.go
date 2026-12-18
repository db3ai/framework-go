package launcher

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/intercom"
	browserURL "github.com/nlnwa/whatwg-url/url"
)

const intercomHelp = "notes:intercom < notification.json"

// intercomInput selects one saved recipient and exactly one provider operation.
type intercomInput struct {
	Mode      string            `json:"mode"`
	UserID    string            `json:"userId"`
	EventName *string           `json:"eventName"`
	Metadata  json.RawMessage   `json:"metadata"`
	Message   *intercom.Message `json:"message"`
}

// runIntercomCommand sends a single operator-selected test without opening a public listener.
func runIntercomCommand(args []string) error {
	if len(args) == 1 && args[0] == "--help" {
		_, err := fmt.Fprintln(os.Stdout, intercomHelp)
		return err
	}
	if len(args) != 0 {
		return errors.New(intercomHelp)
	}
	input, metadata, err := readIntercomNotification()
	if err != nil {
		return err
	}
	recipient, err := intercomRecipient(input.UserID)
	if err != nil {
		return err
	}
	options, err := intercomOptions(input.Mode)
	if err != nil {
		return err
	}
	client, err := intercom.New(options)
	if err != nil {
		return err
	}
	ctx := context.Background()
	result := map[string]string{"status": "accepted", "mode": input.Mode}
	if input.Mode == "event" {
		err = client.Send(ctx, recipient.ID, *input.EventName, metadata)
	} else {
		if input.Message.Action != nil {
			if err := checkIntercomAction(input.Message.Action.Href); err != nil {
				return err
			}
		}
		var acceptance intercom.Acceptance
		acceptance, err = client.SendMessage(ctx, recipient.ID, *input.Message)
		result["id"] = acceptance.ID
	}
	if err != nil {
		var refusal *intercom.DeliveryError
		if errors.As(err, &refusal) {
			return refusal
		}
		return errors.New("Intercom could not accept the test.")
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

// readIntercomNotification reads one bounded JSON operation without putting content in argv.
func readIntercomNotification() (intercomInput, intercom.Metadata, error) {
	var input intercomInput
	var metadata intercom.Metadata
	const limit = 96 * 1024
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, limit+1))
	if err != nil || len(raw) > limit {
		return input, nil, errors.New("Provide one Intercom notification JSON object within 96 KiB.")
	}
	invalid := errors.New("Choose one saved user and provide valid Intercom test content.")
	if json.Unmarshal(raw, &input) != nil || input.UserID == "" ||
		!(input.Mode == "event" && input.EventName != nil || input.Mode == "message" && input.Message != nil) {
		return input, nil, invalid
	}
	if input.Mode == "event" && len(input.Metadata) != 0 {
		decoder := json.NewDecoder(bytes.NewReader(input.Metadata))
		decoder.UseNumber()
		if decoder.Decode(&metadata) != nil || metadata == nil {
			return input, nil, invalid
		}
	}
	return input, metadata, nil
}

// intercomRecipient opens the Notes identity store and verifies the selected account exists.
func intercomRecipient(id string) (auth.User, error) {
	pool, closeDatabase, err := openDatabase()
	if err != nil {
		return auth.User{}, err
	}
	defer closeDatabase()
	identities, err := auth.New(pool, 7*24*time.Hour)
	if err != nil {
		return auth.User{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	recipient, found, err := identities.FindUser(ctx, id)
	if err == nil && !found {
		err = errors.New("The selected Notes user does not exist.")
	}
	return recipient, err
}

// intercomOptions reads server-only credentials and a bounded optional deadline.
func intercomOptions(mode string) (intercom.Options, error) {
	options := intercom.Options{AccessToken: os.Getenv("INTERCOM_ACCESS_TOKEN"), AdminID: os.Getenv("INTERCOM_ADMIN_ID")}
	if options.AccessToken == "" || mode == "message" && options.AdminID == "" {
		return options, errors.New("Intercom delivery is not configured for this test.")
	}
	if value, set := os.LookupEnv("INTERCOM_TIMEOUT_MS"); set {
		milliseconds, err := strconv.ParseUint(value, 10, 16)
		if err != nil || milliseconds < 1 || milliseconds > 30000 {
			return options, errors.New("Intercom timeout must be between 1 and 30000 milliseconds.")
		}
		options.Timeout = time.Duration(milliseconds) * time.Millisecond
	}
	if path := os.Getenv("INTERCOM_EXTRA_CA_FILE"); path != "" {
		client, err := providerHTTPClient(path)
		if err != nil {
			return options, err
		}
		options.Transport = client.Transport
	}
	return options, nil
}

// checkIntercomAction ensures the operator's link points at the Notes browser origin.
func checkIntercomAction(href string) error {
	invalid := errors.New("Use an absolute link to this Notes application.")
	origin, err := browserURL.Parse(defaultEnvironment("APP_ORIGIN", "http://127.0.0.1:3000"))
	if err != nil {
		return invalid
	}
	action, err := browserURL.Parse(href)
	if err != nil || (action.Scheme() != "http" && action.Scheme() != "https") || action.Username() != "" ||
		action.Password() != "" || action.Scheme() != origin.Scheme() || action.Host() != origin.Host() {
		return invalid
	}
	return nil
}
