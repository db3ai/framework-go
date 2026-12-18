package websocket

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const publishBodyLimit = 64 * 1024

var publishPath = regexp.MustCompile(`^/[A-Za-z0-9/_-]+$`)
var publishSecret = regexp.MustCompile(`^[A-Za-z0-9_-]{32,256}$`)

type publication struct {
	Channel string `json:"channel"`
	Event   string `json:"event"`
	Data    any    `json:"data"`
}

// PublishReceiver returns an exact POST handler for a trusted worker's committed events.
// Register it on the API role's private routing surface with a dedicated shared secret.
func (hub *Hub) PublishReceiver(path, secret string) (http.Handler, error) {
	if !publishPath.MatchString(path) || strings.HasPrefix(path, "//") || !publishSecret.MatchString(secret) {
		return nil, errors.New("invalid WebSocket publisher receiver configuration")
	}
	expected := sha256.Sum256([]byte("Bearer " + secret))
	return http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if request.Method != http.MethodPost || request.URL.EscapedPath() != path {
			http.NotFound(w, request)
			return
		}
		supplied := sha256.Sum256([]byte(request.Header.Get("Authorization")))
		if len(request.Header.Values("Origin")) != 0 || len(request.Header.Values("Authorization")) != 1 ||
			subtle.ConstantTimeCompare(supplied[:], expected[:]) != 1 {
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		body := http.MaxBytesReader(w, request.Body, publishBodyLimit)
		defer body.Close()
		var input struct {
			Channel string          `json:"channel"`
			Event   string          `json:"event"`
			Data    json.RawMessage `json:"data"`
		}
		reader := json.NewDecoder(body)
		reader.DisallowUnknownFields()
		err := reader.Decode(&input)
		if err == nil {
			err = reader.Decode(new(json.RawMessage))
			if err == io.EOF {
				err = nil
			} else if err == nil {
				err = errors.New("unexpected publication data")
			}
		}
		if err != nil {
			var limit *http.MaxBytesError
			if errors.As(err, &limit) {
				http.Error(w, http.StatusText(http.StatusRequestEntityTooLarge), http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, http.StatusText(http.StatusBadRequest), http.StatusBadRequest)
			}
			return
		}
		if _, err := hub.Publish(request.Context(), input.Channel, input.Event, input.Data); err != nil {
			http.Error(w, http.StatusText(http.StatusBadRequest), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}), nil
}

// Publisher relays a named event from a separate worker to the configured API role.
type Publisher struct {
	target string
	bearer string
	client *http.Client
}

// NewPublisher configures the private receiver URL and its service secret.
func NewPublisher(target, secret string) (*Publisher, error) {
	parsed, err := url.Parse(target)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil ||
		(parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Fragment != "" || parsed.RawQuery != "" || parsed.ForceQuery ||
		!publishPath.MatchString(parsed.EscapedPath()) || !publishSecret.MatchString(secret) {
		return nil, errors.New("invalid WebSocket publisher configuration")
	}
	return &Publisher{
		target: parsed.String(), bearer: "Bearer " + secret,
		client: &http.Client{
			Timeout: 5 * time.Second,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// Publish submits one event after the worker's source transaction commits.
// A successful receiver response acknowledges the request. Clients reconcile via HTTP.
func (publisher *Publisher) Publish(ctx context.Context, channel, event string, data any) error {
	if !validChannel(channel) || event == "" || len(event) > maxChannelLength {
		return errors.New("invalid WebSocket event")
	}
	body, err := json.Marshal(publication{Channel: channel, Event: event, Data: data})
	if err != nil || len(body) > publishBodyLimit {
		return errors.New("WebSocket publication exceeds its JSON payload limits")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, publisher.target, bytes.NewReader(body))
	if err != nil {
		return errors.New("could not build the WebSocket publication request")
	}
	request.Header.Set("Authorization", publisher.bearer)
	request.Header.Set("Content-Type", "application/json")
	reply, err := publisher.client.Do(request)
	if err != nil {
		return errors.New("WebSocket publication receiver is unavailable")
	}
	defer reply.Body.Close()
	if reply.StatusCode < http.StatusOK || reply.StatusCode >= http.StatusMultipleChoices {
		return errors.New("WebSocket publication receiver rejected the event")
	}
	return nil
}
