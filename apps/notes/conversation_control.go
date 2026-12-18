package notes

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"net/url"
	"time"

	transport "github.com/coder/websocket"
	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/websocket"
)

const notesControlPath = "/_internal/realtime/control"
const notesControlGroup = "notes-ai-control"
const notesStopChanged = "ai.stop.changed"
const notesStopSignalled = "ai.stop.signalled"
const notesQueueReady = "ai.queue.ready"
const notesQueueSignalled = "ai.queue.signalled"
const notesSummaryReady = "notes.workspace-summary.ready"
const notesSummarySignalled = "notes.workspace-summary.signalled"
const notesWorkReady = "notes.queue.ready"
const notesWorkSignalled = "notes.queue.signalled"

// serveConversationControl broadcasts data-free wake-ups to authenticated web and worker processes.
func (app *HTTP) serveConversationControl(token string) (http.Handler, error) {
	expected := sha256.Sum256([]byte(token))
	// Relays an already committed change to the connected worker processes.
	publish := func(ctx context.Context, notice string) error {
		delivery, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		_, err := app.sockets.PublishMembers(delivery, notesControlGroup, map[string]string{"type": notice})
		return err
	}
	handler, err := app.sockets.Handler(notesControlPath, websocket.Endpoint{
		Mode: websocket.Token,
		// Only the configured relay credential can join the worker group.
		Verify: func(_ context.Context, token string) (string, error) {
			supplied := sha256.Sum256([]byte(token))
			if subtle.ConstantTimeCompare(supplied[:], expected[:]) != 1 {
				return "", nil
			}
			return notesControlGroup, nil
		},
		// Reconcile missed stops and pending work after joining the live signal group.
		Open: func(ctx context.Context, socket websocket.Socket) error {
			if _, err := socket.Join(notesControlGroup); err != nil {
				return err
			}
			socket.Send(ctx, map[string]string{"type": notesStopChanged})
			return nil
		},
		// Accepts only recognized data-free notices on the authenticated relay connection.
		Message: func(ctx context.Context, socket websocket.Socket, data json.RawMessage) error {
			var notice struct {
				Type string `json:"type"`
			}
			if json.Unmarshal(data, &notice) != nil {
				return nil
			}
			var acknowledgement string
			switch notice.Type {
			case notesStopChanged:
				acknowledgement = notesStopSignalled
			case notesQueueReady:
				acknowledgement = notesQueueSignalled
			case notesSummaryReady:
				if app.workspaceSummary != nil {
					app.workspaceSummary.signal()
				}
				acknowledgement = notesSummarySignalled
			case notesWorkReady:
				acknowledgement = notesWorkSignalled
			default:
				return nil
			}
			if err := publish(ctx, notice.Type); err != nil {
				return err
			}
			if notice.Type == notesStopChanged && !app.watchConversationNotice(ctx, notice.Type, false) {
				return errors.New("cannot reconcile the committed Notes stop")
			}
			if !socket.Send(ctx, map[string]string{"type": acknowledgement}) {
				return errors.New("cannot acknowledge the Notes control notice")
			}
			return nil
		},
	})
	if err != nil {
		return nil, err
	}
	app.conversations.ObserveSignals(ai.ConversationSignals{
		// Wakes local recipients and forwards a committed stop to the shared relay, when configured.
		Stopped: func(ctx context.Context) {
			_ = publish(ctx, notesStopChanged)
			app.forwardControlNotice(ctx, notesStopChanged, notesStopSignalled)
		},
		// Makes admitted assistant jobs visible to workers attached to either relay.
		QueueReady: func(ctx context.Context, name string) {
			if name == noteAssistantQueue {
				_ = publish(ctx, notesQueueReady)
				app.forwardControlNotice(ctx, notesQueueReady, notesQueueSignalled)
			}
		},
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.Header.Values("Origin")) != 0 {
			http.Error(w, http.StatusText(http.StatusForbidden), http.StatusForbidden)
			return
		}
		handler.ServeHTTP(w, r)
	}), nil
}

// RunWebRealtimeControl listens for other replicas' committed stops for the lifetime of a web role.
func (app *HTTP) RunWebRealtimeControl(ctx context.Context) {
	if app.workerControl != nil {
		app.workerControl.run(ctx, app.watchConversationNotice)
	}
}

// forwardControlNotice delivers a committed change without changing the originating HTTP result.
func (app *HTTP) forwardControlNotice(ctx context.Context, name, acknowledgement string) {
	if app.workerControl == nil {
		return
	}
	delivery, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	if err := app.workerControl.notify(delivery, name, acknowledgement); err != nil {
		log.Print("could not forward committed Notes control notice")
	}
}

// conversationControl reuses the configured realtime relay origin for control notifications.
type conversationControl struct {
	target string
	token  string
	client *http.Client
}

// newConversationControl derives the private socket from the validated publisher origin.
func newConversationControl(target, token string) (*conversationControl, error) {
	address, err := url.Parse(target)
	if err != nil {
		return nil, err
	}
	scheme := "ws"
	if address.Scheme == "https" {
		scheme = "wss"
	}
	control := url.URL{Scheme: scheme, Host: address.Host, Path: notesControlPath}
	client := &http.Client{CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	return &conversationControl{target: control.String(), token: token, client: client}, nil
}

// withWorkerControl owns the subscriber for the duration of a worker and joins it on exit.
func withWorkerControl(ctx context.Context, control *conversationControl, observe func(context.Context, string, bool) bool, work func(context.Context) error) error {
	if control == nil {
		return work(ctx)
	}
	controlContext, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		control.run(controlContext, observe)
	}()
	defer func() {
		cancel()
		<-done
	}()
	return work(ctx)
}

// run reconnects only after a lost control connection. No SQL work runs while the link is idle.
func (control *conversationControl) run(ctx context.Context, observe func(context.Context, string, bool) bool) {
	backoff := 250 * time.Millisecond
	for ctx.Err() == nil {
		if control.follow(ctx, observe) {
			backoff = 250 * time.Millisecond
		}
		pause := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			pause.Stop()
			return
		case <-pause.C:
			backoff = min(backoff*2, 4*time.Second)
		}
	}
}

// follow authenticates the socket and gives the worker its first and subsequent wake-ups.
// A failed reconciliation reconnects and retries from durable state.
func (control *conversationControl) follow(ctx context.Context, observe func(context.Context, string, bool) bool) bool {
	handshake, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	socket, err := control.connect(handshake)
	if err != nil {
		return false
	}
	defer socket.CloseNow()
	first, err := readControlNotice(handshake, socket)
	if err != nil || !observe(handshake, first, true) {
		return false
	}
	cancel()
	for {
		notice, err := readControlNotice(ctx, socket)
		if err != nil || !observe(ctx, notice, false) {
			return true
		}
	}
}

// connect verifies the control handshake before accepting or sending notices.
func (control *conversationControl) connect(ctx context.Context) (*transport.Conn, error) {
	socket, _, err := transport.Dial(ctx, control.target, &transport.DialOptions{HTTPClient: control.client})
	if err != nil {
		return nil, errors.New("Notes worker relay is unavailable")
	}
	socket.SetReadLimit(1024)
	credentials, _ := json.Marshal(map[string]string{"type": "authenticate", "token": control.token})
	if socket.Write(ctx, transport.MessageText, credentials) != nil {
		socket.CloseNow()
		return nil, errors.New("could not authenticate with the Notes worker relay")
	}
	kind, ready, err := socket.Read(ctx)
	var acknowledgement struct {
		Type string `json:"type"`
	}
	if err != nil || kind != transport.MessageText || json.Unmarshal(ready, &acknowledgement) != nil || acknowledgement.Type != "ready" {
		socket.CloseNow()
		return nil, errors.New("Notes worker relay did not confirm authentication")
	}
	return socket, nil
}

// readControlNotice decodes one authenticated worker broadcast.
func readControlNotice(ctx context.Context, socket *transport.Conn) (string, error) {
	kind, payload, err := socket.Read(ctx)
	if err != nil || kind != transport.MessageText {
		return "", errors.New("Notes worker control connection closed")
	}
	var notice struct {
		Type string `json:"type"`
		Data struct {
			Type string `json:"type"`
		} `json:"data"`
	}
	if json.Unmarshal(payload, &notice) != nil || notice.Type != "message" {
		return "", errors.New("invalid Notes worker control notice")
	}
	return notice.Data.Type, nil
}

// notifySummary submits a data-free hint and waits for the relay's acknowledgement.
func (control *conversationControl) notifySummary(ctx context.Context) error {
	return control.notify(ctx, notesSummaryReady, notesSummarySignalled)
}

// notify sends the selected committed-work hint over the existing authenticated socket.
func (control *conversationControl) notify(ctx context.Context, name, acknowledgement string) error {
	socket, err := control.connect(ctx)
	if err != nil {
		return err
	}
	defer socket.CloseNow()
	message, err := json.Marshal(map[string]any{"type": "message", "data": map[string]string{"type": name}})
	if err != nil {
		return err
	}
	if err := socket.Write(ctx, transport.MessageText, message); err != nil {
		return err
	}
	for {
		notice, err := readControlNotice(ctx, socket)
		if err != nil || notice == acknowledgement {
			return err
		}
	}
}
