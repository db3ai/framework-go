package notes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/events"
	"github.com/db3ai/framework-go/websocket"
)

const notesSessionPath = "/ws/notes/session"
const notesPublishPath = "/_internal/realtime/publish"

// noteCreated identifies a note that has committed under its current owner.
type noteCreated struct {
	owner string
	id    string
}

// notesSocketOptions applies portable Notes overrides before the Hub validates related limits.
func notesSocketOptions(origin string) (websocket.Options, error) {
	options := websocket.Options{Origins: []string{origin}, MaxPublicConnections: 64}
	input := os.Getenv("DB3_NOTES_WEBSOCKET_LIMITS")
	if input == "" {
		return options, nil
	}
	var values map[string]int64
	if err := json.Unmarshal([]byte(input), &values); err != nil || values == nil {
		return options, errors.New("DB3_NOTES_WEBSOCKET_LIMITS requires a JSON object of integer limits")
	}
	if _, setsTotal := values["maxConnections"]; setsTotal {
		options.MaxPublicConnections = 0
	}
	counts := map[string]*int{
		"maxConnections": &options.MaxConnections, "maxPublicConnections": &options.MaxPublicConnections,
		"maxPublicConnectionsPerSource": &options.MaxPublicConnectionsPerSource,
		"maxPayloadBytes":               &options.MaxPayloadBytes, "maxBufferedBytes": &options.MaxBufferedBytes,
		"maxPendingMessages": &options.MaxPendingMessages, "maxPendingSends": &options.MaxPendingSends,
	}
	durations := map[string]*time.Duration{
		"authTimeoutMs": &options.AuthenticateTimeout, "heartbeatMs": &options.Heartbeat,
		"shutdownTimeoutMs": &options.ShutdownTimeout,
	}
	for name, value := range values {
		switch {
		case counts[name] != nil && value > 0 && value <= (1<<53)-1 && int64(int(value)) == value:
			*counts[name] = int(value)
		case durations[name] != nil && value > 0 && value <= (1<<31)-1:
			*durations[name] = time.Duration(value) * time.Millisecond
		default:
			return options, fmt.Errorf("invalid Notes WebSocket limit %q", name)
		}
	}
	return options, nil
}

// configureRealtime mounts private channels over the same durable sessions and owned queries as HTTP.
func (app *HTTP) configureRealtime() error {
	options, err := notesSocketOptions(app.origin)
	if err != nil {
		return err
	}
	hub, err := websocket.New(options)
	if err != nil {
		return err
	}
	account, err := websocket.DefineChannel("notes:{ownerId}", func(_ context.Context, access websocket.ChannelAccess) bool {
		return access.UserID == access.Params["ownerId"]
	})
	if err != nil {
		return err
	}
	note, err := websocket.DefineChannel("note:{noteId}", func(ctx context.Context, access websocket.ChannelAccess) bool {
		id := access.Params["noteId"]
		if !db.ValidID(id) {
			return false
		}
		_, err := app.notes.Find(ctx, access.UserID, id)
		return err == nil
	})
	if err != nil {
		return err
	}
	conversation, err := websocket.DefineChannel("ai:conversation:{conversationId}:{view}", app.authorizeConversationChannel)
	if err != nil {
		return err
	}
	session := websocket.Endpoint{
		// Resolve the same durable identity used by the HTTP session boundary.
		Verify: func(ctx context.Context, token string) (string, error) {
			user, err := app.users.Authenticate(ctx, token)
			if errors.Is(err, auth.ErrSession) {
				return "", nil
			}
			return user.ID, err
		},
		// Read credentials from the session cookie on the original upgrade request.
		ResolveToken: func(request *http.Request) string {
			cookie, err := request.Cookie(sessionCookie)
			if err != nil {
				return ""
			}
			return cookie.Value
		},
	}
	notes := session
	notes.Channels = []websocket.Channel{account, note, conversation}
	handler, err := hub.Handler("/ws/notes", notes)
	if err != nil {
		return err
	}
	// Register the account's trusted group and its view of local presence at open time.
	session.Open = func(ctx context.Context, socket websocket.Socket) error {
		return openNotesSession(ctx, hub, socket)
	}
	presence, err := hub.Handler(notesSessionPath, session)
	if err != nil {
		return err
	}
	session.Open = openInboxSocket
	inbox, err := hub.Handler("/ws/inbox", session)
	if err != nil {
		return err
	}
	app.rooms, err = newNotesRooms(app, hub, session)
	if err != nil {
		return err
	}
	app.sockets, app.socketHandler, app.sessionSocket, app.inboxSocket = hub, handler, presence, inbox
	events.Listen(app.events, func(ctx context.Context, event noteCreated) error {
		publishNoteChange(ctx, hub, event.owner, event.id, "created")
		return nil
	})
	app.conversationUpdates = newConversationPublisher(hub)
	app.conversations.Observe(app.conversationUpdates.enqueue)
	return nil
}

// WithRealtimeRelay installs an optional private HTTP receiver and a worker's trusted target.
func (app *HTTP) WithRealtimeRelay(token, target string) (*HTTP, error) {
	return app.withRealtimeRelay(token, target, false)
}

// WithWebRealtimeRelay keeps browser publications local while sharing committed worker and stop notices with a private relay.
func (app *HTTP) WithWebRealtimeRelay(token, target string) (*HTTP, error) {
	return app.withRealtimeRelay(token, target, true)
}

// withRealtimeRelay configures the local receiver and the optional outbound role-specific relay.
func (app *HTTP) withRealtimeRelay(token, target string, web bool) (*HTTP, error) {
	receiver, err := app.sockets.PublishReceiver(notesPublishPath, token)
	if err != nil {
		return nil, err
	}
	copy := *app
	copy.relayHandler = receiver
	if target != "" {
		publisher, err := websocket.NewPublisher(target, token)
		if err != nil {
			return nil, err
		}
		copy.workerControl, err = newConversationControl(target, token)
		if err != nil {
			return nil, err
		}
		if !web {
			copy.previewSender = publisher
		}
	}
	if web || target == "" {
		copy.controlSocket, err = copy.serveConversationControl(token)
		if err != nil {
			return nil, err
		}
		if copy.webhooks != nil {
			copy.webhooks = copy.webhooks.WithWorkSignal(copy.notifySQLWork)
		}
	}
	copy.conversationUpdates.setRemote(copy.previewSender)
	return &copy, nil
}

// notifySQLWork wakes authenticated workers only after a Notes delivery commits.
func (app *HTTP) notifySQLWork(ctx context.Context) {
	if app.controlSocket == nil {
		return
	}
	delivery, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	if _, err := app.sockets.PublishMembers(delivery, notesControlGroup, map[string]string{"type": notesWorkReady}); err != nil {
		log.Print("could not notify workers of committed Notes work")
	}
	app.forwardControlNotice(ctx, notesWorkReady, notesWorkSignalled)
}

// PublishPreviewReady invalidates the saved receipt after the Redis worker finishes its lease.
func (app *HTTP) PublishPreviewReady(ctx context.Context, input PreviewRequest, previewID string) {
	const event = "preview.ready"
	channel := "note:" + input.NoteID
	data := map[string]string{"previewId": previewID}
	var err error
	if app.previewSender == nil {
		_, err = app.sockets.Publish(ctx, channel, event, data)
	} else {
		err = app.previewSender.Publish(ctx, channel, event, data)
	}
	if err != nil {
		log.Print("could not publish committed Notes preview result")
	}
}

// openNotesSession projects only the recipient's authenticated connection count and joins its private group.
func openNotesSession(ctx context.Context, hub *websocket.Hub, socket websocket.Socket) error {
	userID := socket.Access.UserID
	if _, err := socket.Join("notes-session:" + userID); err != nil {
		return err
	}
	lifetime := socket.Context()
	updates := hub.OnPresence(lifetime, notesSessionPath)
	last := 0
	// Re-read the authenticated user's count and suppress changes belonging to other accounts.
	sendPresence := func(ctx context.Context) {
		for _, user := range hub.Presence(notesSessionPath) {
			if user.UserID == userID && user.Connections != last {
				last = user.Connections
				socket.Send(ctx, map[string]any{"type": "presence", "users": []websocket.Presence{user}})
				return
			}
		}
	}
	sendPresence(ctx)
	go func() {
		for range updates {
			sendPresence(lifetime)
		}
	}()
	return nil
}

// publishNoteChange invalidates authorized snapshots after the database write commits.
func publishNoteChange(ctx context.Context, sockets *websocket.Hub, owner, id, operation string) {
	ctx = context.WithoutCancel(ctx)
	data := map[string]string{"noteId": id, "operation": operation}
	for _, channel := range []string{"notes:" + owner, "note:" + id} {
		if _, err := sockets.Publish(ctx, channel, "changed", data); err != nil {
			log.Print("could not publish committed Notes change")
		}
	}
	if _, err := sockets.PublishMembers(ctx, "notes-session:"+owner, map[string]any{"type": "notes.changed", "data": data}); err != nil {
		log.Print("could not publish committed Notes session change")
	}
}
