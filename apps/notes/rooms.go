package notes

import (
	"context"
	"database/sql"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/websocket"
)

const studioJoinPath = "/api/rooms/studio/join"

// notesRooms holds the reference app's collaboration endpoints and bounded studio-code admissions.
type notesRooms struct {
	handlers   map[string]http.Handler
	studioCode string
	mu         sync.Mutex
	admissions map[string]roomWindow
	sweepAfter time.Time
}

// roomWindow measures actions over a fixed interval beginning with the first action.
type roomWindow struct {
	until time.Time
	count int
}

// take starts a new window when needed and records an action within its fixed bound.
func (window *roomWindow) take(now time.Time, duration time.Duration, limit int) bool {
	if !now.Before(window.until) {
		*window = roomWindow{until: now.Add(duration)}
	}
	if window.count >= limit {
		return false
	}
	window.count++
	return true
}

// roomMember holds transient state for an admitted connection.
type roomMember struct {
	participant roomParticipant
	rate        roomWindow
	leave       func()
}

// notesRoom serializes history handoff, committed edits and presence locally.
type notesRoom struct {
	name    string
	pool    *sql.DB
	hub     *websocket.Hub
	mu      sync.Mutex
	members map[string]*roomMember
}

// newNotesRooms applies the lobby, session and studio-grant policies to the existing WebSocket hub.
func newNotesRooms(app *HTTP, hub *websocket.Hub, session websocket.Endpoint) (*notesRooms, error) {
	code, exists := os.LookupEnv("DEMO_ROOM_CODE")
	if !exists {
		code = "draw-together"
	}
	rooms := &notesRooms{handlers: make(map[string]http.Handler), studioCode: code, admissions: make(map[string]roomWindow)}
	for _, name := range []string{"lobby", "members", "studio"} {
		room := &notesRoom{name: name, pool: app.pool, hub: hub, members: make(map[string]*roomMember)}
		endpoint := session
		if name == "lobby" {
			endpoint = websocket.Endpoint{Mode: websocket.Public}
		}
		if name == "studio" {
			endpoint.Authorize = func(ctx context.Context, access websocket.Access) bool {
				return hasStudioGrant(ctx, app.pool, access.UserID)
			}
		}
		// Resolve a name using the same cookie and identity already approved by the endpoint.
		accountName := func(ctx context.Context, socket websocket.Socket) string {
			if socket.Access.UserID == "" {
				return ""
			}
			user, _ := app.users.Authenticate(ctx, session.ResolveToken(socket.Access.Request))
			return user.Name
		}
		endpoint.Open = func(ctx context.Context, socket websocket.Socket) error {
			return room.open(ctx, socket, accountName(ctx, socket))
		}
		endpoint.Message = func(ctx context.Context, socket websocket.Socket, raw json.RawMessage) error {
			command, valid := parseRoomCommand(raw)
			if !valid {
				socket.Close()
				return nil
			}
			var name string
			if command.kind == "profile" {
				name = accountName(ctx, socket)
			}
			return room.message(ctx, socket, command, name)
		}
		endpoint.Closed = room.closed
		path := "/ws/rooms/" + name
		handler, err := hub.Handler(path, endpoint)
		if err != nil {
			return nil, err
		}
		rooms.handlers[path] = handler
	}
	return rooms, nil
}

// mount registers the sockets and the same-origin studio grant route.
func (rooms *notesRooms) mount(app *HTTP, mux *http.ServeMux) {
	for path, handler := range rooms.handlers {
		mux.Handle("GET "+path, handler)
	}
	mux.HandleFunc("POST "+studioJoinPath, app.requireUser(app.joinStudioRoom))
}

// joinStudioRoom accepts bounded attempts from the transport peer and records a durable grant.
func (app *HTTP) joinStudioRoom(w http.ResponseWriter, request *http.Request, user auth.User) {
	source, _, err := net.SplitHostPort(request.RemoteAddr)
	if err != nil {
		source = request.RemoteAddr
	}
	if !app.rooms.admit(source, time.Now()) {
		w.Header().Set("Retry-After", "60")
		writeError(w, http.StatusTooManyRequests, "Too many room code attempts.")
		return
	}
	var input map[string]json.RawMessage
	if !readJSON(w, request, &input, 32<<10) || len(input) != 1 {
		writeError(w, http.StatusBadRequest, "Invalid room code.")
		return
	}
	code, valid := roomString(input["code"])
	if !valid || utf8.RuneCountInString(code) > 128 {
		writeError(w, http.StatusBadRequest, "Invalid room code.")
		return
	}
	if code != app.rooms.studioCode {
		writeError(w, http.StatusForbidden, "Incorrect room code.")
		return
	}
	if err := app.saveStudioGrant(request.Context(), user.ID); err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]bool{"ok": true})
}

// admit bounds the room code attempt table and reclaims expired sources on demand.
func (rooms *notesRooms) admit(source string, now time.Time) bool {
	rooms.mu.Lock()
	defer rooms.mu.Unlock()
	if !now.Before(rooms.sweepAfter) {
		for source, window := range rooms.admissions {
			if !now.Before(window.until) {
				delete(rooms.admissions, source)
			}
		}
		rooms.sweepAfter = now.Add(time.Minute)
	}
	window, exists := rooms.admissions[source]
	if !exists && len(rooms.admissions) >= 10_000 {
		return false
	}
	allowed := window.take(now, time.Minute, 10)
	rooms.admissions[source] = window
	return allowed
}

// open delivers the committed snapshot before allowing any live broadcast into the same connection.
func (room *notesRoom) open(ctx context.Context, socket websocket.Socket, accountName string) error {
	room.mu.Lock()
	defer room.mu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	contents, err := openRoomRecord(ctx, room.pool, room.name)
	if err != nil {
		return err
	}
	id := socket.Access.ID
	if !socket.Send(ctx, map[string]any{"type": "history-start", "id": id, "messages": []roomChat{}}) {
		return nil
	}
	for _, message := range contents.Messages {
		if !socket.Send(ctx, map[string]any{"type": "chat", "message": message}) {
			return nil
		}
	}
	for _, stroke := range contents.Strokes {
		if !socket.Send(ctx, map[string]any{"type": "stroke", "stroke": stroke}) {
			return nil
		}
	}
	if !socket.Send(ctx, map[string]string{"type": "history-end"}) {
		return nil
	}
	leave, err := socket.Join("room:" + room.name)
	if err != nil {
		return err
	}
	participant := roomParticipant{ID: id, Name: accountName, Color: "#6366f1"}
	if socket.Access.UserID != "" {
		participant.UserID = &socket.Access.UserID
	}
	if participant.Name == "" {
		participant.Name = "Guest " + id[:4]
	}
	room.members[id] = &roomMember{participant: participant, leave: leave}
	participants := make([]roomParticipant, 0, len(room.members))
	for _, member := range room.members {
		participants = append(participants, member.participant)
	}
	if !socket.Send(ctx, map[string]any{"type": "presence", "participants": participants}) {
		return nil
	}
	if err := room.publish(ctx, map[string]any{"type": "joined", "name": participant.Name}); err != nil {
		return err
	}
	return room.publish(ctx, map[string]any{"type": "presence-upsert", "participant": participant})
}

// message updates transient presence or commits an attributed edit under the room's ordering lock.
func (room *notesRoom) message(ctx context.Context, socket websocket.Socket, command roomCommand, accountName string) error {
	room.mu.Lock()
	defer room.mu.Unlock()
	member := room.members[socket.Access.ID]
	if member == nil || ctx.Err() != nil {
		return nil
	}
	if !member.rate.take(time.Now(), time.Second, 30) {
		socket.Close()
		return nil
	}
	switch command.kind {
	case "profile":
		member.participant.Color = command.color
		if accountName != "" {
			member.participant.Name = accountName
		} else if member.participant.UserID == nil {
			member.participant.Name = command.name
		}
		return room.publish(ctx, map[string]any{"type": "presence-upsert", "participant": member.participant})
	case "cursor":
		member.participant.Cursor = command.point
		return room.publish(ctx, map[string]any{"type": "cursor", "id": socket.Access.ID, "point": command.point})
	}
	return room.commit(ctx, socket, command, member.participant.Name)
}

// commit makes history visible to a replacement API before notifying admitted room members.
func (room *notesRoom) commit(ctx context.Context, socket websocket.Socket, command roomCommand, author string) error {
	id, err := newRoomEventID()
	if err != nil {
		return err
	}
	var event map[string]any
	committed, err := updateRoomRecord(ctx, room.pool, room.name, func(contents *roomContents) bool {
		if command.kind == "chat" {
			message := roomChat{ID: id, Author: author, Text: command.text, At: time.Now().UTC().Format("2006-01-02T15:04:05.000Z")}
			if len(contents.Messages) == 50 {
				contents.Messages = contents.Messages[1:]
			}
			contents.Messages = append(contents.Messages, message)
			event = map[string]any{"type": "chat", "message": message}
			return true
		}
		if len(contents.Strokes) == 500 {
			return false
		}
		stroke := roomStroke{ID: id, Author: author, Color: command.color, Points: command.points}
		contents.Strokes = append(contents.Strokes, stroke)
		event = map[string]any{"type": "stroke", "stroke": stroke}
		return true
	})
	if err != nil {
		return err
	}
	if !committed {
		socket.Send(ctx, map[string]string{"type": "error", "message": "This demo board has reached its 500-stroke limit."})
		return nil
	}
	delivery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return room.publish(delivery, event)
}

// closed removes the departing tab before publishing the scoped presence change.
func (room *notesRoom) closed(socket websocket.Closed) {
	room.mu.Lock()
	defer room.mu.Unlock()
	member := room.members[socket.ID]
	if member == nil {
		return
	}
	member.leave()
	delete(room.members, socket.ID)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = room.publish(ctx, map[string]string{"type": "left", "name": member.participant.Name})
	_ = room.publish(ctx, map[string]string{"type": "presence-remove", "id": socket.ID})
}

// publish uses trusted room membership and the hub's fresh recipient authorization.
func (room *notesRoom) publish(ctx context.Context, event any) error {
	_, err := room.hub.PublishMembers(ctx, "room:"+room.name, event)
	return err
}
