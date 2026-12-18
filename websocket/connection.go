package websocket

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"sync/atomic"
	"time"
	"unicode/utf8"

	transport "github.com/coder/websocket"

	"github.com/db3ai/framework-go/requestcontext"
)

// Access describes a fresh identity check and the original upgrade request.
// UserID is set only for sessions. PrincipalID is set only for service tokens.
type Access struct {
	ID          string
	UserID      string
	PrincipalID string
	Principal   *Principal
	Request     *http.Request
}

// Principal contains a stable service ID and fresh app-owned claims for an action.
type Principal struct {
	ID     string
	Claims any
}

// Endpoint contains the application policy and controller actions for one socket path.
// Returning an error from an action closes the socket with a generic server status.
type Endpoint struct {
	Mode   Mode
	Verify Verify
	// Authenticate supplies a principal and optional claims for a token endpoint.
	// An invalid service token returns a nil principal. Token endpoints may use Verify for an ID only.
	Authenticate func(context.Context, string, *http.Request) (*Principal, error)
	ResolveToken func(*http.Request) string
	Authorize    func(context.Context, Access) bool
	Channels     []Channel
	Open         func(context.Context, Socket) error
	Parse        func(json.RawMessage) (json.RawMessage, error)
	Message      func(context.Context, Socket, json.RawMessage) error
	Closed       func(Closed)
}

// Closed contains only identity and status metadata for a completed socket.
type Closed struct {
	ID          string
	UserID      string
	PrincipalID string
	Code        int
}

// Socket represents an authenticated connection during a controller action.
type Socket struct {
	Access Access
	conn   *connection
}

// Context returns the connection lifetime. It is canceled on disconnect, revocation or shutdown.
func (socket Socket) Context() context.Context {
	return socket.conn.ctx
}

// Send accepts a direct JSON message for delivery after rechecking identity and endpoint access.
func (socket Socket) Send(ctx context.Context, data any) bool {
	return socket.SendIf(ctx, data, nil)
}

// SendIf also checks the current application resource policy before sending.
func (socket Socket) SendIf(ctx context.Context, data any, allowed func(context.Context, Access) bool) bool {
	return socket.conn.deliver(ctx, func(ctx context.Context, access Access) bool {
		if allowed != nil && !allowed(ctx, access) {
			return false
		}
		return socket.conn.write(ctx, dataFrame{frame: frame{Type: "message"}, Data: data})
	})
}

// Close disconnects the client with a policy violation and cancels its actions.
func (socket Socket) Close() {
	socket.conn.stop(transport.StatusPolicyViolation)
}

type frame struct {
	Type    string `json:"type"`
	Channel string `json:"channel,omitempty"`
	Event   string `json:"event,omitempty"`
}

type dataFrame struct {
	frame
	Data any `json:"data"`
}

type incoming struct {
	Type  string          `json:"type"`
	Token string          `json:"token"`
	Data  json.RawMessage `json:"data"`
}

type connection struct {
	hub      *Hub
	path     string
	endpoint Endpoint
	request  *http.Request
	socket   *transport.Conn
	wire     net.Conn
	ctx      context.Context
	cancel   context.CancelFunc
	id       string
	identity string
	token    string

	gate          chan struct{}
	pendingSends  atomic.Int64
	incoming      frameQueue
	outgoing      frameQueue
	closing       atomic.Bool
	stopped       chan struct{}
	closeCode     transport.StatusCode
	subscriptions map[string]*subscription // Guarded by Hub.mu.
	memberships   map[string]*membership   // Guarded by Hub.mu.
	presenceUser  string                   // Guarded by Hub.mu.
}

// newConnection starts a lifecycle independent of HTTP request deadlines after upgrade.
func newConnection(hub *Hub, path string, endpoint Endpoint, request *http.Request, socket *transport.Conn, wire net.Conn) *connection {
	ctx, cancel := context.WithCancel(context.WithoutCancel(requestcontext.Bind(request.Context(), nil)))
	var id [16]byte
	_, _ = rand.Read(id[:])
	return &connection{
		hub: hub, path: path, endpoint: endpoint, request: request.Clone(ctx), socket: socket, wire: wire, ctx: ctx,
		cancel: cancel, id: hex.EncodeToString(id[:]), gate: make(chan struct{}, 1),
		incoming: newFrameQueue(), outgoing: newFrameQueue(),
		stopped: make(chan struct{}), subscriptions: make(map[string]*subscription),
	}
}

// run executes controller actions in order while independent wire loops handle I/O.
func (connection *connection) run() {
	connection.socket.SetReadLimit(int64(connection.hub.options.MaxPayloadBytes))
	timer := time.AfterFunc(connection.hub.options.AuthenticateTimeout, func() {
		connection.stop(4401)
	})
	defer timer.Stop()
	readerDone, writerDone := make(chan struct{}), make(chan struct{})
	go connection.readFrames(readerDone)
	go connection.flushFrames(writerDone)
	defer func() {
		connection.stop(transport.StatusInternalError)
		<-connection.stopped
		<-readerDone
		<-writerDone
		connection.finish()
	}()
	ready := false
	for {
		next, ok := connection.incoming.next(connection.ctx)
		if !ok || connection.ctx.Err() != nil {
			return
		}
		ready = connection.handle(next.payload, ready, timer)
		connection.incoming.release(next)
	}
}

// readFrames receives text in wire order without blocking control traffic on controller actions.
func (connection *connection) readFrames(done chan<- struct{}) {
	defer close(done)
	for connection.ctx.Err() == nil {
		kind, body, err := connection.socket.Read(context.Background())
		if err != nil {
			connection.peerClosed(transport.CloseStatus(err))
			return
		}
		if kind != transport.MessageText {
			connection.stop(transport.StatusUnsupportedData)
			return
		}
		if !connection.incoming.add(body, 1, connection.hub.options.MaxPendingMessages) {
			connection.stop(transport.StatusPolicyViolation)
			return
		}
	}
}

// handle decodes one admitted frame and returns the controller's authentication state.
func (connection *connection) handle(body []byte, ready bool, timer *time.Timer) bool {
	if !utf8.Valid(body) || !json.Valid(body) {
		connection.stop(transport.StatusInvalidFramePayloadData)
		return ready
	}
	var input incoming
	_ = json.Unmarshal(body, &input)
	if !ready {
		if !connection.authenticate(input, timer) {
			connection.stop(transport.StatusInternalError)
			return false
		}
		go connection.heartbeat()
		return true
	}
	if input.Type != "message" || input.Data == nil {
		connection.stop(transport.StatusPolicyViolation)
		return ready
	}
	connection.action(input.Data)
	return ready
}

// authenticate resolves the first frame and sends ready before application actions.
func (connection *connection) authenticate(input incoming, timer *time.Timer) bool {
	if connection.endpoint.Mode == Public {
		if input.Type != "connect" {
			connection.stop(transport.StatusPolicyViolation)
			return false
		}
	} else {
		if input.Type != "authenticate" {
			connection.stop(4401)
			return false
		}
		connection.token = input.Token
		if connection.endpoint.Mode == Session && connection.endpoint.ResolveToken != nil {
			connection.token = connection.endpoint.ResolveToken(connection.request)
		}
		if connection.token == "" || len(connection.token) > 4096 {
			connection.stop(4401)
			return false
		}
	}
	ctx, cancel := context.WithTimeout(connection.ctx, connection.hub.options.AuthenticateTimeout)
	defer cancel()
	access, valid := connection.authorize(ctx)
	if !valid {
		return false
	}
	connection.identity = access.UserID + access.PrincipalID
	timer.Stop()
	if !connection.write(ctx, frame{Type: "ready"}) {
		return false
	}
	if access.UserID != "" {
		connection.hub.addPresence(connection, access.UserID)
	}
	if connection.endpoint.Open != nil {
		if err := connection.endpoint.Open(ctx, Socket{Access: access, conn: connection}); err != nil {
			connection.stop(transport.StatusInternalError)
			return false
		}
	}
	return true
}

// action processes private subscription commands before invoking an application message handler.
func (connection *connection) action(data json.RawMessage) {
	ctx, cancel := context.WithTimeout(connection.ctx, connection.hub.options.ActionTimeout)
	defer cancel()
	if connection.endpoint.Mode != Token && connection.channelAction(ctx, data) {
		return
	}
	access, valid := connection.authorize(ctx)
	if !valid {
		return
	}
	if connection.endpoint.Parse != nil {
		parsed, err := connection.endpoint.Parse(data)
		if err != nil {
			connection.stop(transport.StatusPolicyViolation)
			return
		}
		data = parsed
	}
	if connection.endpoint.Message != nil {
		if err := connection.endpoint.Message(ctx, Socket{Access: access, conn: connection}, data); err != nil {
			connection.stop(transport.StatusInternalError)
		}
	}
}

// authorize verifies the same identity and applies the endpoint policy to fresh access.
func (connection *connection) authorize(ctx context.Context) (Access, bool) {
	access := Access{ID: connection.id, Request: connection.request.WithContext(ctx)}
	if ctx.Err() != nil {
		return access, false
	}
	if connection.endpoint.Mode != Public {
		var id string
		var err error
		if authenticate := connection.endpoint.Authenticate; authenticate != nil {
			access.Principal, err = authenticate(ctx, connection.token, access.Request)
			if access.Principal != nil {
				id = access.Principal.ID
			}
		} else {
			id, err = connection.endpoint.Verify(ctx, connection.token)
		}
		if err != nil {
			connection.stop(transport.StatusInternalError)
			return access, false
		}
		if id == "" || (connection.identity != "" && id != connection.identity) {
			connection.stop(4401)
			return access, false
		}
		if connection.endpoint.Mode == Session {
			access.UserID = id
		} else {
			access.PrincipalID = id
			if access.Principal == nil {
				access.Principal = &Principal{ID: id}
			}
		}
	}
	if connection.endpoint.Authorize != nil && !connection.endpoint.Authorize(ctx, access) {
		connection.stop(4403)
		return access, false
	}
	return access, ctx.Err() == nil
}

// heartbeat revalidates idle sessions during transport liveness checks.
func (connection *connection) heartbeat() {
	ticks := time.NewTicker(connection.hub.options.Heartbeat)
	defer ticks.Stop()
	for {
		select {
		case <-connection.ctx.Done():
			return
		case <-ticks.C:
			ctx, cancel := context.WithTimeout(connection.ctx, connection.hub.options.ActionTimeout)
			_, valid := connection.authorize(ctx)
			if valid && connection.socket.Ping(ctx) != nil {
				connection.stop(transport.StatusGoingAway)
			}
			cancel()
			if !valid {
				connection.stop(transport.StatusGoingAway)
				return
			}
		}
	}
}

// deliver bounds pending send authorization before admitting an outbound frame.
func (connection *connection) deliver(ctx context.Context, send func(context.Context, Access) bool) bool {
	if ctx.Err() != nil || connection.ctx.Err() != nil {
		return false
	}
	count := connection.pendingSends.Add(1)
	defer connection.pendingSends.Add(-1)
	if count > int64(connection.hub.options.MaxPendingSends) {
		connection.stop(transport.StatusTryAgainLater)
		return false
	}
	attempt, cancel := context.WithTimeout(connection.ctx, connection.hub.options.ActionTimeout)
	defer cancel()
	stop := context.AfterFunc(ctx, cancel)
	defer stop()
	if !connection.lock(attempt) {
		if ctx.Err() == nil {
			connection.stop(transport.StatusTryAgainLater)
		}
		return false
	}
	defer connection.unlock()
	access, valid := connection.authorize(attempt)
	return valid && send(attempt, access)
}

// lock waits for the bounded write slot without holding the hub's shared state lock.
func (connection *connection) lock(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return false
	case connection.gate <- struct{}{}:
		return true
	}
}

// unlock releases the current action's write slot.
func (connection *connection) unlock() {
	<-connection.gate
}

// write serializes a frame before applying the outbound budgets.
func (connection *connection) write(ctx context.Context, value any) bool {
	payload, err := json.Marshal(value)
	if err != nil {
		connection.stop(transport.StatusInternalError)
		return false
	}
	return connection.writePayload(ctx, payload)
}

// writePayload admits one immutable frame within the payload and outbound byte limits.
func (connection *connection) writePayload(ctx context.Context, payload []byte) bool {
	if ctx.Err() != nil || connection.ctx.Err() != nil {
		return false
	}
	options := connection.hub.options
	if len(payload) > options.MaxPayloadBytes || !connection.outgoing.add(payload, len(payload), options.MaxBufferedBytes) {
		connection.stop(transport.StatusMessageTooBig)
		return false
	}
	return true
}

// flushFrames writes admitted frames in order, retaining their byte cost until the write returns.
func (connection *connection) flushFrames(done chan<- struct{}) {
	defer close(done)
	for {
		frame, ok := connection.outgoing.next(connection.ctx)
		if !ok || connection.ctx.Err() != nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), connection.hub.options.ActionTimeout)
		err := connection.socket.Write(ctx, transport.MessageText, frame.payload)
		cancel()
		connection.outgoing.release(frame)
		if err != nil {
			connection.stop(transport.StatusTryAgainLater)
			return
		}
	}
}

// stop prevents further actions and begins one normal close handshake.
func (connection *connection) stop(code transport.StatusCode) {
	if !connection.beginClose(code) {
		return
	}
	_ = connection.wire.SetDeadline(time.Now().Add(connection.hub.options.ShutdownTimeout))
	go func() {
		_ = connection.socket.Close(code, "")
		close(connection.stopped)
	}()
}

// peerClosed stops application work when the reader observes a completed or failed transport.
func (connection *connection) peerClosed(code transport.StatusCode) {
	if code == -1 {
		code = transport.StatusAbnormalClosure
	}
	if !connection.beginClose(code) {
		return
	}
	_ = connection.socket.CloseNow()
	close(connection.stopped)
}

// beginClose records the first terminal status and releases waiting work before transport cleanup.
func (connection *connection) beginClose(code transport.StatusCode) bool {
	if !connection.closing.CompareAndSwap(false, true) {
		return false
	}
	connection.closeCode = code
	connection.cancel()
	connection.incoming.discard()
	connection.outgoing.discard()
	return true
}

// finish calls the registered cleanup after application actions and transport loops have stopped.
func (connection *connection) finish() {
	if connection.endpoint.Closed != nil {
		closed := Closed{ID: connection.id, Code: int(connection.closeCode)}
		if connection.endpoint.Mode == Session {
			closed.UserID = connection.identity
		} else if connection.endpoint.Mode == Token {
			closed.PrincipalID = connection.identity
		}
		connection.endpoint.Closed(closed)
	}
}
