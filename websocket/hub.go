// Package websocket serves db3's JSON WebSocket endpoints on an application's HTTP listener.
package websocket

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	transport "github.com/coder/websocket"
)

// Mode selects how an endpoint establishes its connection identity.
type Mode uint8

const (
	// Session authenticates a user before granting access to private channels.
	Session Mode = iota
	// Public accepts an explicit connect frame without user credentials.
	Public
	// Token authenticates a service principal independently of user sessions.
	Token
)

// Verify resolves a credential to an identity. An empty ID means the credential is invalid.
type Verify func(context.Context, string) (string, error)

// Options sets exact browser origins and limits shared by all endpoints on a Hub.
// A zero limit uses the default documented in the framework guide.
type Options struct {
	Origins                       []string
	MaxConnections                int
	MaxPublicConnections          int
	MaxPublicConnectionsPerSource int
	MaxPayloadBytes               int
	MaxBufferedBytes              int
	MaxPendingMessages            int
	MaxPendingSends               int
	AuthenticateTimeout           time.Duration
	Heartbeat                     time.Duration
	ActionTimeout                 time.Duration
	ShutdownTimeout               time.Duration
}

// Hub owns live local subscriptions, upgrade capacity and connection cleanup.
type Hub struct {
	options Options
	origins map[string]struct{}

	mu            sync.Mutex
	closed        bool
	upgrades      int
	public        int
	publicSources map[string]int
	connections   map[*connection]struct{}
	channels      map[string]map[*connection]*subscription
	members       map[string]map[*connection]*membership
	presence      map[string]map[chan struct{}]func() bool
	drained       chan struct{}
	paused        chan struct{}
}

// New validates exact origins and initializes the in-process WebSocket service.
func New(options Options) (*Hub, error) {
	origins := make(map[string]struct{}, len(options.Origins))
	for _, origin := range options.Origins {
		parsed, err := url.Parse(origin)
		if err != nil || parsed.Hostname() == "" || parsed.User != nil ||
			parsed.Opaque != "" || (parsed.Scheme != "https" && parsed.Scheme != "http") ||
			origin != parsed.Scheme+"://"+parsed.Host {
			return nil, errors.New("WebSockets require exact HTTP(S) origins")
		}
		origins[origin] = struct{}{}
	}
	if len(origins) == 0 {
		return nil, errors.New("WebSockets require at least one allowed origin")
	}
	if err := options.setLimits(); err != nil {
		return nil, err
	}
	return &Hub{
		options: options, origins: origins, publicSources: make(map[string]int),
		connections: make(map[*connection]struct{}),
		channels:    make(map[string]map[*connection]*subscription),
		members:     make(map[string]map[*connection]*membership),
		presence:    make(map[string]map[chan struct{}]func() bool), drained: make(chan struct{}),
	}, nil
}

// setLimits applies the shared defaults and reserves capacity for authenticated endpoints.
func (options *Options) setLimits() error {
	for _, limit := range []struct {
		value    *int
		fallback int
	}{
		{&options.MaxConnections, 1000},
		{&options.MaxPayloadBytes, 64 * 1024},
		{&options.MaxBufferedBytes, 256 * 1024},
		{&options.MaxPendingMessages, 16},
		{&options.MaxPendingSends, 32},
	} {
		if *limit.value < 0 {
			return errors.New("WebSocket limits must be positive")
		}
		if *limit.value == 0 {
			*limit.value = limit.fallback
		}
	}
	if options.MaxPublicConnections == 0 {
		options.MaxPublicConnections = max(1, options.MaxConnections/4)
	}
	if options.MaxPublicConnectionsPerSource == 0 {
		options.MaxPublicConnectionsPerSource = min(16, options.MaxPublicConnections)
	}
	if options.MaxPublicConnections < 1 || options.MaxPublicConnections > max(1, options.MaxConnections-1) ||
		options.MaxPublicConnectionsPerSource < 1 || options.MaxPublicConnectionsPerSource > options.MaxPublicConnections {
		return errors.New("invalid public WebSocket connection limit")
	}
	for _, limit := range []struct {
		value    *time.Duration
		fallback time.Duration
	}{
		{&options.AuthenticateTimeout, 5 * time.Second},
		{&options.Heartbeat, 30 * time.Second},
		{&options.ActionTimeout, 3 * time.Second},
		{&options.ShutdownTimeout, 3 * time.Second},
	} {
		if *limit.value < 0 {
			return errors.New("WebSocket durations must be positive")
		}
		if *limit.value == 0 {
			*limit.value = limit.fallback
		}
	}
	return nil
}

// Handler mounts an exact endpoint without opening or owning an HTTP listener.
func (hub *Hub) Handler(path string, endpoint Endpoint) (http.Handler, error) {
	if !strings.HasPrefix(path, "/") || strings.HasPrefix(path, "//") || strings.ContainsAny(path, "?# \t\r\n") {
		return nil, errors.New("invalid WebSocket endpoint path")
	}
	if endpoint.Mode > Token || (endpoint.Mode != Public && endpoint.Verify == nil && endpoint.Authenticate == nil) ||
		(endpoint.Authenticate != nil && (endpoint.Mode != Token || endpoint.Verify != nil)) ||
		(endpoint.Mode != Session && len(endpoint.Channels) > 0) {
		return nil, errors.New("invalid WebSocket endpoint authentication")
	}
	endpoint.Channels = append([]Channel(nil), endpoint.Channels...)
	for _, channel := range endpoint.Channels {
		if len(channel.segments) == 0 || channel.authorize == nil {
			return nil, errors.New("invalid WebSocket channel definition")
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet || request.URL.EscapedPath() != path {
			http.NotFound(w, request)
			return
		}
		origins := request.Header.Values("Origin")
		if len(origins) != 1 || !hub.allowsOrigin(origins[0]) {
			if endpoint.Mode != Token || len(origins) != 0 {
				http.Error(w, http.StatusText(http.StatusForbidden), http.StatusForbidden)
				return
			}
		}
		source, _, err := net.SplitHostPort(request.RemoteAddr)
		if err != nil {
			source = request.RemoteAddr
		}
		if !hub.reserve(endpoint.Mode == Public, source) {
			http.Error(w, http.StatusText(http.StatusForbidden), http.StatusForbidden)
			return
		}
		defer hub.release(endpoint.Mode == Public, source)
		// The exact configured allowlist above includes the scheme and port even behind proxies.
		writer := &upgradeWriter{ResponseWriter: w}
		socket, err := transport.Accept(writer, request, &transport.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		connection := newConnection(hub, path, endpoint, request, socket, writer.wire)
		hub.mu.Lock()
		hub.connections[connection] = struct{}{}
		closed := hub.closed || hub.paused != nil
		hub.mu.Unlock()
		defer hub.remove(connection)
		if closed {
			connection.stop(transport.StatusGoingAway)
		}
		connection.run()
	}), nil
}

// upgradeWriter retains the upgraded transport so the hub can enforce its close deadline.
type upgradeWriter struct {
	http.ResponseWriter
	wire net.Conn
}

// Hijack delegates the upgrade through compatible HTTP middleware and records the owned connection.
func (writer *upgradeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, buffer, err := http.NewResponseController(writer.ResponseWriter).Hijack()
	writer.wire = conn
	return conn, buffer, err
}

// WriteHeaderNow preserves immediate header publication on HTTP writers that expose it.
func (writer *upgradeWriter) WriteHeaderNow() {
	if immediate, ok := writer.ResponseWriter.(interface{ WriteHeaderNow() }); ok {
		immediate.WriteHeaderNow()
	}
}

// allowsOrigin reports whether an Origin header exactly matches the configured set.
func (hub *Hub) allowsOrigin(origin string) bool {
	_, allowed := hub.origins[origin]
	return allowed
}

// reserve counts a pending handshake before it can enter the transport.
func (hub *Hub) reserve(public bool, source string) bool {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	if hub.closed || hub.paused != nil || hub.upgrades >= hub.options.MaxConnections {
		return false
	}
	if public {
		if hub.public >= hub.options.MaxPublicConnections ||
			hub.publicSources[source] >= hub.options.MaxPublicConnectionsPerSource {
			return false
		}
		hub.public++
		hub.publicSources[source]++
	}
	hub.upgrades++
	return true
}

// release frees this handshake or connection's capacity, including failed upgrades.
func (hub *Hub) release(public bool, source string) {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	if public {
		hub.public--
		hub.publicSources[source]--
		if hub.publicSources[source] == 0 {
			delete(hub.publicSources, source)
		}
	}
	hub.upgrades--
	if hub.closed && hub.upgrades == 0 {
		close(hub.drained)
	}
	if hub.paused != nil && hub.upgrades == 0 {
		close(hub.paused)
	}
}

// remove forgets every browser subscription and trusted membership owned by the closed connection.
func (hub *Hub) remove(connection *connection) {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	for name, members := range connection.subscriptions {
		hub.leaveLocked(name, connection, members)
	}
	for name, member := range connection.memberships {
		hub.removeMembershipLocked(name, connection, member)
	}
	delete(hub.connections, connection)
}

// Pause refuses upgrades and drains existing connections until the owner calls Resume.
func (hub *Hub) Pause(ctx context.Context) error {
	hub.mu.Lock()
	if hub.paused == nil {
		hub.paused = make(chan struct{})
		if hub.upgrades == 0 {
			close(hub.paused)
		}
		for connection := range hub.connections {
			connection.stop(transport.StatusGoingAway)
		}
	}
	paused := hub.paused
	hub.mu.Unlock()
	select {
	case <-paused:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Resume reopens a drained hub after its owner publishes replacement routes.
func (hub *Hub) Resume() error {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	if hub.closed || hub.paused != nil && hub.upgrades != 0 {
		return errors.New("WebSocket hub cannot resume before draining or after closure")
	}
	hub.paused = nil
	return nil
}

// Close stops upgrades and waits within the configured and caller shutdown budgets.
// It expires outstanding transports at either deadline and returns any caller context error.
func (hub *Hub) Close(ctx context.Context) error {
	drain, cancel := context.WithTimeout(ctx, hub.options.ShutdownTimeout)
	defer cancel()
	hub.mu.Lock()
	if !hub.closed {
		hub.closed = true
		hub.closePresenceLocked()
		if hub.upgrades == 0 {
			close(hub.drained)
		}
		for connection := range hub.connections {
			connection.stop(transport.StatusGoingAway)
		}
	}
	hub.mu.Unlock()
	select {
	case <-hub.drained:
		return nil
	case <-drain.Done():
		hub.mu.Lock()
		for connection := range hub.connections {
			_ = connection.wire.SetDeadline(time.Now())
		}
		hub.mu.Unlock()
		return ctx.Err()
	}
}
