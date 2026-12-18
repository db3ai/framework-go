package network

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
	"time"
)

// BrowserProxyOptions selects the app-owned destination policy and socket inactivity deadline.
type BrowserProxyOptions struct {
	AllowPrivate  bool
	AllowedOrigin string
	IdleTimeout   time.Duration
	Resolver      Resolver
	OnBlocked     func(string, error)
}

// BrowserProxySettings connects one owned Chromium context to an authenticated proxy.
type BrowserProxySettings struct {
	Server   string `json:"server"`
	Bypass   string `json:"bypass"`
	Username string `json:"username"`
	Password string `json:"password"`
}

// BrowserProxy streams browser connections through the framework's existing public-address policy.
type BrowserProxy struct {
	settings  BrowserProxySettings
	basic     string
	options   BrowserProxyOptions
	scope     string
	listener  net.Listener
	server    *http.Server
	transport *http.Transport
	forwarder *httputil.ReverseProxy
	ctx       context.Context
	cancel    context.CancelFunc
	dial      func(context.Context, string, string) (net.Conn, error)

	mu          sync.Mutex
	connections map[*browserProxySocket]struct{}
	closeOnce   sync.Once
}

// StartBrowserProxy binds an ephemeral loopback endpoint and creates a fresh credential.
// Connect the browser with Settings and close the proxy when its context is finished.
func StartBrowserProxy(ctx context.Context, options BrowserProxyOptions) (*BrowserProxy, error) {
	if options.IdleTimeout < 0 {
		return nil, errors.New("browser proxy inactivity timeout must be positive")
	}
	if options.IdleTimeout == 0 {
		options.IdleTimeout = 30 * time.Second
	}
	scope, err := parseAllowedOrigin(options.AllowedOrigin, options.AllowPrivate)
	if err != nil {
		return nil, err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	var secret [32]byte
	rand.Read(secret[:])
	settings := BrowserProxySettings{
		Server: "http://" + listener.Addr().String(), Bypass: "<-loopback>",
		Username: "db3-browser", Password: hex.EncodeToString(secret[:]),
	}
	lifetime, cancel := context.WithCancel(ctx)
	proxy := &BrowserProxy{
		settings: settings, basic: "Basic " + base64.StdEncoding.EncodeToString([]byte(settings.Username+":"+settings.Password)),
		options: options, scope: scope, listener: listener, ctx: lifetime, cancel: cancel,
		dial:        guardedDial(Options{AllowPrivate: options.AllowPrivate, Timeout: options.IdleTimeout, Resolver: options.Resolver}),
		connections: make(map[*browserProxySocket]struct{}),
	}
	proxy.transport = &http.Transport{
		DialContext: proxy.dialConnection, DisableKeepAlives: true, DisableCompression: true,
		ResponseHeaderTimeout: options.IdleTimeout, MaxResponseHeaderBytes: 256 << 10,
	}
	proxy.forwarder = &httputil.ReverseProxy{
		Transport: proxy.transport,
		Rewrite:   rewriteBrowserRequest,
		ErrorHandler: func(_ http.ResponseWriter, request *http.Request, err error) {
			proxy.reportBlocked(request.URL.String(), err)
			panic(http.ErrAbortHandler)
		},
	}
	proxy.server = &http.Server{
		Handler: http.HandlerFunc(proxy.serve),
		BaseContext: func(net.Listener) context.Context {
			return proxy.ctx
		},
		ReadHeaderTimeout: options.IdleTimeout, MaxHeaderBytes: 64 << 10,
	}
	context.AfterFunc(proxy.ctx, proxy.Close)
	go func() {
		_ = proxy.server.Serve(browserProxyListener{Listener: listener, proxy: proxy})
		proxy.Close()
	}()
	return proxy, nil
}

// Settings supplies the loopback address and the per-context Chromium proxy credentials.
func (proxy *BrowserProxy) Settings() BrowserProxySettings {
	return proxy.settings
}

// Close releases the listener, browser sockets and upstream connections, including tunnels.
func (proxy *BrowserProxy) Close() {
	proxy.closeOnce.Do(func() {
		proxy.cancel()
		_ = proxy.listener.Close()
		_ = proxy.server.Close()
		proxy.transport.CloseIdleConnections()
		proxy.mu.Lock()
		sockets := make([]*browserProxySocket, 0, len(proxy.connections))
		for socket := range proxy.connections {
			sockets = append(sockets, socket)
		}
		proxy.mu.Unlock()
		for _, socket := range sockets {
			_ = socket.Close()
		}
	})
}

// serve accepts proxy-authenticated absolute HTTP requests and HTTPS CONNECT authorities.
func (proxy *BrowserProxy) serve(response http.ResponseWriter, request *http.Request) {
	keys := request.Header.Values("Proxy-Authorization")
	if len(keys) != 1 || subtle.ConstantTimeCompare([]byte(keys[0]), []byte(proxy.basic)) != 1 {
		response.Header().Set("Proxy-Authenticate", `Basic realm="db3-browser"`)
		response.WriteHeader(http.StatusProxyAuthRequired)
		return
	}
	if request.Method == http.MethodConnect {
		proxy.tunnel(response, request)
		return
	}
	if request.Header.Get("Upgrade") != "" {
		proxy.reportBlocked(request.URL.String(), ErrDestinationDenied)
		panic(http.ErrAbortHandler)
	}
	destination, err := proxy.destination(request.URL.String())
	if err != nil || destination.Scheme != "http" || destination.Fragment != "" {
		proxy.reportBlocked(request.URL.String(), err)
		panic(http.ErrAbortHandler)
	}
	request.URL = destination
	proxy.forwarder.ServeHTTP(response, request)
}

// destination checks the proxy's exact origin policy before making a connection.
func (proxy *BrowserProxy) destination(raw string) (*url.URL, error) {
	destination, err := ValidateURL(raw, proxy.options.AllowPrivate)
	if err != nil {
		return nil, err
	}
	if proxy.scope != "" && origin(destination) != proxy.scope {
		return nil, ErrDestinationDenied
	}
	return destination, nil
}

// rewriteBrowserRequest keeps the validated authority as Host and removes proxy-only data.
func rewriteBrowserRequest(request *httputil.ProxyRequest) {
	request.Out.URL = request.In.URL
	request.Out.Host = request.In.URL.Host
	request.Out.Header.Del("Proxy-Authorization")
	request.Out.Header.Del("Proxy-Connection")
}

// tunnel opens an opaque HTTPS tunnel after validating and connecting to the requested authority.
func (proxy *BrowserProxy) tunnel(response http.ResponseWriter, request *http.Request) {
	authority := request.RequestURI
	raw := "https://" + authority + "/"
	destination, err := proxy.destination(raw)
	if err != nil || destination.Host != authority || destination.Port() == "" ||
		destination.Path != "/" || destination.RawQuery != "" || destination.Fragment != "" ||
		request.ContentLength > 0 || len(request.TransferEncoding) != 0 {
		proxy.reportBlocked(raw, err)
		panic(http.ErrAbortHandler)
	}
	upstream, err := proxy.dialConnection(request.Context(), "tcp", net.JoinHostPort(destination.Hostname(), destination.Port()))
	if err != nil {
		proxy.reportBlocked(raw, err)
		panic(http.ErrAbortHandler)
	}
	defer upstream.Close()
	browser, stream, err := http.NewResponseController(response).Hijack()
	if err != nil {
		response.WriteHeader(http.StatusBadGateway)
		return
	}
	defer browser.Close()
	if _, err := stream.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
		return
	}
	if err := stream.Flush(); err != nil {
		return
	}
	finished := make(chan struct{})
	// The buffered reader includes any TLS bytes received with CONNECT.
	go func() {
		defer close(finished)
		if _, err := io.Copy(upstream, stream.Reader); err != nil {
			_ = upstream.Close()
			return
		}
		if writable, ok := upstream.(interface{ CloseWrite() error }); ok {
			_ = writable.CloseWrite()
		}
	}()
	_, _ = io.Copy(browser, upstream)
	_ = browser.Close()
	<-finished
}

// dialConnection ties address resolution and the connected socket to the proxy lifetime.
func (proxy *BrowserProxy) dialConnection(ctx context.Context, network, address string) (net.Conn, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(proxy.ctx, cancel)
	defer stop()
	socket, err := proxy.dial(ctx, network, address)
	if err != nil {
		return nil, err
	}
	return proxy.track(socket)
}

// reportBlocked delivers a destination refusal without delegating enforcement to observers.
func (proxy *BrowserProxy) reportBlocked(destination string, err error) {
	if proxy.options.OnBlocked == nil || !errors.Is(err, ErrDestinationDenied) {
		return
	}
	defer func() { _ = recover() }()
	proxy.options.OnBlocked(destination, ErrDestinationDenied)
}

// track enrolls a connected socket for inactivity limits and deterministic closure.
func (proxy *BrowserProxy) track(connection net.Conn) (net.Conn, error) {
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	if err := proxy.ctx.Err(); err != nil {
		_ = connection.Close()
		return nil, err
	}
	socket := &browserProxySocket{Conn: connection, proxy: proxy, deadline: time.Now().Add(proxy.options.IdleTimeout)}
	socket.mu.Lock()
	socket.timer = time.AfterFunc(proxy.options.IdleTimeout, socket.expire)
	proxy.connections[socket] = struct{}{}
	socket.mu.Unlock()
	return socket, nil
}

type browserProxySocket struct {
	net.Conn
	proxy    *BrowserProxy
	mu       sync.Mutex
	timer    *time.Timer
	deadline time.Time
	closed   bool
}

// Read records incoming progress without changing the HTTP server's own read deadline.
func (socket *browserProxySocket) Read(buffer []byte) (int, error) {
	count, err := socket.Conn.Read(buffer)
	if count != 0 {
		socket.active()
	}
	return count, err
}

// Write records outgoing progress so active streaming keeps its socket open.
func (socket *browserProxySocket) Write(buffer []byte) (int, error) {
	count, err := socket.Conn.Write(buffer)
	if count != 0 {
		socket.active()
	}
	return count, err
}

// active rearms the inactivity timer on transfer in either direction.
func (socket *browserProxySocket) active() {
	socket.mu.Lock()
	defer socket.mu.Unlock()
	if !socket.closed {
		socket.deadline = time.Now().Add(socket.proxy.options.IdleTimeout)
		socket.timer.Reset(socket.proxy.options.IdleTimeout)
	}
}

// expire releases only a socket that has stayed idle through its most recent deadline.
func (socket *browserProxySocket) expire() {
	socket.mu.Lock()
	defer socket.mu.Unlock()
	if !socket.closed && !socket.deadline.After(time.Now()) {
		_ = socket.closeLocked()
	}
}

// CloseWrite forwards the end of one tunnel direction while preserving the other.
func (socket *browserProxySocket) CloseWrite() error {
	if tcp, ok := socket.Conn.(*net.TCPConn); ok {
		return tcp.CloseWrite()
	}
	return socket.Close()
}

// Close unregisters the connection after releasing its network resources.
func (socket *browserProxySocket) Close() error {
	socket.mu.Lock()
	defer socket.mu.Unlock()
	if socket.closed {
		return nil
	}
	return socket.closeLocked()
}

// closeLocked stops activity monitoring and removes the socket from its proxy.
func (socket *browserProxySocket) closeLocked() error {
	socket.closed = true
	socket.timer.Stop()
	err := socket.Conn.Close()
	socket.proxy.mu.Lock()
	delete(socket.proxy.connections, socket)
	socket.proxy.mu.Unlock()
	return err
}

type browserProxyListener struct {
	net.Listener
	proxy *BrowserProxy
}

// Accept tracks the accepted socket, including sockets later taken over by CONNECT.
func (listener browserProxyListener) Accept() (net.Conn, error) {
	socket, err := listener.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return listener.proxy.track(socket)
}
