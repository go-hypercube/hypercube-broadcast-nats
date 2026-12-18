package nats

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	sdk "github.com/nats-io/nats.go"
)

// connection owns one verified transport, native client, bounded notification
// worker and protocol observation state. Application callbacks never run locked.
type connection struct {
	fanout        *Fanout                      // fanout retains this owner through cleanup.
	client        *sdk.Conn                    // client is private and never borrowed for application publication.
	raw           net.Conn                     // raw is closed before SDK Close can flush pending publications.
	guard         *ingressConn                 // guard enforces plaintext ingress/reservation policy.
	mu            sync.Mutex                   // mu guards state shared by SDK reader, flusher and lifecycle.
	interrupted   bool                         // interrupted permanently fences further physical writes.
	protocolError error                        // protocolError is latched before native parsing sees PONG.
	pong          uint64                       // pong counts actual observed PONGs, never synthetic close signals.
	pongError     error                        // pongError is the error state before the latest observed PONG.
	submitted     atomic.Bool                  // submitted records actual PUB write entry.
	session       atomic.Pointer[subscription] // session binds ingress to one native shared channel.
	sidSubjects   map[string]string            // sidSubjects binds outgoing exact SUBs to inbound MSGs.
	retiring      map[string]bool              // retiring holds UNSUB SIDs until the next observed PONG.
	writeLine     []byte                       // writeLine captures at most512 bytes of outgoing control metadata.
	droppingLine  bool                         // droppingLine skips large JSON bodies rather than buffering them.
	infoCount     int                          // infoCount bounds native metadata-notification retention over this owner.
	seenServers   map[string]bool              // seenServers bounds authenticated discovery history.
	notify        chan func()                  // notify coalesces optional borrowed notifications to one pending item.
	stopNotify    chan struct{}                // stopNotify ends notifications after a bounded final drain.
	notifyDone    chan struct{}                // notifyDone joins any uncooperative borrowed callback.
	suppress      bool                         // suppress prevents native late callbacks invoking released dependencies.
	closeOnce     sync.Once                    // closeOnce releases resources once after operation owners return.
}

// preparedDialer can only hand a prepared transport to the native SDK once.
// SkipTLSHandshake is true only because preparation already verified any TLS.
type preparedDialer struct {
	connection net.Conn
	used       atomic.Bool
}

func (d *preparedDialer) Dial(string, string) (net.Conn, error) {
	if !d.used.CompareAndSwap(false, true) {
		return nil, broadcast.ErrClosed
	}
	return d.connection, nil
}
func (*preparedDialer) SkipTLSHandshake() bool { return true }

// prefixConn replays bounded sanitized INFO above TLS, preserving native CONNECT.
type prefixConn struct {
	net.Conn
	reader io.Reader
}

func (c *prefixConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

// runNotifications serializes optional callbacks and joins them honestly. Native
// callbacks only enqueue here; a slow application cannot stall the SDK reader.
func (c *connection) runNotifications() {
	defer close(c.notifyDone)
	run := func(fn func()) {
		defer func() {
			if recover() != nil {
				c.fail(safe("native callback panic", broadcast.ErrUnavailable))
			}
		}()
		fn()
	}
	for {
		select {
		case fn := <-c.notify:
			run(fn)
		case <-c.stopNotify:
			select {
			case fn := <-c.notify:
				run(fn)
			default:
			}
			return
		}
	}
}

// notification is nonblocking and retains at most one pending application call.
func (c *connection) notification(fn func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.suppress {
		return
	}
	select {
	case c.notify <- fn:
		return
	default:
	}
	select {
	case <-c.notify:
	default:
	}
	select {
	case c.notify <- fn:
	default:
	}
}

// fail fences the owner and any associated subscription without SDK reentrancy.
func (c *connection) fail(err error) {
	c.mu.Lock()
	if c.protocolError == nil {
		c.protocolError = err
	}
	c.mu.Unlock()
	if s := c.session.Load(); s != nil {
		s.fail(err)
	}
	c.interrupt()
}

// interrupt prevents old buffered publications from escaping after cancellation.
func (c *connection) interrupt() {
	c.mu.Lock()
	c.interrupted = true
	raw := c.raw
	c.mu.Unlock()
	if raw != nil {
		_ = raw.Close()
	}
}

// rejection returns the first observed protocol failure without unsafe formatting.
func (c *connection) rejection() error { c.mu.Lock(); defer c.mu.Unlock(); return c.protocolError }

// observe latches errors before a following PONG, and bounds native INFO history.
func (c *connection) observe(line string) {
	if strings.HasPrefix(line, "-ERR") {
		category := broadcast.ErrUnavailable
		var native error
		lower := strings.ToLower(strings.Trim(strings.TrimSpace(strings.TrimPrefix(line, "-ERR")), "'\""))
		switch {
		case strings.HasPrefix(lower, sdk.PERMISSIONS_ERR):
			category = broadcast.ErrRejected
			native = sdk.ErrPermissionViolation
		case strings.HasPrefix(lower, sdk.MAX_SUBSCRIPTIONS_ERR):
			category = broadcast.ErrRejected
			native = sdk.ErrMaxSubscriptionsExceeded
		case lower == sdk.STALE_CONNECTION:
			native = sdk.ErrStaleConnection
		case lower == sdk.MAX_CONNECTIONS_ERR:
			native = sdk.ErrMaxConnectionsExceeded
		case lower == sdk.MAX_ACCOUNT_CONNECTIONS_ERR:
			native = sdk.ErrMaxAccountConnectionsExceeded
		case strings.HasPrefix(lower, sdk.AUTHENTICATION_EXPIRED_ERR):
			native = sdk.ErrAuthExpired
		case strings.HasPrefix(lower, sdk.AUTHENTICATION_REVOKED_ERR):
			native = sdk.ErrAuthRevoked
		case strings.HasPrefix(lower, sdk.ACCOUNT_AUTHENTICATION_EXPIRED_ERR):
			native = sdk.ErrAccountAuthExpired
		case strings.HasPrefix(lower, sdk.AUTHORIZATION_ERR):
			native = sdk.ErrAuthorization
			if !c.submitted.Load() {
				category = broadcast.ErrRejected
			}
		}
		c.fail(safe("server error", category, native, errors.New(line)))
		return
	}
	if line == "PONG" {
		c.mu.Lock()
		c.pong++
		c.pongError = c.protocolError
		for sid := range c.retiring {
			delete(c.sidSubjects, sid)
		}
		clear(c.retiring)
		c.mu.Unlock()
		return
	}
	if strings.HasPrefix(line, "INFO ") {
		var info struct {
			URLs []string `json:"connect_urls"`
		}
		if json.Unmarshal([]byte(line[5:]), &info) != nil {
			c.fail(safe("INFO framing", broadcast.ErrInvalidEvent))
			return
		}
		c.mu.Lock()
		c.infoCount++
		overflow := c.infoCount > 1024
		for _, server := range info.URLs {
			c.seenServers[server] = true
		}
		overflow = overflow || len(c.seenServers) > 256
		c.mu.Unlock()
		if overflow {
			c.fail(safe("INFO metadata limit", broadcast.ErrTooLarge))
		}
	}
}

// reserveIngress binds each declared frame to an owned SID/subject before any
// native allocation; all subjects share the same session count/byte budget.
func (c *connection) reserveIngress(subject, sid string, size int) error {
	c.mu.Lock()
	expected, ok := c.sidSubjects[sid]
	c.mu.Unlock()
	if !ok || expected != subject {
		return safe("unknown subscription ingress", broadcast.ErrInvalidEvent)
	}
	s := c.session.Load()
	if s == nil {
		return broadcast.ErrInvalidEvent
	}
	return s.budget.reserve(subject, size)
}

// write observes bounded SUB/UNSUB metadata and publication write entry. JSON
// envelope bodies contain no literal CR/LF, so they cannot inject control lines.
func (c *connection) write(p []byte) (int, error) {
	c.mu.Lock()
	if c.interrupted {
		c.mu.Unlock()
		return 0, broadcast.ErrClosed
	}
	if bytes.Contains(p, []byte("PUB ")) {
		c.submitted.Store(true)
	}
	for _, b := range p {
		if b == '\n' {
			if !c.droppingLine {
				fields := strings.Fields(string(c.writeLine))
				if len(fields) == 3 && fields[0] == "SUB" {
					c.sidSubjects[fields[2]] = fields[1]
				} else if len(fields) >= 2 && fields[0] == "UNSUB" {
					c.retiring[fields[1]] = true
				}
			}
			c.writeLine = c.writeLine[:0]
			c.droppingLine = false
			continue
		}
		if !c.droppingLine {
			if len(c.writeLine) < 512 {
				c.writeLine = append(c.writeLine, b)
			} else {
				c.writeLine = nil
				c.droppingLine = true
			}
		}
	}
	raw := c.raw
	c.mu.Unlock()
	n, err := raw.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		c.fail(safe("transport write", broadcast.ErrUnavailable, err))
	}
	return n, err
}

// observedConn routes plaintext SDK writes through the ownership fence.
type observedConn struct {
	net.Conn
	owner *connection
}

func (c *observedConn) Write(p []byte) (int, error) { return c.owner.write(p) }

// newConnection prepares transport/TLS synchronously under the public operation
// reservation, then starts one native connection with no reconnect/replay policy.
func (f *Fanout) newConnection(ctx context.Context) (*connection, error) {
	endpoints := append([]string(nil), f.options.ClientOptions.Servers...)
	if f.options.ClientOptions.Url != "" {
		endpoints = append([]string{f.options.ClientOptions.Url}, endpoints...)
	}
	var last error
	for _, endpoint := range endpoints {
		c := &connection{fanout: f, sidSubjects: make(map[string]string), retiring: make(map[string]bool), seenServers: make(map[string]bool), notify: make(chan func(), 1), stopNotify: make(chan struct{}), notifyDone: make(chan struct{})}
		go c.runNotifications()
		f.mu.Lock()
		f.connections[c] = true
		closed := f.closed
		f.mu.Unlock()
		if closed {
			c.interrupt()
			return c, broadcast.ErrClosed
		}
		n := f.options.ClientOptions
		if err := c.prepare(ctx, endpoint, &n); err != nil {
			last = err
			f.retire(c)
			if ctx.Err() != nil {
				return c, err
			}
			continue
		}
		n.Servers = nil
		n.Url = endpoint
		n.CustomDialer = &preparedDialer{connection: c.guard}
		n.TLSCertCB = nil
		n.RootCAsCB = nil
		original := f.options.ClientOptions
		n.AsyncErrorCB = func(nc *sdk.Conn, sub *sdk.Subscription, err error) {
			if errors.Is(err, sdk.ErrSlowConsumer) {
				c.fail(safe("native drop", broadcast.ErrSlowConsumer, err))
			}
			if cb := original.AsyncErrorCB; cb != nil {
				c.notification(func() { cb(nc, sub, err) })
			}
		}
		n.DisconnectedErrCB = func(nc *sdk.Conn, err error) {
			if err != nil {
				c.fail(safe("disconnect", broadcast.ErrUnavailable, err))
			}
			if cb := original.DisconnectedErrCB; cb != nil {
				c.notification(func() { cb(nc, err) })
			} else if cb := original.DisconnectedCB; cb != nil {
				c.notification(func() { cb(nc) })
			}
		}
		n.ClosedCB = func(nc *sdk.Conn) {
			if s := c.session.Load(); s != nil {
				s.fail(safe("native close", broadcast.ErrUnavailable))
			}
			if cb := original.ClosedCB; cb != nil {
				c.notification(func() { cb(nc) })
			}
		}
		n.ConnectedCB = func(nc *sdk.Conn) {
			if cb := original.ConnectedCB; cb != nil {
				c.notification(func() { cb(nc) })
			}
		}
		n.DiscoveredServersCB = func(nc *sdk.Conn) {
			if cb := original.DiscoveredServersCB; cb != nil {
				c.notification(func() { cb(nc) })
			}
		}
		n.LameDuckModeHandler = func(nc *sdk.Conn) {
			if cb := original.LameDuckModeHandler; cb != nil {
				c.notification(func() { cb(nc) })
			}
		}
		n.ReconnectedCB = nil
		n.ReconnectErrCB = nil
		n.ReconnectToServerCB = nil
		n.CustomReconnectDelayCB = nil
		n.NoCallbacksAfterClientClose = true
		stop := interruptOnCancel(ctx, c)
		native, err := n.Connect()
		stop()
		if err != nil {
			last = err
			if cause := c.rejection(); cause != nil {
				last = safe("connect", cause, err)
			}
			f.retire(c)
			if ctx.Err() != nil {
				return c, last
			}
			continue
		}
		c.client = native
		return c, nil
	}
	return nil, safe("initial endpoint selection", last)
}

// prepare verifies both TLS handshake modes before the SDK can use the socket.
func (c *connection) prepare(ctx context.Context, endpoint string, n *sdk.Options) error {
	u, _ := url.Parse(endpoint)
	port := u.Port()
	if port == "" {
		port = "4222"
	}
	addr := net.JoinHostPort(u.Hostname(), port)
	var raw net.Conn
	var err error
	if custom := n.CustomDialer; custom != nil {
		raw, err = custom.(contextDialer).DialContext(ctx, "tcp", addr)
	} else if n.Dialer != nil {
		raw, err = n.Dialer.DialContext(ctx, "tcp", addr)
	} else {
		raw, err = (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return safe("dial", err)
	}
	c.mu.Lock()
	closed := c.interrupted
	if !closed {
		c.raw = raw
	}
	c.mu.Unlock()
	if closed || ctx.Err() != nil {
		_ = raw.Close()
		return safe("dial canceled", broadcast.ErrClosed, ctx.Err())
	}
	stop := interruptOnCancel(ctx, c)
	defer stop()
	if deadline, ok := ctx.Deadline(); ok {
		if err = raw.SetDeadline(deadline); err != nil {
			return safe("handshake deadline", err)
		}
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	if n.TLSConfig != nil {
		config = cloneTLS(n.TLSConfig)
	}
	if config.ServerName == "" {
		config.ServerName = u.Hostname()
	}
	if n.RootCAsCB != nil {
		roots, err := n.RootCAsCB()
		if err != nil {
			return safe("TLS trust callback", err)
		}
		if roots != nil {
			config.RootCAs = roots.Clone()
		}
	}
	if n.TLSCertCB != nil {
		cert, err := n.TLSCertCB()
		if err != nil {
			return safe("TLS identity callback", err)
		}
		config.Certificates = []tls.Certificate{cloneCertificate(cert)}
	}
	secure := u.Scheme == "tls" || n.Secure || n.TLSConfig != nil || n.TLSHandshakeFirst || n.RootCAsCB != nil || n.TLSCertCB != nil
	var prefix []byte
	var transport net.Conn
	if n.TLSHandshakeFirst {
		tlsConn := tls.Client(raw, config)
		if err = tlsConn.HandshakeContext(ctx); err != nil {
			return safe("TLS handshake", err)
		}
		transport = tlsConn
	} else {
		reader := bufio.NewReaderSize(raw, 4096)
		line, err := reader.ReadSlice('\n')
		if err != nil {
			return safe("initial INFO", err)
		}
		if len(line) < 7 || !bytes.HasPrefix(line, []byte("INFO ")) || !bytes.HasSuffix(line, []byte("\r\n")) {
			return broadcast.ErrInvalidEvent
		}
		var info map[string]json.RawMessage
		if err = json.Unmarshal(line[5:len(line)-2], &info); err != nil {
			return safe("initial INFO", err)
		}
		var required bool
		if value := info["tls_required"]; value != nil {
			if err = json.Unmarshal(value, &required); err != nil {
				return broadcast.ErrInvalidEvent
			}
		}
		secure = secure || required
		if secure {
			tlsConn := tls.Client(&prefixConn{Conn: raw, reader: reader}, config)
			if err = tlsConn.HandshakeContext(ctx); err != nil {
				return safe("TLS handshake", err)
			}
			transport = tlsConn
			delete(info, "connect_urls")
			encoded, err := json.Marshal(info)
			if err != nil {
				return broadcast.ErrInvalidEvent
			}
			prefix = append(append([]byte("INFO "), encoded...), '\r', '\n')
		} else {
			prefix = bytes.Clone(line)
			transport = &prefixConn{Conn: raw, reader: reader}
		}
	}
	n.Secure = secure
	if secure {
		n.TLSConfig = config
	}
	// The owner retains the verified wrapper for plaintext observations/writes;
	// raw cancellation still closes its original underlying physical connection.
	c.mu.Lock()
	c.raw = transport
	c.mu.Unlock()
	observed := &observedConn{Conn: transport, owner: c}
	var readTransport net.Conn = observed
	if len(prefix) > 0 {
		readTransport = &prefixConn{Conn: observed, reader: io.MultiReader(bytes.NewReader(prefix), transport)}
	}
	c.guard = newIngress(readTransport, c.fanout.options.Fanout.MaxEventBytes, c.reserveIngress, c.observe)
	c.guard.halt = c.rejection
	c.guard.invalid = func(err error) { c.fail(safe("ingress", broadcast.ErrUnavailable, err)) }
	return nil
}

// close fences writes before native Close's implicit flush, then joins optional
// callback work. A blocked callback keeps cleanup incomplete until it returns.
func (c *connection) close() {
	c.closeOnce.Do(func() {
		c.interrupt()
		if c.client != nil {
			c.client.Close()
		}
		if c.guard != nil {
			c.guard.seal()
		}
		c.mu.Lock()
		c.suppress = true
		c.mu.Unlock()
		close(c.stopNotify)
		<-c.notifyDone
	})
}

// retire releases a connection only after its callback resources have joined.
func (f *Fanout) retire(c *connection) {
	if c == nil {
		return
	}
	c.close()
	f.mu.Lock()
	delete(f.connections, c)
	f.mu.Unlock()
}

// interruptOnCancel owns and joins its cancellation callback.
func interruptOnCancel(ctx context.Context, c *connection) func() {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { defer close(done); c.interrupt() })
	return func() {
		if !stop() {
			<-done
		}
	}
}

// acquire serializes caller work within the existing operation budget.
func acquire(ctx context.Context, gate chan struct{}) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-gate:
		if err := ctx.Err(); err != nil {
			gate <- struct{}{}
			return err
		}
		return nil
	}
}

// barrier observes a real PONG and prior rejection before considering cancellation.
func (c *connection) barrier(ctx context.Context, expected uint64) error {
	err := c.client.FlushWithContext(ctx)
	if err != nil {
		c.interrupt()
		c.guard.joinObservation()
	}
	c.mu.Lock()
	observed := c.pong >= expected
	prior := c.pongError
	failure := c.protocolError
	c.mu.Unlock()
	if observed {
		if prior != nil {
			return prior
		}
		return nil
	}
	if failure != nil {
		return safe("barrier", failure, err)
	}
	if err != nil {
		return err
	}
	return safe("unobserved barrier", broadcast.ErrUnavailable)
}

// nextBarrier snapshots the next PONG sequence under exclusive operation ownership.
func (c *connection) nextBarrier() uint64 { c.mu.Lock(); defer c.mu.Unlock(); return c.pong + 1 }
