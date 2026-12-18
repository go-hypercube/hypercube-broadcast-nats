package nats

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast-nats/internal/testkit"
	sdk "github.com/nats-io/nats.go"
)

func event() broadcast.Event {
	return broadcast.Event{ID: "test-1", Channel: "room:1", Name: "changed", Time: time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC), Data: []byte(`null`)}
}

func options(addr string) Options {
	return Options{Fanout: broadcast.FanoutOptions{Namespace: "test", Timeout: time.Second}, ClientOptions: sdk.Options{Url: "nats://" + addr}}
}

func owned(t *testing.T, o Options) *Fanout {
	t.Helper()
	f, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := f.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return f
}

func TestNATSPublishBarrier(t *testing.T) {
	var pubs atomic.Int32
	srv := testkit.Start(t, nil, false, func(c *testkit.Conn, args []string, data []byte) bool {
		switch args[0] {
		case "PUB":
			pubs.Add(1)
			if string(data) == "" {
				return false
			}
		case "PING":
			_, err := io.WriteString(c, "PONG\r\n")
			return err == nil
		}
		return true
	})
	f := owned(t, options(srv.Addr))
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	if pubs.Load() != 1 {
		t.Fatalf("PUB attempts %d", pubs.Load())
	}
}

func TestNATSPermissionErrorBeforePong(t *testing.T) {
	srv := testkit.Start(t, nil, false, func(c *testkit.Conn, args []string, _ []byte) bool {
		if args[0] == "PING" {
			_, err := io.WriteString(c, "-ERR 'Permissions Violation for Publish to private-topic password=private'\r\nPONG\r\n")
			return err == nil
		}
		return true
	})
	f := owned(t, options(srv.Addr))
	err := f.Publish(t.Context(), event())
	if !errors.Is(err, broadcast.ErrRejected) || !errors.Is(err, sdk.ErrPermissionViolation) || errors.Is(err, broadcast.ErrSubmissionUncertain) {
		t.Fatal("permission error hidden by PONG", err)
	}
	for _, rendered := range []string{fmt.Sprint(err), fmt.Sprintf("%+v", err), fmt.Sprintf("%#v", err)} {
		if strings.Contains(rendered, "private-topic") || strings.Contains(rendered, "password=private") {
			t.Fatal("backend diagnostic exposed", rendered)
		}
	}
}

func TestNATSLostPongUncertain(t *testing.T) {
	var pubs atomic.Int32
	srv := testkit.Start(t, nil, false, func(c *testkit.Conn, args []string, _ []byte) bool {
		if args[0] == "PUB" {
			pubs.Add(1)
		}
		return args[0] != "PING"
	})
	f := owned(t, options(srv.Addr))
	err := f.Publish(t.Context(), event())
	if !errors.Is(err, broadcast.ErrSubmissionUncertain) {
		t.Fatal(err)
	}
	if pubs.Load() != 1 {
		t.Fatalf("PUB attempts %d", pubs.Load())
	}
}

// contextDialerFunc cannot be called through the unbounded native Dial path.
type contextDialerFunc func(context.Context, string, string) (net.Conn, error)

func (d contextDialerFunc) Dial(string, string) (net.Conn, error) {
	return nil, errors.New("unexpected native dial")
}

func (d contextDialerFunc) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return d(ctx, network, addr)
}

// cancelPongConn exposes the successful response before cancellation reaches SDK.
type cancelPongConn struct {
	net.Conn
	published *atomic.Bool
	cancel    context.CancelFunc
}

func (c *cancelPongConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if c.published.Load() && bytes.Contains(p[:n], []byte("PONG\r\n")) {
		c.cancel()
	}
	return n, err
}

func TestNATSObservedPongWinsCancellation(t *testing.T) {
	var published atomic.Bool
	srv := testkit.Start(t, nil, false, func(c *testkit.Conn, args []string, _ []byte) bool {
		if args[0] == "PUB" {
			published.Store(true)
		}
		if args[0] == "PING" {
			_, err := io.WriteString(c, "PONG\r\n")
			return err == nil
		}
		return true
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	o := options(srv.Addr)
	o.ClientOptions.CustomDialer = contextDialerFunc(func(ctx context.Context, network, addr string) (net.Conn, error) {
		raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return &cancelPongConn{Conn: raw, published: &published, cancel: cancel}, nil
	})
	f := owned(t, o)
	if err := f.Publish(ctx, event()); err != nil {
		t.Fatalf("observed PONG lost: %v", err)
	}
}

func TestNATSNativePayloadLimitIsTooLarge(t *testing.T) {
	srv := testkit.Start(t, nil, false, nil)
	o := options(srv.Addr)
	o.Fanout.MaxEventBytes = 2 << 20
	f := owned(t, o)
	e := event()
	e.Data = []byte(`"` + strings.Repeat("x", (1<<20)+100) + `"`)
	err := f.Publish(t.Context(), e)
	if !errors.Is(err, broadcast.ErrTooLarge) || !errors.Is(err, sdk.ErrMaxPayload) || errors.Is(err, broadcast.ErrSubmissionUncertain) {
		t.Fatalf("native size rejection misclassified: %v", err)
	}
}

func TestNATSNoReconnectBuffer(t *testing.T) {
	var pubs atomic.Int32
	var restored atomic.Bool
	srv := testkit.Start(t, nil, false, func(c *testkit.Conn, args []string, _ []byte) bool {
		if args[0] == "PUB" {
			pubs.Add(1)
		}
		if args[0] == "PING" {
			if !restored.Load() {
				return false
			}
			_, err := io.WriteString(c, "PONG\r\n")
			return err == nil
		}
		return true
	})
	f := owned(t, options(srv.Addr))
	if err := f.Publish(t.Context(), event()); !errors.Is(err, broadcast.ErrSubmissionUncertain) {
		t.Fatal(err)
	}
	restored.Store(true)
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	native := f.publisher.client
	if native.Opts.AllowReconnect || native.Opts.RetryOnFailedConnect || native.Opts.ReconnectBufSize != -1 {
		t.Fatal("native recovery policy enabled")
	}
	if err := f.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if pubs.Load() != 2 {
		t.Fatalf("publication replayed: %d PUBs", pubs.Load())
	}
}

func TestNATSCloseRetainsBorrowedCallback(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	srv := testkit.Start(t, nil, false, nil)
	o := options(srv.Addr)
	o.ClientOptions.ConnectedCB = func(*sdk.Conn) { close(entered); <-release }
	f := owned(t, o)
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	<-entered
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if err := f.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("callback cleanup falsely complete", err)
	}
	if err := f.Publish(t.Context(), event()); !errors.Is(err, broadcast.ErrClosed) {
		t.Fatal("publication admitted during incomplete close", err)
	}
	if _, err := f.Open(t.Context()); !errors.Is(err, broadcast.ErrClosed) {
		t.Fatal("session admitted during incomplete close", err)
	}
	unblock()
	if err := f.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestNATSCloseRetainsUncooperativeDialer(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	o := options("unused:1")
	o.ClientOptions.CustomDialer = contextDialerFunc(func(context.Context, string, string) (net.Conn, error) {
		close(entered)
		<-release
		return nil, io.ErrUnexpectedEOF
	})
	f := owned(t, o)
	result := make(chan error, 1)
	go func() { result <- f.Publish(t.Context(), event()) }()
	<-entered
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if err := f.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("borrowed dialer ownership released", err)
	}
	if _, err := f.Open(t.Context()); !errors.Is(err, broadcast.ErrClosed) {
		t.Fatal(err)
	}
	unblock()
	if err := <-result; err == nil || errors.Is(err, broadcast.ErrSubmissionUncertain) {
		t.Fatal("failed establishment marked submitted", err)
	}
	if err := f.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestNATSPublishCancellationFencesOldBuffer(t *testing.T) {
	entered := make(chan struct{})
	var pubs atomic.Int32
	var first atomic.Bool
	first.Store(true)
	srv := testkit.Start(t, nil, false, func(c *testkit.Conn, args []string, _ []byte) bool {
		if args[0] == "PUB" {
			pubs.Add(1)
		}
		if args[0] == "PING" {
			if first.CompareAndSwap(true, false) {
				close(entered)
				// Keep this connection alive, withholding only the acknowledgment.
				return true
			}
			_, err := io.WriteString(c, "PONG\r\n")
			return err == nil
		}
		return true
	})
	f := owned(t, options(srv.Addr))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- f.Publish(ctx, event()) }()
	<-entered
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, broadcast.ErrSubmissionUncertain) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("publication cancellation stuck")
	}
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if pubs.Load() != 2 {
		t.Fatal("old publication escaped after restoration", pubs.Load())
	}
}

func TestNATSConnectionErrorsAfterPUBRemainUncertain(t *testing.T) {
	for _, failure := range []struct {
		wire   string
		native error
	}{
		{"Stale Connection", sdk.ErrStaleConnection},
		{"Maximum Connections Exceeded", sdk.ErrMaxConnectionsExceeded},
		{"Maximum Account Active Connections Exceeded", sdk.ErrMaxAccountConnectionsExceeded},
		{"User Authentication Expired", sdk.ErrAuthExpired},
		{"User Authentication Revoked", sdk.ErrAuthRevoked},
	} {
		t.Run(failure.wire, func(t *testing.T) {
			srv := testkit.Start(t, nil, false, func(c *testkit.Conn, args []string, _ []byte) bool {
				if args[0] == "PUB" {
					_, err := fmt.Fprintf(c, "-ERR '%s'\r\n", failure.wire)
					return err == nil
				}
				if args[0] == "PING" {
					_, err := io.WriteString(c, "PONG\r\n")
					return err == nil
				}
				return true
			})
			f := owned(t, options(srv.Addr))
			err := f.Publish(t.Context(), event())
			if !errors.Is(err, broadcast.ErrSubmissionUncertain) || !errors.Is(err, failure.native) || errors.Is(err, broadcast.ErrRejected) {
				t.Fatal("connection failure claimed definite rejection or lost cause", err)
			}
		})
	}
}

// failPublicationConn drops one whole PUB write with a zero-byte native error.
// It can accept a later PING, exposing the SDK flusher's buffer-discard behavior.
type failPublicationConn struct {
	net.Conn
	fail      atomic.Bool
	attempted chan struct{}
	cause     error
}

func (c *failPublicationConn) Write(p []byte) (int, error) {
	if bytes.HasPrefix(p, []byte("PUB ")) && c.fail.CompareAndSwap(true, false) {
		close(c.attempted)
		return 0, c.cause
	}
	return c.Conn.Write(p)
}

func TestNATSZeroByteWriteFailureFencesBarrier(t *testing.T) {
	srv := testkit.Start(t, nil, false, nil)
	injected := errors.New("injected zero-byte write failure")
	wrapped := &failPublicationConn{attempted: make(chan struct{}), cause: injected}
	o := options(srv.Addr)
	o.ClientOptions.CustomDialer = contextDialerFunc(func(ctx context.Context, network, addr string) (net.Conn, error) {
		raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		wrapped.Conn = raw
		return wrapped, nil
	})
	f := owned(t, o)
	if err := f.Publish(t.Context(), event()); err != nil {
		t.Fatal(err)
	}
	c := f.publisher
	wrapped.fail.Store(true)
	// Separate the native PUB enqueue and flush barrier deliberately. A native
	// flusher can run in exactly this interval of the public Publish operation.
	subject, _ := broadcast.ChannelTopic(o.Fanout.Namespace, event().Channel)
	raw, _ := broadcast.EncodeEvent(event(), 65536)
	if err := c.client.Publish(subject, raw); err != nil {
		t.Fatal(err)
	}
	<-wrapped.attempted
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err := c.barrier(ctx, c.nextBarrier())
	if !errors.Is(err, injected) || !errors.Is(err, broadcast.ErrUnavailable) {
		t.Fatal("dropped PUB was hidden by later PONG", err)
	}
}
