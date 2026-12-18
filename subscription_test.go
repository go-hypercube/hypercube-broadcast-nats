package nats

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast-nats/internal/testkit"
	sdk "github.com/nats-io/nats.go"
)

func TestNATSSubscriptionBarrier(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	srv := testkit.Start(t, nil, false, func(c *testkit.Conn, args []string, _ []byte) bool {
		if args[0] == "SUB" {
			close(entered)
		}
		if args[0] == "PING" {
			select {
			case <-release:
			case <-c.Context.Done():
				return false
			}
			_, err := io.WriteString(c, "PONG\r\n")
			return err == nil
		}
		return true
	})
	f := owned(t, options(srv.Addr))
	s, err := f.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	go func() { result <- s.Subscribe(ctx, "room:1") }()
	<-entered
	select {
	case err := <-result:
		t.Fatal("membership acknowledged before flush", err)
	default:
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled barrier stuck")
	}
	once.Do(func() { close(release) })
	if _, err := s.Receive(t.Context()); err == nil {
		t.Fatal("failed change left session usable")
	}
}

func TestNATSSlowConsumerInvalidates(t *testing.T) {
	notified := make(chan error, 1)
	var session *subscription
	srv := testkit.Start(t, nil, false, nil)
	o := options(srv.Addr)
	o.ClientOptions.AsyncErrorCB = func(_ *sdk.Conn, _ *sdk.Subscription, _ error) { notified <- session.failure() }
	f := owned(t, o)
	opened, err := f.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	s := opened.(*subscription)
	session = s
	if err = s.Subscribe(t.Context(), "room:1"); err != nil {
		t.Fatal(err)
	}
	// Exercise the pinned SDK's installed drop notification entry point. The
	// ingress budget normally prevents its native channel from ever overflowing.
	s.connection.client.Opts.AsyncErrorCB(s.connection.client, nil, sdk.ErrSlowConsumer)
	if _, err = s.Receive(t.Context()); !errors.Is(err, broadcast.ErrSlowConsumer) || !errors.Is(err, sdk.ErrSlowConsumer) {
		t.Fatal(err)
	}
	if err = s.Subscribe(t.Context(), "room:2"); !errors.Is(err, broadcast.ErrSlowConsumer) {
		t.Fatal("drop left membership usable", err)
	}
	if err = s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Optional notifications are coalesced and may be suppressed by terminal
	// cleanup. If delivered, the internal failure must already be observable.
	select {
	case err = <-notified:
		if !errors.Is(err, broadcast.ErrSlowConsumer) {
			t.Fatal("observer ran before internal failure", err)
		}
	default:
	}
}

func TestNATSIngressSubjectAndEnvelopeMismatch(t *testing.T) {
	for _, wrongSubject := range []bool{false, true} {
		t.Run(fmt.Sprint(wrongSubject), func(t *testing.T) {
			e := event()
			e.Channel = "room:2"
			raw, err := broadcast.EncodeEvent(e, 65536)
			if err != nil {
				t.Fatal(err)
			}
			srv := testkit.Start(t, nil, false, func(c *testkit.Conn, args []string, _ []byte) bool {
				if args[0] == "SUB" {
					subject := args[1]
					if wrongSubject {
						subject += "wrong"
					}
					return testkit.Message(c, subject, args[2], raw) == nil
				}
				if args[0] == "PING" {
					_, err := io.WriteString(c, "PONG\r\n")
					return err == nil
				}
				return true
			})
			f := owned(t, options(srv.Addr))
			s, err := f.Open(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			_ = s.Subscribe(t.Context(), "room:1")
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if _, err = s.Receive(ctx); !errors.Is(err, broadcast.ErrInvalidEvent) {
				t.Fatal("mismatch accepted", err)
			}
		})
	}
}

func TestNATSNoQueueGroups(t *testing.T) {
	var mu sync.Mutex
	seen := 0
	srv := testkit.Start(t, nil, false, func(c *testkit.Conn, args []string, _ []byte) bool {
		if args[0] == "SUB" {
			mu.Lock()
			seen++
			valid := len(args) == 3
			mu.Unlock()
			if !valid {
				return false
			}
		}
		if args[0] == "PING" {
			_, err := io.WriteString(c, "PONG\r\n")
			return err == nil
		}
		return true
	})
	f := owned(t, options(srv.Addr))
	s, err := f.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Subscribe(t.Context(), "room:1", "room:2"); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if seen != 2 {
		t.Fatalf("expected two exact subjects, got %d", seen)
	}
}

func TestNATSAggregateOverflowAcrossSubjects(t *testing.T) {
	url := endpoint(t)
	o := options("unused:1")
	o.ClientOptions.Url = url
	o.Fanout.MaxEventBytes = 512
	o.Fanout.BufferBytes = 512
	o.Fanout.BufferEvents = 8
	f := owned(t, o)
	s, err := f.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Subscribe(t.Context(), "room:1", "room:2"); err != nil {
		t.Fatal(err)
	}
	e := event()
	e.Data = []byte(`"` + strings.Repeat("x", 200) + `"`)
	for _, channel := range []string{"room:1", "room:2"} {
		e.Channel = channel
		if err = f.Publish(t.Context(), e); err != nil {
			t.Fatal(err)
		}
	}
	_ = s.Subscribe(t.Context(), "barrier")
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err = s.Receive(ctx); !errors.Is(err, broadcast.ErrSlowConsumer) {
		t.Fatalf("separate subject allowances escaped aggregate budget: %v", err)
	}
}

func TestNATSRemovalReclaimsQueuedNativeAndCanonicalBytes(t *testing.T) {
	url := endpoint(t)
	o := options("unused:1")
	o.ClientOptions.Url = url
	o.Fanout.MaxEventBytes = 512
	o.Fanout.BufferBytes = 1024
	o.Fanout.BufferEvents = 8
	f := owned(t, o)
	s, err := f.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Subscribe(t.Context(), "room:1", "room:2"); err != nil {
		t.Fatal(err)
	}
	e := event()
	e.Data = []byte(`"` + strings.Repeat("x", 200) + `"`)
	for range 3 {
		if err = f.Publish(t.Context(), e); err != nil {
			t.Fatal(err)
		}
	}
	if err = s.Unsubscribe(t.Context(), "room:1"); err != nil {
		t.Fatal(err)
	}
	e.Channel = "room:2"
	for range 3 {
		if err = f.Publish(t.Context(), e); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for range 3 {
		got, err := s.Receive(ctx)
		if err != nil || got.Channel != "room:2" {
			t.Fatalf("removed data retained or budget leaked: %v", err)
		}
	}
}
