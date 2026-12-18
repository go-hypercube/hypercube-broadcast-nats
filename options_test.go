package nats

import (
	"context"
	"errors"
	"net"
	"testing"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	sdk "github.com/nats-io/nats.go"
)

// neverDial is a context-capable custom native dialer used to prove no-I/O New.
type neverDial struct{ called *bool }

func (d *neverDial) Dial(string, string) (net.Conn, error) {
	*d.called = true
	return nil, errors.New("dial")
}

func (d *neverDial) DialContext(context.Context, string, string) (net.Conn, error) {
	*d.called = true
	return nil, errors.New("dial")
}

func TestNATSConstructorSnapshotAndAuthValidation(t *testing.T) {
	called := false
	urls := []string{"nats://127.0.0.1:1"}
	o := Options{Fanout: broadcast.FanoutOptions{Namespace: "test"}, ClientOptions: sdk.Options{Servers: urls, CustomDialer: &neverDial{called: &called}}}
	f := owned(t, o)
	urls[0] = "nats://mutated:1"
	if called || f.options.ClientOptions.Servers[0] != "nats://127.0.0.1:1" {
		t.Fatal("constructor dialed or retained mutable URLs")
	}
	for _, native := range []sdk.Options{{}, {Url: "ws://localhost:1"}, {Url: "nats://user:pass@localhost:1", Token: "token"}, {Url: "nats://token@localhost:1", User: "user", Password: "pass"}, {Url: "nats://localhost:1", Token: "token", User: "user"}} {
		if _, err := New(Options{Fanout: broadcast.FanoutOptions{Namespace: "test"}, ClientOptions: native}); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
}
