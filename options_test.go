package nats

import (
	"context"
	"crypto/tls"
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

func TestNATSOptionsSnapshotIncludesTLSAndLocalAddress(t *testing.T) {
	cert, roots := tlsFixture(t)
	original := cert.Certificate[0][0]
	local := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1234}
	resolver := &net.Resolver{PreferGo: true}
	o := options("unused:1")
	o.ClientOptions.Dialer = &net.Dialer{LocalAddr: local, Resolver: resolver}
	o.ClientOptions.TLSConfig = &tls.Config{RootCAs: roots, Certificates: []tls.Certificate{cert}, NextProtos: []string{"original"}}
	f := owned(t, o)
	local.Port = 5678
	local.IP[0] = 99
	resolver.PreferGo = false
	o.ClientOptions.TLSConfig.NextProtos[0] = "mutated"
	cert.Certificate[0][0] ^= 1
	copied := f.options.ClientOptions
	addr := copied.Dialer.LocalAddr.(*net.TCPAddr)
	if addr.Port != 1234 || addr.IP.String() != "127.0.0.1" || !copied.Dialer.Resolver.PreferGo {
		t.Fatal("dialer snapshot changed")
	}
	if copied.TLSConfig.RootCAs == roots || copied.TLSConfig.NextProtos[0] != "original" || copied.TLSConfig.Certificates[0].Certificate[0][0] != original {
		t.Fatal("TLS snapshot changed")
	}
}

func TestNATSRejectsConflictingNativeAuthenticationBeforeDial(t *testing.T) {
	for _, native := range []sdk.Options{
		{Servers: []string{"nats://token@one:4222", "nats://user:pass@two:4222"}},
		{Url: "nats://unused:4222", UserJWT: func() (string, error) { return "jwt", nil }},
		{Url: "nats://unused:4222", Token: "token", TokenHandler: func() string { return "another" }},
		{Url: "nats://unused:4222", User: "user", UserInfo: func() (string, string) { return "other", "pass" }},
	} {
		called := false
		native.CustomDialer = &neverDial{called: &called}
		f, err := New(Options{Fanout: broadcast.FanoutOptions{Namespace: "test"}, ClientOptions: native})
		if f != nil {
			_ = f.Close(t.Context())
		}
		if !errors.Is(err, broadcast.ErrInvalidOptions) || called {
			t.Errorf("invalid auth accepted: %v; dial=%v", err, called)
		}
	}
}

func TestNATSDialerMultipathPolicySnapshot(t *testing.T) {
	for _, override := range []*bool{nil, new(true), new(false)} {
		dialer := &net.Dialer{}
		dialer.SetMultipathTCP(true)
		o := options("unused:1")
		o.ClientOptions.Dialer = dialer
		o.ClientOptions.AllowMultipathTCP = override
		f := owned(t, o)
		want := true
		if override != nil {
			want = *override
			*override = !want
		}
		dialer.SetMultipathTCP(false)
		if f.options.ClientOptions.Dialer.MultipathTCP() != want {
			t.Fatal("explicit multipath policy lost or changed after New")
		}
	}
}
