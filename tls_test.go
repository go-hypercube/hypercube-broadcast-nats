package nats

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math/big"
	"strings"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast-nats/internal/testkit"
)

// tlsFixture creates a fresh test trust root and dual-purpose fixture identity.
func tlsFixture(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"localhost"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(parsed)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, pool
}

func TestNATSTLSGuardAndHandshakeModes(t *testing.T) {
	cert, roots := tlsFixture(t)
	for _, first := range []bool{false, true} {
		t.Run(fmt.Sprint(first), func(t *testing.T) {
			srv := testkit.Start(t, &tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert}, first, func(c *testkit.Conn, args []string, _ []byte) bool {
				if args[0] == "PING" {
					_, err := io.WriteString(c, "PONG\r\n")
					return err == nil
				}
				return true
			})
			o := options(srv.Addr)
			o.ClientOptions.TLSConfig = &tls.Config{RootCAs: roots, ServerName: "localhost", Certificates: []tls.Certificate{cert}}
			o.ClientOptions.TLSHandshakeFirst = first
			f := owned(t, o)
			if err := f.Publish(t.Context(), event()); err != nil {
				t.Fatal(err)
			}
			if !first {
				trusted := false
				for _, server := range f.publisher.client.DiscoveredServers() {
					if strings.Contains(server, "untrusted.example") {
						t.Fatal("plaintext discovery trusted after TLS")
					}
					if strings.Contains(server, "localhost:14222") {
						trusted = true
					}
				}
				if !trusted {
					t.Fatal("authenticated discovery lost")
				}
			}

			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if err := f.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestNATSTLSRejectsUnverifiedPeer(t *testing.T) {
	cert, roots := tlsFixture(t)
	srv := testkit.Start(t, &tls.Config{Certificates: []tls.Certificate{cert}}, true, nil)
	o := options(srv.Addr)
	o.ClientOptions.TLSHandshakeFirst = true
	o.ClientOptions.TLSConfig = &tls.Config{RootCAs: roots, ServerName: "wrong.example"}
	f := owned(t, o)
	err := f.Publish(t.Context(), event())
	var mismatch x509.HostnameError
	if !errors.Is(err, broadcast.ErrUnavailable) || !errors.As(err, &mismatch) {
		t.Fatal("lost verified TLS failure", err)
	}
}

func TestNATSTLSRequiresTrustAndClientIdentity(t *testing.T) {
	cert, roots := tlsFixture(t)
	for _, missingRoot := range []bool{false, true} {
		t.Run(fmt.Sprint(missingRoot), func(t *testing.T) {
			srv := testkit.Start(t, &tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert}, true, nil)
			o := options(srv.Addr)
			o.ClientOptions.TLSHandshakeFirst = true
			o.ClientOptions.TLSConfig = &tls.Config{RootCAs: roots, ServerName: "localhost"}
			if missingRoot {
				o.ClientOptions.TLSConfig.RootCAs = x509.NewCertPool()
				o.ClientOptions.TLSConfig.Certificates = []tls.Certificate{cert}
			}
			f := owned(t, o)
			if err := f.Publish(t.Context(), event()); !errors.Is(err, broadcast.ErrUnavailable) || errors.Is(err, broadcast.ErrSubmissionUncertain) {
				t.Fatal("unverified identity accepted or marked submitted", err)
			}
		})
	}
}

func TestNATSTLSIngressBoundAboveVerifiedTransport(t *testing.T) {
	cert, roots := tlsFixture(t)
	for _, first := range []bool{false, true} {
		t.Run(fmt.Sprint(first), func(t *testing.T) {
			srv := testkit.Start(t, &tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert}, first, func(c *testkit.Conn, args []string, _ []byte) bool {
				if args[0] == "SUB" {
					_, err := fmt.Fprintf(c, "MSG %s %s 999999999999\r\n", args[1], args[2])
					return err == nil
				}
				if args[0] == "PING" {
					_, err := io.WriteString(c, "PONG\r\n")
					return err == nil
				}
				return true
			})
			o := options(srv.Addr)
			o.ClientOptions.TLSConfig = &tls.Config{RootCAs: roots, ServerName: "localhost", Certificates: []tls.Certificate{cert}}
			o.ClientOptions.TLSHandshakeFirst = first
			f := owned(t, o)
			s, err := f.Open(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			_ = s.Subscribe(ctx, "room:1")
			if _, err = s.Receive(ctx); !errors.Is(err, broadcast.ErrTooLarge) {
				t.Fatalf("TLS ingress declaration was not capped: %v", err)
			}
		})
	}
}
