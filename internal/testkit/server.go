// Package testkit provides bounded, owned NATS protocol/TLS fault fixtures.
package testkit

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// Conn owns the fixture socket and cooperative handler lifetime.
type (
	Conn struct {
		net.Conn
		Context context.Context
	}
	// Server joins the listener and every accepted handler at test cleanup.
	Server struct {
		Addr     string
		listener net.Listener
		cancel   context.CancelFunc
		mu       sync.Mutex
		sockets  map[net.Conn]bool
		workers  sync.WaitGroup
	}
)

// INFO contains deterministic metadata and no production credentials.
const INFO = "INFO {\"server_id\":\"fixture\",\"version\":\"2.15.3\",\"proto\":1,\"headers\":true,\"max_payload\":1048576}\r\n"

// Start serves plaintext, INFO-then-TLS, or TLS-first NATS handshake modes.
func Start(t *testing.T, tlsConfig *tls.Config, tlsFirst bool, handle func(*Conn, []string, []byte) bool) *Server {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{Addr: listener.Addr().String(), listener: listener, cancel: cancel, sockets: make(map[net.Conn]bool)}
	s.workers.Go(func() {
		for {
			raw, err := listener.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			if ctx.Err() != nil {
				s.mu.Unlock()
				_ = raw.Close()
				return
			}
			s.sockets[raw] = true
			s.mu.Unlock()
			s.workers.Go(func() {
				defer func() { _ = raw.Close(); s.mu.Lock(); delete(s.sockets, raw); s.mu.Unlock() }()
				transport := raw
				if tlsConfig != nil && !tlsFirst {
					_, err = io.WriteString(raw, strings.Replace(INFO, "\"headers\":true", "\"headers\":true,\"tls_required\":true,\"connect_urls\":[\"untrusted.example:4222\"]", 1))
					if err != nil {
						return
					}
				}
				if tlsConfig != nil {
					secure := tls.Server(raw, tlsConfig)
					if secure.HandshakeContext(ctx) != nil {
						return
					}
					transport = secure
				}
				if tlsConfig == nil || tlsFirst {
					info := INFO
					if tlsConfig != nil {
						info = strings.Replace(info, "\"headers\":true", "\"headers\":true,\"tls_required\":true", 1)
					}
					if _, err = io.WriteString(transport, info); err != nil {
						return
					}
				}
				c := &Conn{Conn: transport, Context: ctx}
				reader := bufio.NewReaderSize(transport, 4096)
				initialPing := true
				for {
					line, err := reader.ReadString('\n')
					if err != nil {
						return
					}
					if len(line) > 4096 {
						return
					}
					args := strings.Fields(line)
					if len(args) == 0 {
						return
					}
					var data []byte
					if args[0] == "PUB" {
						length, err := strconv.Atoi(args[len(args)-1])
						if err != nil || length < 0 || length > 1<<20 {
							return
						}
						data = make([]byte, length+2)
						if _, err = io.ReadFull(reader, data); err != nil {
							return
						}
						data = data[:length]
					}
					if args[0] == "CONNECT" {
						continue
					}
					if args[0] == "PING" && initialPing {
						initialPing = false
						if _, err = io.WriteString(c, "PONG\r\n"); err != nil {
							return
						}
						if tlsConfig != nil && !tlsFirst {
							if _, err = io.WriteString(c, strings.Replace(INFO, "\"headers\":true", "\"headers\":true,\"connect_urls\":[\"localhost:14222\"]", 1)); err != nil {
								return
							}
						}
						continue
					}
					if handle != nil {
						if !handle(c, args, data) {
							return
						}
					} else if args[0] == "PING" {
						if _, err = io.WriteString(c, "PONG\r\n"); err != nil {
							return
						}
					}
				}
			})
		}
	})
	t.Cleanup(s.Close)
	return s
}

// Close interrupts all fixture I/O and joins cooperative handlers.
func (s *Server) Close() {
	s.cancel()
	_ = s.listener.Close()
	s.mu.Lock()
	for c := range s.sockets {
		_ = c.Close()
	}
	s.mu.Unlock()
	s.workers.Wait()
}

// Message sends a binary-safe Core NATS MSG frame without queue groups.
func Message(c io.Writer, subject, sid string, data []byte) error {
	_, err := fmt.Fprintf(c, "MSG %s %s %d\r\n%s\r\n", subject, sid, len(data), data)
	return err
}
