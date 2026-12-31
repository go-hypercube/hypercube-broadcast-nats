package nats

import (
	"context"
	"io"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast-nats/internal/testkit"
)

// TestTraceCarrierIngress verifies the backend preserves bounded metadata through canonical queues.
func TestTraceCarrierIngress(t *testing.T) {
	e := event()
	e.Carrier = map[string]string{"traceparent": "parent"}
	raw, err := broadcast.EncodeEvent(e, 65536)
	if err != nil {
		t.Fatal(err)
	}
	srv := testkit.Start(t, nil, false, func(c *testkit.Conn, args []string, _ []byte) bool {
		if args[0] == "SUB" {
			return testkit.Message(c, args[1], args[2], raw) == nil
		}
		if args[0] == "PING" {
			_, err := io.WriteString(c, "PONG\r\n")
			return err == nil
		}
		return true
	})
	f := owned(t, options(srv.Addr))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	s, err := f.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Subscribe(ctx, "room:1"); err != nil {
		t.Fatal(err)
	}
	got, err := s.Receive(ctx)
	if err != nil || got.Carrier["traceparent"] != "parent" {
		t.Fatal(got, err)
	}
}
