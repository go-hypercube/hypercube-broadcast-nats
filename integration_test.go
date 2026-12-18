package nats

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/broadcasttest"
)

func endpoint(t *testing.T) string {
	t.Helper()
	url := os.Getenv("BROADCAST_TEST_NATS_URL")
	if url == "" {
		t.Skip("set BROADCAST_TEST_NATS_URL for real NATS tests")
	}
	return url
}

func TestNATSConformance(t *testing.T) {
	url := endpoint(t)
	broadcasttest.RunFanout(t, func(t *testing.T) broadcast.Fanout {
		t.Helper()
		o := options("unused:1")
		o.ClientOptions.Url = url
		o.Fanout.Timeout = 0
		o.Fanout.Namespace = "test-" + rand.Text()
		return owned(t, o)
	})
}

func TestNATSCrossInstanceAndNamespace(t *testing.T) {
	url := endpoint(t)
	o := options("unused:1")
	o.ClientOptions.Url = url
	o.Fanout.Namespace = "test-" + rand.Text()
	a := owned(t, o)
	b := owned(t, o)
	o.Fanout.Namespace = "other-" + rand.Text()
	other := owned(t, o)
	s, err := a.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Subscribe(t.Context(), "room:1"); err != nil {
		t.Fatal(err)
	}
	e := event()
	e.ID = "isolated"
	if err = other.Publish(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	e.ID = "shared"
	if err = b.Publish(t.Context(), e); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	got, err := s.Receive(ctx)
	if err != nil || got.ID != "shared" {
		t.Fatal("cross-instance isolation failed", err)
	}
}
