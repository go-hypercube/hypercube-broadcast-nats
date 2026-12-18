package nats

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// readerConn exposes fixed inbound bytes without owning another goroutine.
type readerConn struct {
	net.Conn
	reader io.Reader
}

func (c readerConn) Read(p []byte) (int, error) { return c.reader.Read(p) }
func TestNATSIngressAdvertisedLengths(t *testing.T) {
	for _, raw := range []string{"MSG subject 1 9999999999999\r\n", "HMSG subject 1 12 9999999999999\r\n", "HMSG subject 1 9999999999 99999999999\r\n"} {
		c := newIngress(readerConn{reader: bytes.NewBufferString(raw)}, 100, nil, nil)
		if _, err := io.ReadAll(c); !errors.Is(err, broadcast.ErrTooLarge) {
			t.Fatalf("oversize declaration accepted: %v", err)
		}
	}
}

func TestNATSIngressReservesBeforeSDKRetention(t *testing.T) {
	reserved := 0
	c := newIngress(readerConn{reader: bytes.NewBufferString("MSG subject 1 4\r\nnull\r\n")}, 100, func(subject, sid string, n int) error {
		if subject != "subject" || sid != "1" || n != 4 {
			t.Fatal("wrong reservation")
		}
		reserved++
		return broadcast.ErrSlowConsumer
	}, nil)
	if _, err := io.ReadAll(c); !errors.Is(err, broadcast.ErrSlowConsumer) || reserved != 1 {
		t.Fatalf("allocation not guarded: %d %v", reserved, err)
	}
}

func TestNATSIngressLatchesErrorBeforePong(t *testing.T) {
	var observed []string
	wire := "-ERR 'permission denied'\r\nPONG\r\n"
	c := newIngress(readerConn{reader: bytes.NewBufferString(wire)}, 100, nil, func(line string) { observed = append(observed, line) })
	raw, err := io.ReadAll(c)
	if err != nil || string(raw) != wire || len(observed) != 2 || observed[0] != "-ERR 'permission denied'" || observed[1] != "PONG" {
		t.Fatalf("barrier ordering lost: %v %v", observed, err)
	}
}
