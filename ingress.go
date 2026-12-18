package nats

import (
	"bufio"
	"bytes"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// ingressConn caps line/header/payload allocations before native parsing. It
// streams bodies directly, preserving at most 4096 bytes of socket read-ahead.
type ingressConn struct {
	net.Conn                                 // Conn is a verified transport above TLS.
	readMu   sync.Mutex                      // readMu joins an in-progress observation after cancellation interrupts I/O.
	sealed   bool                            // sealed permanently prevents callbacks/reservations after joined cleanup.
	reader   *bufio.Reader                   // reader has a fixed control-line/read-ahead budget.
	maximum  int                             // maximum bounds the complete serialized event body.
	pending  []byte                          // pending contains one small validated protocol line.
	body     int64                           // body is the remaining frame body plus CRLF.
	tail     [2]byte                         // tail verifies the body terminator without retaining the body.
	reserve  func(string, string, int) error // reserve charges aggregate native retention before allocation.
	observe  func(string)                    // observe latches errors/PONG before exposing them to native parsing.
	halt     func() error                    // halt prevents a latched terminal protocol failure reaching later PONGs.
	failed   error                           // failed permanently fences malformed ingress.
	invalid  func(error)                     // invalid commits terminal state before SDK error callbacks can lag.
}

// newIngress installs bounded plaintext framing above a verified transport.
func newIngress(c net.Conn, maximum int, reserve func(string, string, int) error, observe func(string)) *ingressConn {
	return &ingressConn{Conn: c, reader: bufio.NewReaderSize(c, 4096), maximum: maximum, reserve: reserve, observe: observe}
}

// Read returns only validated headers and already-reserved frame bodies.
func (c *ingressConn) Read(p []byte) (n int, err error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	if c.sealed {
		return 0, broadcast.ErrClosed
	}
	defer func() {
		if err != nil && c.invalid != nil {
			c.invalid(err)
		}
	}()
	if len(p) == 0 {
		return 0, nil
	}
	if c.failed != nil {
		return 0, c.failed
	}
	if len(c.pending) > 0 {
		n := copy(p, c.pending)
		c.pending = c.pending[n:]
		return n, nil
	}
	if c.halt != nil {
		if err := c.halt(); err != nil {
			c.failed = err
			return 0, err
		}
	}
	if c.body > 0 {
		n, err := c.reader.Read(p[:min(int64(len(p)), c.body)])
		for _, b := range p[:n] {
			c.tail[0] = c.tail[1]
			c.tail[1] = b
		}
		c.body -= int64(n)
		if err != nil {
			c.failed = err
			return n, err
		}
		if c.body == 0 && c.tail != [2]byte{'\r', '\n'} {
			c.failed = broadcast.ErrInvalidEvent
			return 0, c.failed
		}
		return n, nil
	}
	line, err := c.reader.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			err = broadcast.ErrTooLarge
		}
		c.failed = err
		return 0, err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		c.failed = broadcast.ErrInvalidEvent
		return 0, c.failed
	}
	text := string(line[:len(line)-2])
	fields := strings.Fields(text)
	if len(fields) == 0 {
		c.failed = broadcast.ErrInvalidEvent
		return 0, c.failed
	}
	switch fields[0] {
	case "MSG", "HMSG":
		header := fields[0] == "HMSG"
		minimum := 4
		if header {
			minimum = 5
		}
		if len(fields) != minimum && len(fields) != minimum+1 {
			c.failed = broadcast.ErrInvalidEvent
			break
		}
		length, err := strconv.ParseInt(fields[len(fields)-1], 10, 64)
		if err != nil || length < 0 {
			c.failed = broadcast.ErrTooLarge
			break
		}
		headerBytes := int64(0)
		if header {
			headerBytes, err = strconv.ParseInt(fields[len(fields)-2], 10, 64)
			if err != nil || headerBytes < 12 || headerBytes > 4096 || headerBytes > length {
				c.failed = broadcast.ErrTooLarge
				break
			}
		}
		if length-headerBytes > int64(c.maximum) || length > int64(^uint(0)>>1)-2 {
			c.failed = broadcast.ErrTooLarge
			break
		}
		if _, err = strconv.ParseUint(fields[2], 10, 64); err != nil || len(fields[1]) > 512 {
			c.failed = broadcast.ErrInvalidEvent
			break
		}
		if c.reserve != nil {
			if err = c.reserve(fields[1], fields[2], int(length)); err != nil {
				c.failed = err
				break
			}
		}
		c.body = length + 2
	case "PING", "PONG", "+OK":
		if len(fields) != 1 {
			c.failed = broadcast.ErrInvalidEvent
		}
	case "INFO", "-ERR":
	default:
		c.failed = broadcast.ErrInvalidEvent
	}
	if c.failed != nil {
		return 0, c.failed
	}
	if c.observe != nil {
		c.observe(text)
	}
	if c.halt != nil {
		if failure := c.halt(); failure != nil {
			c.failed = failure
			return 0, failure
		}
	}
	c.pending = bytes.Clone(line)
	n = copy(p, c.pending)
	c.pending = c.pending[n:]
	return n, nil
}

// joinObservation runs after the physical transport is interrupted. A read that
// already obtained a complete PONG must finish recording it before classification.
//
//nolint:staticcheck // SA2001: acquiring the read lock is the join, with no state mutation required.
func (c *ingressConn) joinObservation() { c.readMu.Lock(); c.readMu.Unlock() }

// seal joins the active observation and prevents any subsequent SDK read from
// reserving bytes or invoking owner callbacks after accounting is released.
func (c *ingressConn) seal() { c.readMu.Lock(); c.sealed = true; c.pending = nil; c.readMu.Unlock() }

// The guard retains the complete standard transport interface.
var _ net.Conn = (*ingressConn)(nil)
