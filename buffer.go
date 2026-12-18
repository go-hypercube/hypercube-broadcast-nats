package nats

import (
	"sync"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// budget accounts native pending frames and canonical driver queues together.
// A reservation begins before native payload allocation, transfers without a
// second queue allowance, and ends only after delivery or physical discard.
type budget struct {
	mu       sync.Mutex       // mu guards all counts and native reservation tickets.
	count    int              // count spans native channel plus driver queue.
	bytes    int              // bytes spans native frame bodies plus canonical envelopes.
	maxCount int              // maxCount is the aggregate event limit.
	maxBytes int              // maxBytes is the aggregate retained-byte limit.
	native   map[string][]int // native holds bounded FIFO wire-size tickets by subject.
}

// reserve charges before handing an MSG/HMSG length to the native parser.
func (b *budget) reserve(subject string, size int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.count >= b.maxCount || size > b.maxBytes-b.bytes {
		return broadcast.ErrSlowConsumer
	}
	b.count++
	b.bytes += size
	b.native[subject] = append(b.native[subject], size)
	return nil
}

// take transfers a native ticket to the sole receiver without releasing budget.
func (b *budget) take(subject string) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	tickets := b.native[subject]
	if len(tickets) == 0 {
		return 0, broadcast.ErrInvalidEvent
	}
	size := tickets[0]
	tickets[0] = 0
	tickets = tickets[1:]
	if len(tickets) == 0 {
		delete(b.native, subject)
	} else {
		b.native[subject] = tickets
	}
	return size, nil
}

// canonical adjusts one existing reservation to its actual retained encoding.
func (b *budget) canonical(old, size int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if size-old > b.maxBytes-b.bytes {
		return broadcast.ErrSlowConsumer
	}
	b.bytes += size - old
	return nil
}

// release ends a delivered/discarded representation's reservation.
func (b *budget) release(size int) { b.mu.Lock(); b.count--; b.bytes -= size; b.mu.Unlock() }

// discardNative releases frames the SDK dropped during an acknowledged removal.
// It runs only after the sole receiver drained all already-enqueued old frames.
func (b *budget) discardNative(subject string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, size := range b.native[subject] {
		b.count--
		b.bytes -= size
	}
	delete(b.native, subject)
}

// reset releases the accounting metadata only after native producers have joined.
func (b *budget) reset() { b.mu.Lock(); b.count = 0; b.bytes = 0; clear(b.native); b.mu.Unlock() }
