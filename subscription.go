package nats

import (
	"context"
	"sync"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	sdk "github.com/nats-io/nats.go"
)

// queuedEvent owns one complete canonical event encoding and its budget charge.
type (
	queuedEvent struct {
		raw     []byte
		channel string
		size    int
	}
	// reconciliation asks the sole receiver to discard physically retained removed
	// channel data and reclaim tickets for native-dropped in-flight messages.
	reconciliation struct {
		removed map[string]bool
		done    chan struct{}
	}
)

// subscription owns one shared bounded native message channel, one demultiplexer,
// all exact subjects and one aggregate count/byte budget across both queue layers.
type subscription struct {
	fanout       *Fanout                      // fanout remains borrowed until cleanup joins.
	connection   *connection                  // connection is independently owned by this session.
	life         context.Context              // life retains original Open context and fanout lifetime.
	cancel       context.CancelFunc           // cancel terminates the complete session.
	stopFanout   func() bool                  // stopFanout unregisters the shared lifetime callback.
	fanoutDone   chan struct{}                // fanoutDone joins a callback that raced teardown.
	mu           sync.Mutex                   // mu protects membership, canonical queues and terminal state.
	terminal     error                        // terminal always has priority over queued events.
	members      map[string]bool              // members are exact local logical memberships.
	nativeSubs   map[string]*sdk.Subscription // nativeSubs contains no queue groups.
	raw          chan *sdk.Msg                // raw is the single native channel for every subject.
	queue        []queuedEvent                // queue retains only canonical full event bytes.
	budget       budget                       // budget accounts native plus canonical retention together.
	notify       chan struct{}                // notify coalesces nonblocking application wakeups.
	controls     chan reconciliation          // controls is one bounded receiver command slot.
	gate         chan struct{}                // gate serializes all complete changes/flushes.
	changes      sync.WaitGroup               // changes retains command owners through cleanup.
	receiverDone chan struct{}                // receiverDone joins conversion/reconciliation work.
	joined       chan struct{}                // joined closes after native/callback resources are released.
}

// Open performs the native INFO/CONNECT/PONG handshake and owns a new independent
// subscription connection. A short establishment timeout is never retained.
func (f *Fanout) Open(parent context.Context) (telemetryResult0 broadcast.Subscription, telemetryResult1 error) {
	parent, telemetryFinish := broadcast.StartOperation(parent, f.options.Fanout.Instrumentation, "open", "internal")
	defer telemetryFinish(&telemetryResult1)

	if err := f.begin(); err != nil {
		return nil, err
	}
	defer f.workers.Done()
	if err := parent.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := f.operation(parent)
	defer cancel()
	c, err := f.newConnection(ctx)
	if err != nil {
		f.retire(c)
		return nil, classify("open", err, false, ctx)
	}
	life, end := context.WithCancel(parent)
	limits := f.options.Fanout
	s := &subscription{fanout: f, connection: c, life: life, cancel: end, members: make(map[string]bool), nativeSubs: make(map[string]*sdk.Subscription), raw: make(chan *sdk.Msg, limits.BufferEvents), notify: make(chan struct{}, 1), controls: make(chan reconciliation, 1), gate: make(chan struct{}, 1), fanoutDone: make(chan struct{}), receiverDone: make(chan struct{}), joined: make(chan struct{}), budget: budget{maxCount: limits.BufferEvents, maxBytes: limits.BufferBytes, native: make(map[string][]int)}}
	s.gate <- struct{}{}
	s.stopFanout = context.AfterFunc(f.life, func() { defer close(s.fanoutDone); end() })
	if f.life.Err() != nil {
		end()
	}
	c.session.Store(s)
	if failure := c.rejection(); failure != nil {
		s.fail(failure)
	}
	f.workers.Add(1)
	go s.receiver()
	go s.cleanup()
	return s, nil
}

// fail commits only the first terminal cause. Storage is released by its owners
// during joined cleanup, preserving actual byte charges until references vanish.
func (s *subscription) fail(err error) {
	s.mu.Lock()
	if s.terminal == nil {
		s.terminal = err
	}
	s.mu.Unlock()
	s.cancel()
}

// failure prioritizes terminal lifetime state over all data queues.
func (s *subscription) failure() error {
	if err := s.life.Err(); err != nil {
		s.fail(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.terminal
}

// receiver is the only consumer of the native channel. Reconciliation runs here
// so no removed native message can remain uncharged while its bytes are retained.
func (s *subscription) receiver() {
	defer close(s.receiverDone)
	for {
		if s.failure() != nil {
			return
		}
		select {
		case command := <-s.controls:
			s.reconcile(command)
			continue
		default:
		}
		select {
		case <-s.life.Done():
			return
		case command := <-s.controls:
			s.reconcile(command)
		case m := <-s.raw:
			if m != nil {
				s.consume(m)
			}
		}
	}
}

// consume transfers one native reservation into canonical queue ownership.
func (s *subscription) consume(m *sdk.Msg) {
	size, err := s.budget.take(m.Subject)
	if err != nil {
		s.fail(err)
		return
	}
	e, err := broadcast.DecodeEvent(m.Data, s.fanout.options.Fanout.MaxEventBytes)
	if err != nil {
		s.budget.release(size)
		s.fail(safe("decode ingress", broadcast.ErrUnavailable, err))
		return
	}
	subject, _ := broadcast.ChannelTopic(s.fanout.options.Fanout.Namespace, e.Channel)
	if subject != m.Subject {
		s.budget.release(size)
		s.fail(safe("topic mismatch", broadcast.ErrInvalidEvent))
		return
	}
	canonical, err := broadcast.EncodeEvent(e, s.fanout.options.Fanout.MaxEventBytes)
	if err != nil {
		s.budget.release(size)
		s.fail(err)
		return
	}
	s.mu.Lock()
	if s.terminal != nil || !s.members[e.Channel] {
		s.mu.Unlock()
		s.budget.release(size)
		return
	}
	if err = s.budget.canonical(size, len(canonical)); err != nil {
		s.mu.Unlock()
		s.budget.release(size)
		s.fail(err)
		return
	}
	s.queue = append(s.queue, queuedEvent{raw: canonical, channel: e.Channel, size: len(canonical)})
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

// reconcile executes only after a real UNSUB flush PONG. The native parser has
// enqueued or discarded all preceding old-subject frames by that barrier.
func (s *subscription) reconcile(command reconciliation) {
	defer close(command.done)
	s.mu.Lock()
	for channel := range command.removed {
		delete(s.members, channel)
	}
	s.mu.Unlock()
	// Snapshot the current prefix: every old native frame is already in it, and
	// newer unrelated traffic must not turn this finite discard into an endless loop.
	pending := len(s.raw)
	for range pending {
		m := <-s.raw
		if m != nil {
			s.consume(m)
		}
	}
	s.mu.Lock()
	kept := s.queue[:0]
	for _, q := range s.queue {
		if command.removed[q.channel] {
			s.budget.release(q.size)
		} else {
			kept = append(kept, q)
		}
	}
	clear(s.queue[len(kept):])
	s.queue = kept
	if len(s.queue) == 0 {
		s.queue = nil
	}
	s.mu.Unlock()
	for channel := range command.removed {
		subject, _ := broadcast.ChannelTopic(s.fanout.options.Fanout.Namespace, channel)
		s.budget.discardNative(subject)
	}
}

// cleanup interrupts native producers before clearing retained representations.
// It joins changes, receiver and bounded application notification work.
func (s *subscription) cleanup() {
	defer s.fanout.workers.Done()
	<-s.life.Done()
	s.fail(s.life.Err())
	s.connection.interrupt()
	s.changes.Wait()
	s.connection.client.Close()
	s.connection.guard.seal()
	<-s.receiverDone
	for {
		select {
		case <-s.raw:
			continue
		default:
			goto drained
		}
	}
drained:
	s.mu.Lock()
	s.queue = nil
	s.members = nil
	s.nativeSubs = nil
	s.mu.Unlock()
	s.budget.reset()
	s.fanout.retire(s.connection)
	if !s.stopFanout() {
		<-s.fanoutDone
	}
	close(s.joined)
}

// Subscribe validates before acknowledged exact subscription with no queue group.
func (s *subscription) Subscribe(ctx context.Context, channels ...string) (telemetryResult0 error) {
	ctx, telemetryFinish := broadcast.StartOperation(ctx, s.fanout.options.Fanout.Instrumentation, "subscribe", "internal")

	defer telemetryFinish(&telemetryResult0)

	return s.change(ctx, true, channels)
}

// Unsubscribe acknowledges remote removal and physically discards queued data.
func (s *subscription) Unsubscribe(ctx context.Context, channels ...string) (telemetryResult0 error) {
	ctx, telemetryFinish := broadcast.StartOperation(ctx, s.fanout.options.Fanout.Instrumentation, "unsubscribe", "internal")
	defer telemetryFinish(&telemetryResult0)

	return s.change(ctx, false, channels)
}

// change serializes the full backend mutation, real flush barrier and local
// reconciliation. A canceled, rejected or ambiguous change ends the session.
func (s *subscription) change(parent context.Context, add bool, channels []string) error {
	if err := s.failure(); err != nil {
		return err
	}
	requested := make(map[string]string, len(channels))
	for _, channel := range channels {
		subject, err := broadcast.ChannelTopic(s.fanout.options.Fanout.Namespace, channel)
		if err != nil {
			return err
		}
		requested[channel] = subject
	}
	s.mu.Lock()
	if s.terminal != nil {
		err := s.terminal
		s.mu.Unlock()
		return err
	}
	s.changes.Add(1)
	s.mu.Unlock()
	defer s.changes.Done()
	ctx, cancel := s.fanout.operation(parent)
	defer cancel()
	if err := acquire(ctx, s.gate); err != nil {
		s.fail(err)
		return err
	}
	defer func() { s.gate <- struct{}{} }()
	if err := s.failure(); err != nil {
		return err
	}
	pending := make(map[string]string)
	s.mu.Lock()
	for channel, subject := range requested {
		if s.members[channel] != add {
			pending[channel] = subject
			if add {
				s.members[channel] = true
			}
		}
	}
	s.mu.Unlock()
	if len(pending) == 0 {
		return nil
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { defer close(done); s.fail(ctx.Err()); s.connection.interrupt() })
	defer func() {
		if !stop() {
			<-done
		}
	}()
	expected := s.connection.nextBarrier()
	var err error
	for channel, subject := range pending {
		if add {
			var native *sdk.Subscription
			native, err = s.connection.client.ChanSubscribe(subject, s.raw)
			if err == nil {
				s.mu.Lock()
				s.nativeSubs[channel] = native
				s.mu.Unlock()
			}
		} else {
			s.mu.Lock()
			native := s.nativeSubs[channel]
			s.mu.Unlock()
			if native != nil {
				err = native.Unsubscribe()
			}
		}
		if err != nil {
			break
		}
	}
	if err == nil {
		err = s.connection.barrier(ctx, expected)
	}
	if err != nil {
		if cause := s.connection.rejection(); cause != nil {
			err = safe("subscription change", cause, err)
		}
		s.fail(classify("subscription change", err, false, ctx))
		return s.failure()
	}
	if !add {
		removed := make(map[string]bool, len(pending))
		s.mu.Lock()
		for channel := range pending {
			removed[channel] = true
			delete(s.nativeSubs, channel)
		}
		s.mu.Unlock()
		request := reconciliation{removed: removed, done: make(chan struct{})}
		select {
		case s.controls <- request:
		case <-ctx.Done():
			s.fail(ctx.Err())
			return s.failure()
		case <-s.life.Done():
			return s.failure()
		}
		select {
		case <-request.done:
		case <-ctx.Done():
			s.fail(ctx.Err())
		case <-s.life.Done():
		}
		return s.failure()
	}
	return s.failure()
}

// Receive delivers owned Data while retaining cancellation isolation from the
// native shared session and prioritizing terminal state over queued messages.
func (s *subscription) Receive(ctx context.Context) (telemetryResult0 broadcast.Event, telemetryResult1 error) {
	ctx, telemetryFinish := broadcast.StartOperation(ctx, s.fanout.options.Fanout.Instrumentation, "receive", "internal")
	defer telemetryFinish(&telemetryResult1)

	for {
		if err := s.failure(); err != nil {
			return broadcast.Event{}, err
		}
		if err := ctx.Err(); err != nil {
			return broadcast.Event{}, err
		}
		s.mu.Lock()
		if s.terminal != nil {
			err := s.terminal
			s.mu.Unlock()
			return broadcast.Event{}, err
		}
		if len(s.queue) > 0 {
			q := s.queue[0]
			s.queue[0] = queuedEvent{}
			s.queue = s.queue[1:]
			if len(s.queue) == 0 {
				s.queue = nil
			}
			s.mu.Unlock()
			s.budget.release(q.size)
			return broadcast.DecodeEvent(q.raw, s.fanout.options.Fanout.MaxEventBytes)
		}
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return broadcast.Event{}, ctx.Err()
		case <-s.life.Done():
		case <-s.notify:
		}
	}
}

// Close terminates and joins this owner only; injected fanout remains usable.
func (s *subscription) Close(ctx context.Context) error {
	s.fail(broadcast.ErrClosed)
	select {
	case <-s.joined:
		return nil
	default:
	}
	select {
	case <-s.joined:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
