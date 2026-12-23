package qlab

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/osc"
)

const (
	// duplicateWindow covers QLab silently ignoring a message byte-identical to
	// the one it received just before (measured at 80–100ms from QLab's receipt,
	// over both UDP and TCP; a different message in between resets it).
	duplicateWindow = 150 * time.Millisecond

	// lateWindow is how long the reply to an abandoned request is still
	// expected, and lateGrace how long a reply that may be that one is held
	// back in case the right one follows. See waiter.
	lateWindow = 5 * time.Second
	lateGrace  = 250 * time.Millisecond
)

// sender is the sending side of one QLab endpoint. It remembers when each
// packet last went out, so requests can avoid QLab's duplicate window, and
// which requests are waiting for a reply. It never holds its lock while
// waiting, so a request sitting out the window doesn't delay a /go.
type sender struct {
	// write sends pkt, calling starting (if set) right before. Calls to
	// starting happen in the order the packets go out.
	write func(ctx context.Context, pkt []byte, starting func()) error

	mu      sync.Mutex
	last    map[string]time.Time // packet bytes -> last sent (or answered)
	waiters map[string][]*waiter // sent address -> requests in the order sent
}

func newSender(write func(context.Context, []byte, func()) error) *sender {
	return &sender{write: write, last: map[string]time.Time{}, waiters: map[string][]*waiter{}}
}

// send writes pkt immediately. A duplicate inside QLab's window is dropped by
// QLab, which is what a double-fired action wants.
func (s *sender) send(ctx context.Context, pkt []byte) error {
	s.touch(pkt)
	return s.write(ctx, pkt, nil)
}

// sendFresh first waits out QLab's duplicate window for pkt, since a
// swallowed request would otherwise hang until its deadline.
func (s *sender) sendFresh(ctx context.Context, pkt []byte, starting func()) error {
	for {
		s.mu.Lock()
		wait := duplicateWindow - time.Since(s.last[string(pkt)])
		if wait <= 0 {
			s.touchLocked(pkt) // claims the window: an identical request now waits for this one
		}
		s.mu.Unlock()
		if wait <= 0 {
			return s.write(ctx, pkt, starting)
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// touch starts pkt's window when it is sent, and again when its reply
// arrives: QLab's window runs from when *it* received the message, which on a
// slow link is well after we sent it.
func (s *sender) touch(pkt []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.touchLocked(pkt)
}

func (s *sender) touchLocked(pkt []byte) {
	now := time.Now()
	s.last[string(pkt)] = now
	if len(s.last) > 64 {
		for k, t := range s.last {
			if now.Sub(t) > duplicateWindow {
				delete(s.last, k)
			}
		}
	}
}

// waiter is one request in the queue for its address.
//
// QLab's replies carry no ID, so they are matched to requests in the order
// sent. A request that gave up stays queued for lateWindow, because its reply
// may still come and must not be taken for the next request's. But it may
// also have been lost, so a reply that could be either is not thrown away: it
// is held for the next live request, which gets the following reply if one
// arrives within lateGrace, and the held one if not. A reply later than that
// can still be mistaken for the next one's; nothing on the wire tells.
type waiter struct {
	ch      chan osc.Message // buffered; receives at most one reply
	expires time.Time        // set once abandoned: when to stop expecting its reply

	held      *osc.Message // reply that may belong to an earlier, abandoned request
	heldUntil time.Time    // that request's expires
	timer     *time.Timer  // ends lateGrace
}

func (w *waiter) abandoned() bool { return !w.expires.IsZero() }

// expect queues w for the next reply to address.
func (s *sender) expect(address string, w *waiter) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waiters[address] = append(s.waiters[address], w)
}

// abandon gives up on w's reply. If there is one after all, delivered just
// now or held as possibly someone else's, it is returned.
func (s *sender) abandon(address string, w *waiter) (osc.Message, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.settleLocked(address, w)
	select {
	case m := <-w.ch:
		return m, true
	default:
	}
	// Set even if w isn't queued yet: a write already under way may still do that.
	w.expires = time.Now().Add(lateWindow)
	time.AfterFunc(lateWindow+time.Millisecond, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.pruneLocked(address)
	})
	return osc.Message{}, false
}

// settleLocked gives w its held reply, if any. One reply is then still
// unaccounted for, so w stays queued in place of the request it came from.
func (s *sender) settleLocked(address string, w *waiter) {
	if w.held == nil {
		return
	}
	w.timer.Stop()
	w.ch <- *w.held
	w.held, w.expires = nil, w.heldUntil
	s.pruneLocked(address)
}

// pruneLocked drops abandoned requests whose reply is no longer expected.
func (s *sender) pruneLocked(address string) {
	now := time.Now()
	q := slices.DeleteFunc(s.waiters[address], func(w *waiter) bool {
		return w.abandoned() && !now.Before(w.expires)
	})
	if len(q) == 0 {
		delete(s.waiters, address)
	} else {
		s.waiters[address] = q
	}
}

// offer matches m against the requests waiting on address. It reports
// whether one took it, and returns the reply that one had been holding, now
// known to be a late one.
func (s *sender) offer(address string, m osc.Message) (taken bool, late []osc.Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(address)
	q := s.waiters[address]
	i := slices.IndexFunc(q, func(w *waiter) bool { return !w.abandoned() })
	if len(q) == 0 {
		return false, nil
	}
	first := q[0]
	if len(q) == 1 {
		delete(s.waiters, address)
	} else {
		s.waiters[address] = q[1:]
	}
	if i < 0 {
		return false, nil // a late reply, and nobody is waiting for another
	}
	w := q[i]
	if w.held != nil {
		w.timer.Stop()
		late = append(late, *w.held)
		w.held = nil
	}
	if first == w {
		w.ch <- m
		return true, late
	}
	w.held = &m
	if first.expires.After(w.heldUntil) {
		w.heldUntil = first.expires
	}
	w.timer = time.AfterFunc(lateGrace, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if w.held == &m {
			s.settleLocked(address, w)
		}
	})
	return true, late
}

// deliver hands a /reply message to the oldest request waiting on its
// address at any of outs, and returns the messages that answer no pending
// request. The OSC address mirrors what was sent ("/reply" + address); the
// JSON "address" field is checked too in case the two ever differ.
func deliver(outs []*sender, m osc.Message) (unclaimed []osc.Message) {
	sent, ok := strings.CutPrefix(m.Address, "/reply/")
	if !ok {
		return []osc.Message{m}
	}
	keys := []string{"/" + sent}
	if e, ok := parseEnvelope(m); ok && e.Address != keys[0] {
		keys = append(keys, e.Address)
	}
	for _, key := range keys {
		for _, s := range outs {
			if taken, late := s.offer(key, m); taken {
				return late
			}
		}
	}
	return []osc.Message{m}
}
