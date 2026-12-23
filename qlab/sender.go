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
	// back in case the right one follows. See request.
	lateWindow = 5 * time.Second
	lateGrace  = 250 * time.Millisecond
)

// sender is the sending side of one QLab endpoint. It writes one packet at a
// time, keeps requests out of QLab's duplicate window, and matches replies to
// requests.
type sender struct {
	write   func(pkt []byte) error
	writing chan struct{} // full while a packet is being written

	mu       sync.Mutex            // never held while waiting
	last     string                // the packet sent most recently,
	lastTime time.Time             // and when it was sent or answered
	pending  map[string][]*request // by address, in the order sent
}

// request is one message waiting for its reply.
//
// QLab's replies carry no ID, so they are matched to requests in the order
// sent. A request that gave up stays queued for lateWindow, because its reply
// may still come and must not be taken for the next request's. But it may
// also have been lost, so a reply that could be either is not thrown away: it
// is held for the next live request, which gets the following reply if one
// arrives within lateGrace, and the held one if not. A reply later than that
// can still be mistaken for the next one's; nothing on the wire tells.
type request struct {
	address   string
	reply     chan osc.Message // buffered; receives at most one
	abandoned bool
	held      *osc.Message // may belong to an earlier, abandoned request
}

func newSender(write func(pkt []byte) error) *sender {
	return &sender{write: write, writing: make(chan struct{}, 1), pending: map[string][]*request{}}
}

// send writes pkt, giving up when ctx ends; a write already started then
// finishes by itself. With r set, it first waits out the duplicate window,
// since a swallowed request would hang until its deadline, and queues r for
// the reply. Without, a duplicate is QLab's to drop, which is what a
// double-fired action wants.
func (s *sender) send(ctx context.Context, pkt []byte, r *request) error {
	for {
		select {
		case s.writing <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		wait := s.register(pkt, r)
		if wait <= 0 {
			break
		}
		<-s.writing // others may send meanwhile
		if !sleep(ctx, wait) {
			return ctx.Err()
		}
	}
	result := make(chan error, 1)
	go func() {
		err := s.write(pkt)
		<-s.writing
		result <- err
	}()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// register records that pkt is sent now, and that r expects its reply. If r
// has to wait for the duplicate window first, it only returns how long.
func (s *sender) register(pkt []byte, r *request) (wait time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r != nil {
		if wait := duplicateWindow - time.Since(s.lastTime); wait > 0 && s.last == string(pkt) {
			return wait
		}
		s.pending[r.address] = append(s.pending[r.address], r)
	}
	s.last, s.lastTime = string(pkt), time.Now()
	return 0
}

// answered restarts pkt's duplicate window: QLab's runs from when *it*
// received the message, which on a slow link is well after we sent it.
func (s *sender) answered(pkt []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.last == string(pkt) {
		s.lastTime = time.Now()
	}
}

// abandon gives up on r's reply. If there is one after all, delivered just
// now or held as possibly someone else's, it is returned.
func (s *sender) abandon(r *request) (osc.Message, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.held != nil {
		s.answer(r, *r.held)
	}
	select {
	case m := <-r.reply:
		return m, true
	default:
		r.abandoned = true
		s.after(lateWindow, func() { s.remove(r) })
		return osc.Message{}, false
	}
}

// after runs f later, holding the lock.
func (s *sender) after(d time.Duration, f func()) {
	time.AfterFunc(d, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		f()
	})
}

// answer gives r its reply. If m had been held, the abandoned request it may
// belong to stays queued: one reply is still unaccounted for.
func (s *sender) answer(r *request, m osc.Message) {
	r.held = nil
	r.reply <- m
	s.remove(r)
}

func (s *sender) remove(r *request) {
	queue := slices.DeleteFunc(s.pending[r.address], func(q *request) bool { return q == r })
	s.pending[r.address] = queue
	if len(queue) == 0 {
		delete(s.pending, r.address)
	}
}

// offer matches m against the requests waiting on address. It reports
// whether one took it, and returns the reply that one had been holding, now
// known to be a late one.
func (s *sender) offer(address string, m osc.Message) (taken bool, late []osc.Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	queue := s.pending[address]
	if len(queue) == 0 {
		return false, nil
	}
	oldest := queue[0]
	i := slices.IndexFunc(queue, func(r *request) bool { return !r.abandoned })
	if i < 0 { // a late reply, and nobody is waiting for another
		s.remove(oldest)
		return false, nil
	}
	r := queue[i]
	if r.held != nil {
		late = append(late, *r.held)
		r.held = nil
		if oldest != r { // that was its reply
			s.remove(oldest)
			oldest = s.pending[address][0]
		}
	}
	if oldest == r {
		s.answer(r, m)
		return true, late
	}
	r.held = &m
	s.after(lateGrace, func() {
		if r.held == &m { // no other reply came, so assume that it's r's
			s.answer(r, m)
		}
	})
	return true, late
}

// deliver hands a reply to the oldest request waiting on its address at any
// of senders, and returns the messages that answer no pending request. The OSC
// address mirrors what was sent ("/reply" + address); the JSON "address"
// field is checked too in case the two ever differ.
func deliver(senders []*sender, m osc.Message) (unclaimed []osc.Message) {
	sent, ok := strings.CutPrefix(m.Address, "/reply/")
	if !ok {
		return []osc.Message{m}
	}
	addresses := []string{"/" + sent}
	if e, ok := parseEnvelope(m); ok && e.Address != addresses[0] {
		addresses = append(addresses, e.Address)
	}
	for _, address := range addresses {
		for _, s := range senders {
			if taken, late := s.offer(address, m); taken {
				return late
			}
		}
	}
	return []osc.Message{m}
}
