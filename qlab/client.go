package qlab

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/osc"
)

// Packet is one OSC packet crossing the wire, as seen by Options.Trace.
type Packet struct {
	Out      bool          // sent by us
	Remote   string        // the QLab end, "ip:port"
	Data     []byte        // the OSC packet, without SLIP framing; a copy
	Messages []osc.Message // Data decoded, bundles flattened
	Err      error         // decode error, if Data is not valid OSC
}

// hooks are the caller's taps on one client.
type hooks struct {
	onMessage func(osc.Message)
	trace     func(Packet)
}

// client is one transport connection to a QLab application: framing,
// request/reply correlation and QLab's duplicate-message window. It knows
// nothing about workspaces or passcodes; Session drives the handshake.
type client struct {
	tcp    bool
	conn   net.Conn     // TCP only
	mux    *udpMux      // UDP only
	dest   *net.UDPAddr // UDP only
	remote string
	out    *sender
	hooks  hooks

	mu      sync.Mutex
	waiters map[string][]chan osc.Message // sent address -> FIFO of pending requests

	done     chan struct{}
	err      error // set before done closes
	failOnce sync.Once
}

func newClient(remote string, h hooks) *client {
	return &client{
		remote:  remote,
		hooks:   h,
		waiters: map[string][]chan osc.Message{},
		done:    make(chan struct{}),
	}
}

// dial opens network ("tcp" or "udp") to address. Over UDP it joins the
// process-wide reply socket on replyPort; see udpMux.
func dial(ctx context.Context, network, address string, replyPort int, h hooks) (*client, error) {
	switch network {
	case "tcp":
		var d net.Dialer
		conn, err := d.DialContext(ctx, "tcp", address)
		if err != nil {
			return nil, err
		}
		c := newClient(conn.RemoteAddr().String(), h)
		c.tcp, c.conn = true, conn
		c.out = newSender(func(pkt []byte) error {
			_, err := conn.Write(osc.SlipEncode(pkt))
			return err
		})
		go c.readTCP()
		return c, nil
	case "udp":
		dest, err := net.ResolveUDPAddr("udp", address)
		if err != nil {
			return nil, err
		}
		c := newClient(dest.String(), h)
		c.dest = dest
		if c.mux, err = joinUDP(replyPort, c); err != nil {
			return nil, err
		}
		return c, nil
	default:
		return nil, errors.New("qlab: unsupported network " + network)
	}
}

// fail ends the client once, recording why.
func (c *client) fail(err error) {
	c.failOnce.Do(func() {
		c.err = err
		close(c.done)
	})
}

func (c *client) close() {
	if c.tcp {
		c.conn.Close() // readTCP sees it and fails with ErrClosed
		<-c.done
		return
	}
	c.mux.leave(c)
	c.fail(ErrClosed)
}

func (c *client) readTCP() {
	buf := make([]byte, 65535)
	var slip osc.SlipDecoder
	for {
		n, err := c.conn.Read(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				err = ErrClosed
			}
			c.conn.Close()
			c.fail(err)
			return
		}
		for _, p := range slip.Feed(buf[:n]) {
			msgs, err := osc.Decode(p)
			c.traceIn(p, msgs, err)
			for _, m := range msgs {
				if !c.deliverReply(m) {
					c.dispatch(m)
				}
			}
		}
	}
}

func (c *client) dispatch(m osc.Message) {
	if c.hooks.onMessage != nil {
		c.hooks.onMessage(m)
	}
}

func (c *client) traceIn(pkt []byte, msgs []osc.Message, err error) {
	if c.hooks.trace != nil {
		c.hooks.trace(Packet{Remote: c.remote, Data: append([]byte(nil), pkt...), Messages: msgs, Err: err})
	}
}

func (c *client) traceOut(pkt []byte) {
	if c.hooks.trace != nil {
		msgs, err := osc.Decode(pkt)
		c.hooks.trace(Packet{Out: true, Remote: c.remote, Data: append([]byte(nil), pkt...), Messages: msgs, Err: err})
	}
}

// sendRaw writes one already-encoded OSC packet.
func (c *client) sendRaw(pkt []byte) error {
	if err := c.out.send(pkt); err != nil {
		return err
	}
	c.traceOut(pkt)
	return nil
}

func (c *client) send(address string, args ...any) error {
	pkt, err := osc.Encode(address, args...)
	if err != nil {
		return err
	}
	return c.sendRaw(pkt)
}

// request sends a message and waits for QLab's /reply to it, returned as is.
// QLab replies only to messages that return something, so a request for an
// action like /go waits until ctx ends.
func (c *client) request(ctx context.Context, address string, args ...any) (osc.Message, error) {
	pkt, err := osc.Encode(address, args...)
	if err != nil {
		return osc.Message{}, err
	}
	ch := make(chan osc.Message, 1)
	c.mu.Lock()
	c.waiters[address] = append(c.waiters[address], ch)
	c.mu.Unlock()

	if err := c.out.sendFresh(ctx, pkt); err != nil {
		c.dropWaiter(address, ch)
		return osc.Message{}, err
	}
	c.traceOut(pkt)
	select {
	case m := <-ch:
		c.out.touch(pkt)
		return m, nil
	case <-ctx.Done():
		c.dropWaiter(address, ch)
		return osc.Message{}, ctx.Err()
	case <-c.done:
		return osc.Message{}, c.err
	}
}

func (c *client) dropWaiter(address string, ch chan osc.Message) {
	c.mu.Lock()
	defer c.mu.Unlock()
	q := c.waiters[address]
	for i, w := range q {
		if w == ch {
			c.waiters[address] = append(q[:i], q[i+1:]...)
			break
		}
	}
	if len(c.waiters[address]) == 0 {
		delete(c.waiters, address)
	}
}

// deliverReply hands a /reply message to the oldest request waiting on its
// address. The OSC address mirrors what was sent ("/reply" + address); the
// JSON "address" field is checked too in case the two ever differ.
func (c *client) deliverReply(m osc.Message) bool {
	if !strings.HasPrefix(m.Address, "/reply/") {
		return false
	}
	keys := []string{strings.TrimPrefix(m.Address, "/reply")}
	if e, ok := parseEnvelope(m); ok && e.Address != keys[0] {
		keys = append(keys, e.Address)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, key := range keys {
		if q := c.waiters[key]; len(q) > 0 {
			q[0] <- m
			if len(q) == 1 {
				delete(c.waiters, key)
			} else {
				c.waiters[key] = q[1:]
			}
			return true
		}
	}
	return false
}

// duplicateWindow covers QLab silently ignoring a message byte-identical to
// the one it received just before (measured at 80–100ms from QLab's receipt,
// over both UDP and TCP; a different message in between resets it).
const duplicateWindow = 150 * time.Millisecond

// sender serialises writes to one QLab endpoint and remembers when each
// packet last went out, so requests can avoid QLab's duplicate window.
type sender struct {
	mu    sync.Mutex
	last  map[string]time.Time // packet bytes -> last sent (or answered)
	write func([]byte) error
}

func newSender(write func([]byte) error) *sender {
	return &sender{last: map[string]time.Time{}, write: write}
}

// send writes pkt immediately. A duplicate inside QLab's window is dropped by
// QLab, which is what a double-fired action wants.
func (s *sender) send(pkt []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writeLocked(pkt)
}

// sendFresh first waits out QLab's duplicate window for pkt, since a
// swallowed request would otherwise hang until its deadline.
func (s *sender) sendFresh(ctx context.Context, pkt []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if wait := duplicateWindow - time.Since(s.last[string(pkt)]); wait > 0 {
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.writeLocked(pkt)
}

// touch restarts pkt's window when its reply arrives: QLab's window runs from
// when *it* received the message, which on a slow link is well after we sent it.
func (s *sender) touch(pkt []byte) {
	s.mu.Lock()
	s.last[string(pkt)] = time.Now()
	s.mu.Unlock()
}

func (s *sender) writeLocked(pkt []byte) error {
	now := time.Now()
	s.last[string(pkt)] = now
	if len(s.last) > 64 {
		for k, t := range s.last {
			if now.Sub(t) > duplicateWindow {
				delete(s.last, k)
			}
		}
	}
	return s.write(pkt)
}
