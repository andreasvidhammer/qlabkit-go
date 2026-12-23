package qlab

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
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

// hooks are the caller's taps on one client. They run on the goroutine that
// reads the socket or sends, so they must only hand off (see dispatcher).
type hooks struct {
	onMessage func(osc.Message)
	trace     func(Packet)
	log       *slog.Logger
}

// client is one transport connection to a QLab application: framing,
// request/reply correlation and QLab's duplicate-message window. It knows
// nothing about workspaces or passcodes; Session drives the handshake.
type client struct {
	tcp    bool
	conn   net.Conn     // TCP only
	writes chan *write  // TCP only
	mux    *udpMux      // UDP only
	dest   *net.UDPAddr // UDP only
	remote string
	out    *sender
	hooks  hooks

	done     chan struct{}
	err      error // set before done closes
	failOnce sync.Once
}

func newClient(remote string, h hooks) *client {
	return &client{
		remote: remote,
		hooks:  h,
		done:   make(chan struct{}),
	}
}

// dial opens network ("tcp" or "udp") to address. Over UDP it joins the
// process-wide reply socket on replyPort; see udpMux. Over TCP, a single write
// that takes longer than writeTimeout ends the client.
func dial(ctx context.Context, network, address string, replyPort int, writeTimeout time.Duration, h hooks) (*client, error) {
	switch network {
	case "tcp":
		var d net.Dialer
		conn, err := d.DialContext(ctx, "tcp", address)
		if err != nil {
			return nil, err
		}
		c := newClient(conn.RemoteAddr().String(), h)
		c.tcp, c.conn, c.writes = true, conn, make(chan *write)
		c.out = newSender(c.writeTCP)
		go c.runTCPWrites(writeTimeout)
		go c.readTCP()
		return c, nil
	case "udp":
		dest, err := resolveUDP(ctx, address)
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

// resolveUDP is net.ResolveUDPAddr, which prefers IPv4 too, but gives up with ctx.
func resolveUDP(ctx context.Context, address string) (*net.UDPAddr, error) {
	host, service, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	port, err := net.DefaultResolver.LookupPort(ctx, "udp", service)
	if err != nil {
		return nil, err
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, err
	}
	best := ips[0]
	for _, ip := range ips {
		if ip.Unmap().Is4() {
			best = ip
			break
		}
	}
	return net.UDPAddrFromAddrPort(netip.AddrPortFrom(best.Unmap(), uint16(port))), nil
}

// write is one framed packet for the writer goroutine.
type write struct {
	data     []byte
	starting func()     // called just before the write, if set
	result   chan error // buffered
}

// runTCPWrites is the only goroutine that writes to the connection, so a peer
// that stops reading blocks nobody else: whoever is waiting in writeTCP can
// give up. A write that fails or times out may have left half a frame behind,
// so it ends the client.
func (c *client) runTCPWrites(timeout time.Duration) {
	for {
		select {
		case <-c.done:
			return
		case w := <-c.writes:
			if w.starting != nil {
				w.starting()
			}
			c.conn.SetWriteDeadline(time.Now().Add(timeout))
			_, err := c.conn.Write(w.data)
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					err = ErrClosed
				}
				c.fail(fmt.Errorf("write: %w", err))
				c.conn.Close()
			}
			w.result <- err
		}
	}
}

// writeTCP queues pkt and waits until it is written. If ctx ends first, pkt
// is not sent, unless its write had already started.
func (c *client) writeTCP(ctx context.Context, pkt []byte, starting func()) error {
	w := &write{data: osc.SlipEncode(pkt), starting: starting, result: make(chan error, 1)}
	select {
	case c.writes <- w:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return c.err
	}
	select {
	case err := <-w.result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return c.err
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
			c.fail(err)
			c.conn.Close()
			return
		}
		for _, p := range slip.Feed(buf[:n]) {
			msgs, err := osc.Decode(p)
			c.traceIn(p, msgs, err)
			for _, m := range msgs {
				for _, u := range deliver([]*sender{c.out}, m) {
					c.dispatch(u)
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
	if err != nil {
		c.hooks.log.Warn("ignoring undecodable OSC", "from", c.remote, "error", err)
	}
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
func (c *client) sendRaw(ctx context.Context, pkt []byte) error {
	if err := c.out.send(ctx, pkt); err != nil {
		return err
	}
	c.traceOut(pkt)
	return nil
}

func (c *client) send(ctx context.Context, address string, args ...any) error {
	pkt, err := osc.Encode(address, args...)
	if err != nil {
		return err
	}
	return c.sendRaw(ctx, pkt)
}

// request sends a message and waits for QLab's /reply to it, returned as is.
// QLab replies only to messages that return something, so a request for an
// action like /go waits until ctx ends.
func (c *client) request(ctx context.Context, address string, args ...any) (osc.Message, error) {
	pkt, err := osc.Encode(address, args...)
	if err != nil {
		return osc.Message{}, err
	}
	w := &waiter{ch: make(chan osc.Message, 1)}
	err = c.out.sendFresh(ctx, pkt, func() { c.out.expect(address, w) })
	if err == nil {
		c.traceOut(pkt)
		select {
		case m := <-w.ch:
			c.out.touch(pkt)
			return m, nil
		case <-ctx.Done():
			err = ctx.Err()
		case <-c.done:
			err = c.err
		}
	}
	if m, ok := c.out.abandon(address, w); ok {
		return m, nil
	}
	return osc.Message{}, err
}
