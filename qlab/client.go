package qlab

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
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

// client is one transport connection of a Session, live until fail is called.
type client struct {
	session    *Session
	remote     string
	out        *sender
	disconnect func()
	grants     []Grant // what the handshake was granted

	ctx  context.Context // ends when the client does; its Cause says why
	stop context.CancelCauseFunc
}

// dial opens a client to addr over the session's network.
func (s *Session) dial(ctx context.Context, addr string) (*client, error) {
	c := &client{session: s}
	c.ctx, c.stop = context.WithCancelCause(context.Background())
	if s.udp() {
		return c, c.dialUDP(ctx, addr)
	}
	return c, c.dialTCP(ctx, addr)
}

func (c *client) dialTCP(ctx context.Context, addr string) error {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	c.remote = conn.RemoteAddr().String()
	c.disconnect = func() { conn.Close() }
	c.out = newSender(func(pkt []byte) error {
		conn.SetWriteDeadline(time.Now().Add(c.session.opts.Timeout))
		if _, err := conn.Write(osc.SlipEncode(pkt)); err != nil {
			// It may have left half a frame behind, so the connection is done for.
			c.fail(fmt.Errorf("write: %w", err))
			return context.Cause(c.ctx)
		}
		return nil
	})
	go c.readTCP(conn)
	return nil
}

func (c *client) readTCP(conn net.Conn) {
	buf := make([]byte, 65535)
	var slip osc.SlipDecoder
	for {
		n, err := conn.Read(buf)
		if err != nil {
			c.fail(err)
			return
		}
		for _, pkt := range slip.Feed(buf[:n]) {
			receive([]*client{c}, pkt)
		}
	}
}

// fail ends the client. Only the first reason counts.
func (c *client) fail(err error) {
	if errors.Is(err, net.ErrClosed) {
		err = ErrClosed
	}
	c.stop(err)
	c.disconnect()
}

// failShared ends c and, over UDP, every client that QLab can't tell from it.
// If only c reconnected, QLab would look fine to the others, and they would
// never redo their own setup.
func (c *client) failShared(err error) {
	if c.ctx.Err() != nil {
		return // another one did this already, and may have reconnected by now
	}
	for _, o := range udpClientsSharing(c.out) {
		o.fail(err)
	}
	c.fail(err)
}

func (c *client) close() { c.fail(ErrClosed) }

// receive handles one incoming packet for all the clients it may be meant for.
func receive(clients []*client, pkt []byte) {
	msgs, err := osc.Decode(pkt)
	var senders []*sender
	for _, c := range clients {
		if err != nil {
			c.session.log.Warn("ignoring undecodable OSC", "from", c.remote, "error", err)
		}
		c.trace(pkt, false)
		if !slices.Contains(senders, c.out) {
			senders = append(senders, c.out)
		}
	}
	for _, msg := range msgs {
		for _, m := range deliver(senders, msg) {
			for _, c := range clients {
				c.session.onMessage(m)
				c.checkClosed(m)
			}
		}
	}
}

// checkClosed ends c if m says that a workspace it is connected to is closing.
// QLab tells subscribers of /updates, and may keep the connection open. If the
// workspace were opened again before the next heartbeat, nothing else would
// tell that it no longer knows us.
func (c *client) checkClosed(m osc.Message) {
	id, ok := strings.CutPrefix(m.Address, "/update/workspace/")
	if !ok || c.session.client.Load() != c {
		return
	}
	if id, ok = strings.CutSuffix(id, "/disconnect"); !ok {
		return
	}
	for _, g := range c.grants {
		if g.WorkspaceID == id {
			c.fail(fmt.Errorf("workspace %s was closed: %w", id, ErrNoWorkspace))
		}
	}
}

func (c *client) trace(pkt []byte, out bool) {
	if c.session.opts.Trace != nil {
		msgs, err := osc.Decode(pkt)
		c.session.onPacket(Packet{Out: out, Remote: c.remote, Data: bytes.Clone(pkt), Messages: msgs, Err: err})
	}
}

// sendRaw writes one already-encoded OSC packet.
func (c *client) sendRaw(ctx context.Context, pkt []byte) error {
	err := c.out.send(ctx, pkt, nil)
	if err == nil {
		c.trace(pkt, true)
	}
	return err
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
	r := &request{address: address, reply: make(chan osc.Message, 1)}
	if err = c.out.send(ctx, pkt, r); err == nil {
		c.trace(pkt, true)
		select {
		case m := <-r.reply:
			c.out.answered(pkt)
			return m, nil
		case <-ctx.Done():
			err = ctx.Err()
		case <-c.ctx.Done():
			err = context.Cause(c.ctx)
		}
	}
	if m, ok := c.out.abandon(r); ok {
		return m, nil
	}
	return osc.Message{}, err
}
