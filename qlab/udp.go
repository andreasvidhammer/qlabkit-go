package qlab

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"sync"
	"syscall"
)

// DefaultUDPReplyPort is where QLab sends UDP replies.
const DefaultUDPReplyPort = 53001

// udpMux is the one socket per process bound to a UDP reply port. QLab sends
// every UDP reply to that fixed port, from a random source port, so all UDP
// clients in the process share it and packets are routed by source IP.
//
// /udpReplyPort could move the replies elsewhere, but QLab answers it with
// "denied" until a workspace connect has succeeded, and both answers go to
// the fixed port. So when another process holds it, UDP can't work and Open
// fails with ErrReplyPortBusy rather than half-connecting.
type udpMux struct {
	port    int
	conn    *net.UDPConn
	clients map[*client]net.IP
	// Clients aimed at the same QLab share one sender: QLab sees one source
	// either way, so its duplicate window spans them all, and so does the
	// order of its replies.
	senders map[string]*sender
}

// udpMuxes are the open ones, by port. The lock covers their maps too.
var (
	udpMu    sync.Mutex
	udpMuxes = map[int]*udpMux{}
)

// dialUDP joins the reply socket, binding it if c is the first to use it.
func (c *client) dialUDP(ctx context.Context, addr string) error {
	dest, err := resolveUDP(ctx, addr)
	if err != nil {
		return err
	}
	udpMu.Lock()
	defer udpMu.Unlock()
	port := c.session.opts.UDPReplyPort
	m := udpMuxes[port]
	if m == nil {
		conn, err := net.ListenUDP("udp", &net.UDPAddr{Port: port})
		if errors.Is(err, syscall.EADDRINUSE) {
			return fmt.Errorf("%w: port %d", ErrReplyPortBusy, port)
		}
		if err != nil {
			return err
		}
		m = &udpMux{port: port, conn: conn, clients: map[*client]net.IP{}, senders: map[string]*sender{}}
		udpMuxes[port] = m
		go m.read()
	}
	c.remote = dest.String()
	if m.senders[c.remote] == nil {
		m.senders[c.remote] = newSender(func(pkt []byte) error {
			_, err := m.conn.WriteToUDP(pkt, dest)
			return err
		})
	}
	c.out = m.senders[c.remote]
	c.disconnect = func() { m.leave(c) }
	m.clients[c] = dest.IP
	return nil
}

// resolveUDP looks up addr, preferring IPv4. Dialling UDP sends nothing.
func resolveUDP(ctx context.Context, addr string) (*net.UDPAddr, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "udp4", addr)
	if err != nil {
		conn, err = d.DialContext(ctx, "udp", addr)
	}
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return conn.RemoteAddr().(*net.UDPAddr), nil
}

// leave unregisters c and closes the socket once nobody uses it.
func (m *udpMux) leave(c *client) {
	udpMu.Lock()
	defer udpMu.Unlock()
	delete(m.clients, c)
	if len(m.clients) == 0 {
		m.unlist()
		m.conn.Close()
	}
}

func (m *udpMux) unlist() {
	if udpMuxes[m.port] == m {
		delete(udpMuxes, m.port)
	}
}

func (m *udpMux) read() {
	buf := make([]byte, 65535)
	for {
		n, from, err := m.conn.ReadFromUDP(buf)
		if err != nil {
			udpMu.Lock()
			m.unlist() // the next client binds a fresh one
			udpMu.Unlock()
			for _, c := range m.clientsAt(nil) { // none, after the last leave
				c.fail(err)
			}
			return
		}
		if clients := m.clientsAt(from.IP); len(clients) > 0 {
			receive(clients, buf[:n])
		}
	}
}

// udpClientsSharing lists the clients that send through out.
func udpClientsSharing(out *sender) (sharing []*client) {
	udpMu.Lock()
	defer udpMu.Unlock()
	for _, m := range udpMuxes {
		for c := range m.clients {
			if c.out == out {
				sharing = append(sharing, c)
			}
		}
	}
	return sharing
}

// clientsAt lists the clients of the QLab at ip, or all of them if it is nil.
func (m *udpMux) clientsAt(ip net.IP) []*client {
	udpMu.Lock()
	defer udpMu.Unlock()
	clients := slices.Collect(maps.Keys(m.clients))
	return slices.DeleteFunc(clients, func(c *client) bool {
		return ip != nil && !m.clients[c].Equal(ip) // Equal, not ==: the socket is dual-stack
	})
}
