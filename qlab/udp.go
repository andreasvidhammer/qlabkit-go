package qlab

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"syscall"

	"github.com/andreasvidhammer/qlabkit-go/osc"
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
	port int
	conn *net.UDPConn

	mu      sync.Mutex
	clients map[*client]bool
	senders map[string]*sender // dest -> shared duplicate-window state
}

var muxes = struct {
	sync.Mutex
	byPort map[int]*udpMux
}{byPort: map[int]*udpMux{}}

// joinUDP registers c on the reply socket for port, binding it on first use.
func joinUDP(port int, c *client) (*udpMux, error) {
	muxes.Lock()
	defer muxes.Unlock()
	m := muxes.byPort[port]
	if m == nil {
		conn, err := net.ListenUDP("udp", &net.UDPAddr{Port: port})
		if errors.Is(err, syscall.EADDRINUSE) {
			return nil, fmt.Errorf("%w: port %d", ErrReplyPortBusy, port)
		}
		if err != nil {
			return nil, err
		}
		m = &udpMux{port: port, conn: conn, clients: map[*client]bool{}, senders: map[string]*sender{}}
		muxes.byPort[port] = m
		go m.read()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.clients[c] = true
	// Clients aimed at the same QLab share one sender: QLab sees one source
	// either way, so its duplicate window spans them all.
	dest := c.dest.String()
	if m.senders[dest] == nil {
		m.senders[dest] = newSender(func(pkt []byte) error {
			_, err := m.conn.WriteToUDP(pkt, c.dest)
			return err
		})
	}
	c.out = m.senders[dest]
	return m, nil
}

// leave unregisters c and closes the socket once nobody uses it.
func (m *udpMux) leave(c *client) {
	muxes.Lock()
	defer muxes.Unlock()
	m.mu.Lock()
	delete(m.clients, c)
	empty := len(m.clients) == 0
	m.mu.Unlock()
	if empty && muxes.byPort[m.port] == m {
		delete(muxes.byPort, m.port)
		m.conn.Close()
	}
}

func (m *udpMux) read() {
	buf := make([]byte, 65535)
	for {
		n, from, err := m.conn.ReadFromUDP(buf)
		if err != nil {
			m.failAll(err)
			return
		}
		targets := m.clientsFrom(from.IP)
		if len(targets) == 0 {
			continue
		}
		msgs, err := osc.Decode(buf[:n])
		for _, c := range targets {
			c.traceIn(buf[:n], msgs, err)
		}
		for _, msg := range msgs {
			if !claimed(targets, msg) {
				for _, c := range targets {
					c.dispatch(msg)
				}
			}
		}
	}
}

// claimed offers a reply to each client's pending requests in turn.
func claimed(cs []*client, m osc.Message) bool {
	for _, c := range cs {
		if c.deliverReply(m) {
			return true
		}
	}
	return false
}

func (m *udpMux) clientsFrom(ip net.IP) []*client {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*client
	for c := range m.clients {
		if c.dest.IP.Equal(ip) { // Equal, not ==: the socket is dual-stack
			out = append(out, c)
		}
	}
	return out
}

// failAll ends every client still registered when the socket dies, and
// unlists the socket so the next client binds a fresh one. After a normal
// leave both are already done.
func (m *udpMux) failAll(err error) {
	if errors.Is(err, net.ErrClosed) {
		err = ErrClosed
	}
	muxes.Lock()
	if muxes.byPort[m.port] == m {
		delete(muxes.byPort, m.port)
	}
	muxes.Unlock()
	m.mu.Lock()
	cs := make([]*client, 0, len(m.clients))
	for c := range m.clients {
		cs = append(cs, c)
	}
	m.mu.Unlock()
	for _, c := range cs {
		c.fail(err)
	}
}
