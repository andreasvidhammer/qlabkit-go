package qlab

import (
	"context"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/osc"
)

// watch runs watchWorkspaces and returns a channel of what onChange got.
func watch(t *testing.T, interval time.Duration) (chan<- []Server, <-chan []Listing) {
	t.Helper()
	c, cancel := context.WithCancel(context.Background())
	servers := make(chan []Server)
	changes := make(chan []Listing, 16)
	done := make(chan struct{})
	go func() {
		defer close(done)
		watchWorkspaces(c, servers, interval, func(ls []Listing) { changes <- ls })
	}()
	t.Cleanup(func() { cancel(); <-done })
	return servers, changes
}

func next(t *testing.T, changes <-chan []Listing) []Listing {
	t.Helper()
	select {
	case ls := <-changes:
		return ls
	case <-time.After(3 * time.Second):
		t.Fatal("no change reported")
		return nil
	}
}

func serverAt(addr string) Server {
	ap := netip.MustParseAddrPort(addr)
	return Server{Name: "Studio", UID: "U1", Addrs: []netip.Addr{ap.Addr()}, TCPPort: int(ap.Port())}
}

func TestBrowseWorkspacesListsOverTCP(t *testing.T) {
	servers, changes := watch(t, time.Hour)
	servers <- []Server{serverAt(newFake().serveTCP(t))}
	ls := next(t, changes)
	if len(ls) != 1 || ls[0].Err != nil || ls[0].Server.Name != "Studio" {
		t.Fatalf("got %+v", ls)
	}
	if ws := ls[0].Workspaces; len(ws) != 2 || ws[0].ID != "WS1" || ws[0].Version != "5.6.2" {
		t.Fatalf("workspaces = %+v", ws)
	}

	servers <- nil // gone from Bonjour
	if ls := next(t, changes); ls == nil || len(ls) != 0 {
		t.Fatalf("after removal got %#v, want an empty non-nil list", ls)
	}
}

// Workspaces open and close without any Bonjour change, so servers are
// re-polled, but onChange only fires when the result differs.
func TestBrowseWorkspacesPollsAndReportsOnlyChanges(t *testing.T) {
	t.Parallel()
	f := newFake()
	f.setWorkspaces("A")
	var polls atomic.Int32
	f.intercept = func(m osc.Message) bool {
		if m.Address == "/workspaces" {
			polls.Add(1)
		}
		return false
	}
	ln := f.listenOn(t, "127.0.0.1:0")
	servers, changes := watch(t, 20*time.Millisecond)
	servers <- []Server{serverAt(ln.Addr().String())}

	if ls := next(t, changes); len(ls[0].Workspaces) != 1 {
		t.Fatalf("first = %+v", ls)
	}
	eventually(t, "more polls", func() bool { return polls.Load() >= 3 })
	f.setWorkspaces("A", "B")
	if ls := next(t, changes); len(ls[0].Workspaces) != 2 {
		t.Fatalf("second = %+v (an unchanged poll must not be reported)", ls)
	}
	ln.Close()
	f.dropConns()
	if ls := next(t, changes); ls[0].Err == nil || len(ls[0].Workspaces) != 0 {
		t.Fatalf("third = %+v, want the query error", ls)
	}
}

// A poller keeps one connection, replaces it when it breaks without
// reporting an error, and closes it when the server is gone.
func TestPollingReusesItsConnection(t *testing.T) {
	t.Parallel()
	f := newFake()
	s := serverAt(f.serveTCP(t))
	p := &poller{}
	p.server.Store(&s)
	poll := func() {
		t.Helper()
		if ws, err := p.list(ctx(t)); err != nil || len(ws) != 2 {
			t.Fatalf("got %v, %v", ws, err)
		}
	}
	for range 3 {
		poll()
	}
	if n := f.accepts.Load(); n != 1 {
		t.Fatalf("3 polls made %d connections", n)
	}
	f.dropConns()
	poll()
	if n := f.accepts.Load(); n != 2 {
		t.Fatalf("%d connections after one was dropped, want 2", n)
	}
	p.disconnect()
	eventually(t, "connection closed", func() bool { return f.open.Load() == 0 })
}

// A server that disappears, between queries or during one, must not leave
// its connection behind.
func TestServerGoneIsDisconnected(t *testing.T) {
	t.Parallel()
	for _, during := range []bool{false, true} {
		f := newFake()
		asked := make(chan bool, 1)
		f.intercept = func(m osc.Message) bool {
			if m.Address == "/workspaces" {
				asked <- true
				return during // never answered
			}
			return false
		}
		servers, changes := watch(t, time.Hour)
		servers <- []Server{serverAt(f.serveTCP(t))}
		<-asked
		if !during {
			next(t, changes)
		}
		servers <- nil
		within(t, time.Second, "disconnecting", func() {
			eventually(t, "connection closed", func() bool { return f.open.Load() == 0 })
		})
	}
}

// UDP-only servers are asked too, without keeping the reply port.
func TestPollingOverUDPFreesTheReplyPort(t *testing.T) {
	f := newFake()
	s := serverAt(f.serveUDP(t, DefaultUDPReplyPort))
	s.TCPPort, s.UDPPort = 0, s.TCPPort
	p := &poller{}
	p.server.Store(&s)
	if ws, err := p.list(ctx(t)); err != nil || len(ws) != 2 {
		t.Skipf("reply port %d may be in use: %v, %v", DefaultUDPReplyPort, ws, err)
	}
	udpMu.Lock()
	defer udpMu.Unlock()
	if udpMuxes[DefaultUDPReplyPort] != nil {
		t.Fatal("still bound between polls")
	}
}

// A workspace with a port of its own makes one QLab app advertise two
// instances with the same uid. Each has its own workspaces.
func TestSameUIDOnTwoPortsAreTwoServers(t *testing.T) {
	main, own := newFake(), newFake()
	main.setWorkspaces()
	own.setWorkspaces("A")
	servers, changes := watch(t, time.Hour)
	servers <- []Server{serverAt(main.serveTCP(t)), serverAt(own.serveTCP(t))}
	ls := next(t, changes)
	if len(ls) < 2 {
		ls = next(t, changes)
	}
	if len(ls) != 2 || len(ls[0].Workspaces) != 0 || len(ls[1].Workspaces) != 1 {
		t.Fatalf("got %+v", ls)
	}
}
