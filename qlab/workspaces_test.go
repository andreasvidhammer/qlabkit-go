package qlab

import (
	"context"
	"errors"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"
)

// watch runs watchWorkspaces and returns a channel of what onChange got.
func watch(t *testing.T, poll time.Duration, list func(context.Context, Server) ([]Workspace, error), drop func(string)) (chan<- []Server, <-chan []Listing) {
	t.Helper()
	c, cancel := context.WithCancel(context.Background())
	servers := make(chan []Server)
	changes := make(chan []Listing, 16)
	done := make(chan struct{})
	go func() {
		defer close(done)
		watchWorkspaces(c, servers, poll, list, drop, func(ls []Listing) { changes <- ls })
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

func TestBrowseWorkspacesListsOverTCP(t *testing.T) {
	addr := newFake().serveTCP(t)
	s := serverAt(addr)

	l := newTestLister(t)
	servers, changes := watch(t, time.Hour, l.list, l.drop)
	servers <- []Server{s}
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
	var calls atomic.Int32
	list := func(context.Context, Server) ([]Workspace, error) {
		switch calls.Add(1) {
		case 1, 2:
			return []Workspace{{ID: "A"}}, nil
		case 3:
			return []Workspace{{ID: "A"}, {ID: "B"}}, nil
		default:
			return nil, errors.New("unreachable")
		}
	}
	servers, changes := watch(t, 20*time.Millisecond, list, func(string) {})
	servers <- []Server{{Name: "Studio", UID: "U1"}}

	if ls := next(t, changes); len(ls[0].Workspaces) != 1 {
		t.Fatalf("first = %+v", ls)
	}
	if ls := next(t, changes); len(ls[0].Workspaces) != 2 {
		t.Fatalf("second = %+v (an unchanged poll must not be reported)", ls)
	}
	if ls := next(t, changes); ls[0].Err == nil || len(ls[0].Workspaces) != 0 {
		t.Fatalf("third = %+v, want the query error", ls)
	}
}

func newTestLister(t *testing.T) *lister {
	l := &lister{sessions: map[string]*Session{}}
	t.Cleanup(l.close)
	return l
}

func serverAt(addr string) Server {
	ap := netip.MustParseAddrPort(addr)
	return Server{Name: "Studio", UID: "U1", Addrs: []netip.Addr{ap.Addr()}, TCPPort: int(ap.Port())}
}

// Polling keeps one connection per server, replaces it when it breaks
// without reporting an error, and closes it when the server is gone.
func TestPollingReusesItsConnection(t *testing.T) {
	t.Parallel()
	f := newFake()
	s := serverAt(f.serveTCP(t))
	l := newTestLister(t)
	poll := func() {
		t.Helper()
		if ws, err := l.list(ctx(t), s); err != nil || len(ws) != 2 {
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
	l.drop(s.Key())
	eventually(t, "connection closed", func() bool { return f.open.Load() == 0 })
}

// A server that disappears while being queried must not leave its
// connection behind.
func TestServerGoneDuringQueryIsDropped(t *testing.T) {
	started, release := make(chan bool), make(chan bool)
	dropped := make(chan string, 4)
	servers, _ := watch(t, time.Hour, func(context.Context, Server) ([]Workspace, error) {
		started <- true
		<-release
		return nil, nil
	}, func(k string) { dropped <- k })
	servers <- []Server{{Name: "Studio", UID: "U1"}}
	<-started
	servers <- nil
	close(release)
	select {
	case k := <-dropped:
		if k != "U1:0" {
			t.Fatalf("dropped %q", k)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("never dropped")
	}
}

// A workspace with a port of its own makes one QLab app advertise two
// instances with the same uid. Each has its own workspaces.
func TestSameUIDOnTwoPortsAreTwoServers(t *testing.T) {
	servers, changes := watch(t, time.Hour, func(_ context.Context, s Server) ([]Workspace, error) {
		if s.TCPPort == 53000 {
			return nil, nil
		}
		return []Workspace{{ID: "A"}}, nil
	}, func(string) {})
	servers <- []Server{{Name: "Studio", UID: "U1", TCPPort: 53000}, {Name: "Studio (2)", UID: "U1", TCPPort: 53069}}
	ls := next(t, changes)
	if len(ls) < 2 {
		ls = next(t, changes)
	}
	if len(ls) != 2 || len(ls[0].Workspaces) != 0 || len(ls[1].Workspaces) != 1 {
		t.Fatalf("got %+v", ls)
	}
}
