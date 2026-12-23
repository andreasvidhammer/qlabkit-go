package qlab

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// watch runs watchWorkspaces and returns a channel of what onChange got.
func watch(t *testing.T, poll time.Duration, list func(context.Context, Server) ([]Workspace, error)) (chan<- []Server, <-chan []Listing) {
	t.Helper()
	c, cancel := context.WithCancel(context.Background())
	servers := make(chan []Server)
	changes := make(chan []Listing, 16)
	done := make(chan struct{})
	go func() {
		defer close(done)
		watchWorkspaces(c, servers, poll, list, func(ls []Listing) { changes <- ls })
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
	host, port, _ := net.SplitHostPort(addr)
	p, _ := strconv.Atoi(port)
	s := Server{Name: "Studio", UID: "U1", Addrs: []netip.Addr{netip.MustParseAddr(host)}, TCPPort: p}

	servers, changes := watch(t, time.Hour, listWorkspaces)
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
	servers, changes := watch(t, 20*time.Millisecond, list)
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
