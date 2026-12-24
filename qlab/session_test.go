package qlab

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/osc"
)

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	t.Cleanup(cancel)
	return c
}

// quick fails fast and leaves the heartbeat off unless a test wants it.
func quick(o Options) Options {
	if o.Timeout == 0 {
		o.Timeout = time.Second
	}
	if o.Attempts == 0 {
		o.Attempts = 1
	}
	if o.Heartbeat == 0 {
		o.Heartbeat = -1
	}
	return o
}

func open(t *testing.T, network, addr string, o Options) *Session {
	t.Helper()
	s, err := Open(ctx(t), Target{Network: network, Addrs: []string{addr}}, quick(o))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func freeUDPPort(t *testing.T) int {
	t.Helper()
	c, err := net.ListenUDP("udp", &net.UDPAddr{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).Port
}

// stateLog records OnState calls for tests to wait on.
type stateLog struct {
	ch chan State
	mu sync.Mutex
	// last cause seen with each state
	causes map[State]error
}

func newStateLog() *stateLog { return &stateLog{ch: make(chan State, 32), causes: map[State]error{}} }

func (l *stateLog) record(_ *Session, st State, cause error) {
	l.mu.Lock()
	l.causes[st] = cause
	l.mu.Unlock()
	l.ch <- st
}

func (l *stateLog) cause(st State) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.causes[st]
}

func (l *stateLog) await(t *testing.T, want State) {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case st := <-l.ch:
			if st == want {
				return
			}
		case <-timeout:
			t.Fatalf("never reached %s", want)
		}
	}
}

func TestNoWorkspaceSession(t *testing.T) {
	s := open(t, "tcp", newFake().serveTCP(t), Options{Scope: NoWorkspace})
	if v, err := s.Version(ctx(t)); err != nil || v != "5.6.2" {
		t.Fatalf("version %q %v", v, err)
	}
	ws, err := s.Workspaces(ctx(t))
	if err != nil || len(ws) != 2 || ws[0].ID != "WS1" || ws[0].Name != "Show WS1" {
		t.Fatalf("workspaces %+v %v", ws, err)
	}
	if g := s.Grants(); len(g) != 0 {
		t.Fatalf("grants %+v", g)
	}
	if _, err := s.Ping(ctx(t)); err != nil {
		t.Fatal(err)
	}
}

// Identical back-to-back requests must not be swallowed by QLab's de-dupe.
func TestRepeatedRequestsAllAnswered(t *testing.T) {
	s := open(t, "tcp", newFake().serveTCP(t), Options{Scope: NoWorkspace})
	for i := 0; i < 4; i++ {
		if _, err := s.Request(ctx(t), "/version"); err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
}

func TestScopes(t *testing.T) {
	addr := newFake().serveTCP(t)
	for _, tc := range []struct {
		scope Scope
		want  []string
	}{
		{FrontWorkspace, []string{"WS1"}},
		{WorkspaceID("WS2"), []string{"WS2"}},
		{AllWorkspaces, []string{"WS1", "WS2"}},
	} {
		s := open(t, "tcp", addr, Options{Scope: tc.scope, Passcode: "1234", Require: Access{Control: true}})
		g := s.Grants()
		if len(g) != len(tc.want) {
			t.Fatalf("%s: grants %+v", tc.scope, g)
		}
		for i, id := range tc.want {
			if g[i].WorkspaceID != id || !g[i].Access.Control {
				t.Fatalf("%s: grant %d = %+v", tc.scope, i, g[i])
			}
		}
		if _, err := s.Ping(ctx(t)); err != nil {
			t.Fatalf("%s: ping: %v", tc.scope, err)
		}
		s.Close()
	}
}

func TestHandshakeRejections(t *testing.T) {
	f := newFake()
	addr := f.serveTCP(t)
	for _, tc := range []struct {
		name string
		o    Options
		want error
	}{
		{"bad passcode", Options{Passcode: "0000"}, ErrBadPasscode},
		{"protected, no passcode", Options{}, ErrNoAccess},
		{"missing workspace", Options{Scope: WorkspaceID("NOPE")}, ErrNoWorkspace},
		{"view only, control required", Options{Passcode: "view", Require: Access{Control: true}}, ErrInsufficientAccess},
	} {
		f.connects.Store(0)
		tc.o.Attempts = 3
		_, err := Open(ctx(t), Target{Network: "tcp", Addrs: []string{addr}}, quick(tc.o))
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
		// QLab's answer won't change on retry, so it must not be retried.
		if n := f.connects.Load(); n > 1 {
			t.Errorf("%s: %d connect attempts", tc.name, n)
		}
	}
}

func TestUDPSharedReplyPort(t *testing.T) {
	port := freeUDPPort(t)
	addr := newFake().serveUDP(t, port)
	o := Options{Passcode: "1234", UDPReplyPort: port}
	a, b := open(t, "udp", addr, o), open(t, "udp", addr, o)

	var wg sync.WaitGroup
	for _, s := range []*Session{a, b, a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.Ping(ctx(t)); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
}

func TestUDPReplyPortBusy(t *testing.T) {
	held, err := net.ListenUDP("udp", &net.UDPAddr{})
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	port := held.LocalAddr().(*net.UDPAddr).Port
	addr := newFake().serveUDP(t, port)

	_, err = Open(ctx(t), Target{Network: "udp", Addrs: []string{addr}}, quick(Options{UDPReplyPort: port, Attempts: 3}))
	if !errors.Is(err, ErrReplyPortBusy) {
		t.Fatalf("got %v", err)
	}
}

func TestOnMessageAndTrace(t *testing.T) {
	msgs := make(chan osc.Message, 8)
	var mu sync.Mutex
	var traced []Packet
	s := open(t, "tcp", newFake().serveTCP(t), Options{
		Scope:     NoWorkspace,
		OnMessage: func(_ *Session, m osc.Message) { msgs <- m },
		Trace:     func(p Packet) { mu.Lock(); traced = append(traced, p); mu.Unlock() },
	})
	// A Request's reply is claimed; the same reply to a Send is not.
	if _, err := s.Request(ctx(t), "/version"); err != nil {
		t.Fatal(err)
	}
	if err := s.Send("/workspaces"); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-msgs:
		if m.Address != "/reply/workspaces" {
			t.Fatalf("OnMessage got %s", m.Address)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("reply to Send never reached OnMessage")
	}

	mu.Lock()
	defer mu.Unlock()
	var seen []string
	for _, p := range traced {
		dir := "in "
		if p.Out {
			dir = "out "
		}
		seen = append(seen, dir+p.Messages[0].Address)
	}
	for _, want := range []string{"out /version", "in /reply/version", "out /workspaces", "in /reply/workspaces"} {
		if !contains(seen, want) {
			t.Errorf("trace %v lacks %q", seen, want)
		}
	}
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

func TestReconnectAfterDrop(t *testing.T) {
	t.Parallel()
	f := newFake()
	states := newStateLog()
	s := open(t, "tcp", f.serveTCP(t), Options{Passcode: "1234", OnState: states.record})
	states.await(t, Connected)

	f.dropConns()
	states.await(t, Connecting)
	states.await(t, Connected)
	if states.cause(Connecting) == nil {
		t.Error("reconnect reported no cause")
	}
	if _, err := s.Ping(ctx(t)); err != nil {
		t.Fatal(err)
	}
}

// The front workspace is chosen once: after a reconnect the app must not find
// itself in another show.
func TestReconnectKeepsFrontWorkspace(t *testing.T) {
	t.Parallel()
	f := newFake()
	states := newStateLog()
	s := open(t, "tcp", f.serveTCP(t), Options{Passcode: "1234", OnState: states.record})
	states.await(t, Connected)
	f.other.Store(true)
	f.dropConns()
	states.await(t, Connecting)
	states.await(t, Connected)
	if g := s.Grants(); len(g) != 1 || g[0].WorkspaceID != "WS1" {
		t.Fatalf("reconnected to %v", g)
	}
	if g := open(t, "tcp", s.target.Addrs[0], Options{Passcode: "1234"}).Grants(); g[0].WorkspaceID != "WS2" {
		t.Fatalf("a new session got %v, not the front workspace", g)
	}
}

// QLab says that a workspace is closing, but keeps the connection.
func TestWorkspaceClosing(t *testing.T) {
	t.Parallel()
	for _, network := range []string{"tcp", "udp"} {
		t.Run(network, func(t *testing.T) {
			f := newFake()
			states := newStateLog()
			o := Options{Passcode: "1234", OnState: states.record, ReconnectFor: 10 * time.Second}
			addr := ""
			if network == "tcp" {
				addr = f.serveTCP(t)
			} else {
				o.UDPReplyPort = freeUDPPort(t)
				addr = f.serveUDP(t, o.UDPReplyPort)
			}
			s := open(t, network, addr, o)
			states.await(t, Connected)
			c := s.client.Load()
			say := func(id string) {
				pkt, _ := osc.Encode("/update/workspace/" + id + "/disconnect")
				receive([]*client{c}, pkt)
			}
			say("WS2") // not ours
			if s.State() != Connected || s.client.Load() != c {
				t.Fatal("reconnected for another workspace")
			}
			say("WS1")
			states.await(t, Connecting)
			if !errors.Is(states.cause(Connecting), ErrNoWorkspace) {
				t.Error("cause", states.cause(Connecting))
			}
			states.await(t, Connected)
		})
	}
}

func TestHeartbeatLossEndsSession(t *testing.T) {
	t.Parallel()
	f := newFake()
	states := newStateLog()
	s := open(t, "tcp", f.serveTCP(t), Options{
		Passcode: "1234", Heartbeat: 50 * time.Millisecond, Timeout: 200 * time.Millisecond,
		ReconnectFor: 500 * time.Millisecond, OnState: states.record,
	})
	f.mute.Store(true)
	select {
	case <-s.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("session never gave up")
	}
	if s.Err() == nil || errors.Is(s.Err(), ErrClosed) {
		t.Fatalf("err %v", s.Err())
	}
	states.await(t, Disconnected)
	if s.State() != Disconnected || states.cause(Disconnected) == nil {
		t.Fatalf("state %s, cause %v", s.State(), states.cause(Disconnected))
	}
	if err := s.Send("/go"); err == nil {
		t.Fatal("send on an ended session succeeded")
	}
}

func TestClose(t *testing.T) {
	s := open(t, "tcp", newFake().serveTCP(t), Options{Passcode: "1234"})
	s.Close()
	s.Close() // idempotent
	if !errors.Is(s.Err(), ErrClosed) || s.State() != Disconnected {
		t.Fatalf("err %v, state %s", s.Err(), s.State())
	}
	if err := s.Send("/go"); !errors.Is(err, ErrClosed) {
		t.Fatalf("send after close: %v", err)
	}
}
