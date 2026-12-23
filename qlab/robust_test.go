package qlab

import (
	"context"
	"errors"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/andreasvidhammer/qlabkit-go/osc"
)

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	eventuallyFor(t, 3*time.Second, what, ok)
}

func within(t *testing.T, d time.Duration, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s took more than %s", what, d)
	}
}

// stall answers one connection's handshake and then stops reading.
func stall(t *testing.T) (addr string, stop *atomic.Bool) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	stop = &atomic.Bool{}
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		t.Cleanup(func() { conn.Close() })
		conn.(*net.TCPConn).SetReadBuffer(4096)
		f, d, slip, buf := newFake(), dedupe{}, osc.SlipDecoder{}, make([]byte, 4096)
		for !stop.Load() {
			n, err := conn.Read(buf)
			if err != nil {
				return
			}
			for _, pkt := range slip.Feed(buf[:n]) {
				if reply := f.answer(&d, pkt); reply != nil {
					conn.Write(osc.SlipEncode(reply))
				}
			}
		}
	}()
	return ln.Addr().String(), stop
}

// flood fills the socket buffers until a Send blocks, and returns once it has.
func flood(s *Session) (sendErr <-chan error) {
	errc := make(chan error, 1)
	var last atomic.Int64
	last.Store(time.Now().UnixNano())
	go func() {
		big := strings.Repeat("x", 1<<16)
		for {
			if err := s.Send("/fill", big); err != nil {
				errc <- err
				return
			}
			last.Store(time.Now().UnixNano())
		}
	}()
	for time.Since(time.Unix(0, last.Load())) < 100*time.Millisecond {
		time.Sleep(10 * time.Millisecond)
	}
	return errc
}

func TestStalledPeerDoesNotBlockClose(t *testing.T) {
	t.Parallel()
	addr, stop := stall(t)
	s := open(t, "tcp", addr, Options{Passcode: "1234", Timeout: time.Minute})
	stop.Store(true)
	sendErr := flood(s)
	within(t, time.Second, "Close", func() { s.Close() })
	within(t, time.Second, "the blocked Send", func() {
		if err := <-sendErr; err == nil {
			t.Error("blocked Send reported success")
		}
	})
}

func TestStalledPeerFailsHeartbeatAndWrites(t *testing.T) {
	t.Parallel()
	for name, heartbeat := range map[string]time.Duration{"heartbeat": 100 * time.Millisecond, "write deadline": -1} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			addr, stop := stall(t)
			states := newStateLog()
			s := open(t, "tcp", addr, Options{
				Passcode: "1234", Heartbeat: heartbeat, Timeout: 400 * time.Millisecond,
				ReconnectFor: -1, OnState: states.record,
			})
			stop.Store(true)
			flood(s)
			within(t, 1500*time.Millisecond, "noticing the stall", func() { <-s.Done() })
		})
	}
}

// A Request that times out while the connection is stalled returns on time.
func TestStalledPeerRequestHonoursContext(t *testing.T) {
	t.Parallel()
	addr, stop := stall(t)
	s := open(t, "tcp", addr, Options{Passcode: "1234", Timeout: time.Minute})
	stop.Store(true)
	flood(s)
	c, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	within(t, 500*time.Millisecond, "Request", func() {
		if _, err := s.Request(c, "/version"); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got %v", err)
		}
	})
}

func TestUDPHeartbeatSurvivesLostPackets(t *testing.T) {
	t.Parallel()
	port := freeUDPPort(t)
	f := newFake()
	var lose, thumps atomic.Int32
	f.intercept = func(m osc.Message) bool {
		if !strings.HasSuffix(m.Address, "/thump") {
			return false
		}
		thumps.Add(1)
		return lose.Add(-1) >= 0
	}
	addr := f.serveUDP(t, port)
	s := open(t, "udp", addr, Options{
		Passcode: "1234", UDPReplyPort: port, ReconnectFor: -1,
		Heartbeat: 100 * time.Millisecond, Timeout: 600 * time.Millisecond,
	})
	lose.Store(2) // in a row
	n := thumps.Load()
	eventually(t, "several more heartbeats", func() bool { return thumps.Load() > n+heartbeatTries+2 })
	if err := s.Err(); err != nil {
		t.Fatalf("session ended: %v", err)
	}
	if n := f.connects.Load(); n != 1 {
		t.Fatalf("%d connects: it reconnected", n)
	}

	lose.Store(1000) // really gone
	within(t, 3*time.Second, "noticing the loss", func() { <-s.Done() })
}

// openUDPPair opens two sessions that QLab sees as one client.
func openUDPPair(t *testing.T, f *fakeQLab) (a, b *Session, aStates, bStates *stateLog) {
	port := freeUDPPort(t)
	addr := f.serveUDP(t, port)
	one := func() (*Session, *stateLog) {
		states := newStateLog()
		s := open(t, "udp", addr, Options{
			Passcode: "1234", UDPReplyPort: port, Heartbeat: 100 * time.Millisecond, OnState: states.record,
		})
		states.await(t, Connected)
		return s, states
	}
	a, aStates = one()
	b, bStates = one()
	return a, b, aStates, bStates
}

// QLab restarts so quickly that no heartbeat goes unanswered. Both sessions
// must reconnect, not only the first to find out.
func TestUDPNoticesQuickRestart(t *testing.T) {
	t.Parallel()
	f := newFake()
	_, _, a, b := openUDPPair(t, f)
	f.forget()
	for _, states := range []*stateLog{a, b} {
		states.await(t, Connecting)
		if err := states.cause(Connecting); !errors.Is(err, errForgotten) {
			t.Errorf("cause %v", err)
		}
		states.await(t, Connected)
	}
	eventually(t, "keep-alive on again", f.kept.Load)
}

// Closing one session disconnects the client that QLab sees behind both.
func TestUDPSurvivesClosingTheOtherSession(t *testing.T) {
	t.Parallel()
	f := newFake()
	a, _, _, b := openUDPPair(t, f)
	a.Close()
	b.await(t, Connecting)
	b.await(t, Connected)
	eventually(t, "keep-alive on again", f.kept.Load)
}

func TestUDPKeepAliveUnansweredIsNoLoss(t *testing.T) {
	t.Parallel()
	f := newFake()
	var asked atomic.Int32
	f.intercept = func(m osc.Message) bool {
		if m.Address != "/udpKeepAlive" || len(m.Args) > 0 {
			return false
		}
		asked.Add(1)
		return true
	}
	port := freeUDPPort(t)
	s := open(t, "udp", f.serveUDP(t, port), Options{
		Passcode: "1234", UDPReplyPort: port, Heartbeat: 50 * time.Millisecond, Timeout: 200 * time.Millisecond,
	})
	eventually(t, "more checks than heartbeatTries", func() bool { return asked.Load() > heartbeatTries+2 })
	if n := f.connects.Load(); n != 1 || s.State() != Connected {
		t.Fatalf("%d connects, %s", n, s.State())
	}
}

// Callbacks may use the Session, and get it even before Open has returned.
func TestCallbacksCanUseTheSession(t *testing.T) {
	t.Parallel()
	for _, network := range []string{"tcp", "udp"} {
		t.Run(network, func(t *testing.T) {
			f, port := newFake(), freeUDPPort(t)
			addr := ""
			if network == "tcp" {
				addr = f.serveTCP(t)
			} else {
				addr = f.serveUDP(t, port)
			}
			fromState, fromMessage := make(chan error, 8), make(chan error, 8)
			open(t, network, addr, Options{
				Passcode: "1234", UDPReplyPort: port,
				OnState: func(s *Session, st State, _ error) {
					if st == Connected {
						_, err := s.Request(ctx(t), "/version")
						s.Send("/workspaces") // its reply triggers OnMessage
						fromState <- err
					}
				},
				OnMessage: func(s *Session, m osc.Message) {
					_, err := s.Request(ctx(t), "/echo", 1)
					fromMessage <- err
				},
			})
			for name, ch := range map[string]chan error{"OnState": fromState, "OnMessage": fromMessage} {
				select {
				case err := <-ch:
					if err != nil {
						t.Errorf("Request in %s: %v", name, err)
					}
				case <-time.After(4 * time.Second):
					t.Fatalf("%s never ran", name)
				}
			}
		})
	}
}

func TestSlowCallbackDelaysNobodyElse(t *testing.T) {
	t.Parallel()
	port := freeUDPPort(t)
	addr := newFake().serveUDP(t, port)
	release, blocked := make(chan bool), make(chan bool, 8)
	slow := open(t, "udp", addr, Options{Passcode: "1234", UDPReplyPort: port,
		OnMessage: func(*Session, osc.Message) { blocked <- true; <-release }})
	defer close(release)
	other := open(t, "udp", addr, Options{Passcode: "1234", UDPReplyPort: port})
	slow.Send("/workspaces")
	<-blocked
	for _, s := range []*Session{slow, other} {
		if rtt, err := s.Ping(ctx(t)); err != nil || rtt > 200*time.Millisecond {
			t.Fatalf("ping %v, %v", rtt, err)
		}
	}
}

func TestCloseFromCallback(t *testing.T) {
	t.Parallel()
	addr := newFake().serveTCP(t)
	ended := make(chan error, 1)
	record := func(st State, cause error) {
		if st == Disconnected {
			ended <- cause
		}
	}
	// While Open is still running: it must fail with ErrClosed, not hang.
	hang, err := net.Listen("tcp", "127.0.0.1:0") // accepts, never answers
	if err != nil {
		t.Fatal(err)
	}
	defer hang.Close()
	within(t, time.Second, "Open closed by its own callback", func() {
		_, err := Open(ctx(t), Target{Network: "tcp", Addrs: []string{hang.Addr().String()}}, Options{
			OnState: func(s *Session, st State, cause error) {
				if st == Connecting {
					s.Close()
				}
				record(st, cause)
			}})
		if !errors.Is(err, ErrClosed) {
			t.Errorf("Open returned %v", err)
		}
	})
	<-ended

	s := open(t, "tcp", addr, Options{Passcode: "1234", OnState: func(s *Session, st State, cause error) {
		if st == Connected {
			s.Close()
		}
		record(st, cause)
	}})
	within(t, time.Second, "ending", func() { <-s.Done(); <-ended })
	if !errors.Is(s.Err(), ErrClosed) {
		t.Fatalf("err %v", s.Err())
	}
}

func TestNoCallbackAfterTheLast(t *testing.T) {
	var d dispatcher
	ran := make(chan int, 3)
	d.post(func() { ran <- 1 }, false)
	d.post(func() { ran <- 2 }, true)
	d.post(func() { ran <- 3 }, false)
	if a, b := <-ran, <-ran; a != 1 || b != 2 {
		t.Fatalf("ran %d, %d", a, b)
	}
	select {
	case <-ran:
		t.Fatal("ran one more")
	case <-time.After(50 * time.Millisecond):
	}
}

// A callback that has run must not keep its message in memory, even
// while the queue is still in use.
func TestHandledMessagesAreFreed(t *testing.T) {
	var d dispatcher
	var handled []weak.Pointer[[1 << 16]byte]
	entered, release := make(chan bool), make(chan bool)
	d.post(func() { entered <- true; <-release }, false)
	<-entered
	for range 10 {
		msg := new([1 << 16]byte)
		handled = append(handled, weak.Make(msg))
		d.post(func() { msg[0]++ }, false)
	}
	d.post(func() { entered <- true; <-release }, false) // still busy after them
	release <- true
	<-entered
	defer close(release)
	eventually(t, "handled messages freed", func() bool {
		runtime.GC()
		return !slices.ContainsFunc(handled, func(p weak.Pointer[[1 << 16]byte]) bool { return p.Value() != nil })
	})
}

// A repeated Request sits out QLab's duplicate window; a /go must not.
func TestSendDoesNotWaitForRequests(t *testing.T) {
	s := open(t, "tcp", newFake().serveTCP(t), Options{Scope: NoWorkspace})
	if _, err := s.Request(ctx(t), "/version"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := s.Request(ctx(t), "/version")
		done <- err
	}()
	time.Sleep(20 * time.Millisecond) // the repeat is now waiting
	start := time.Now()
	if err := s.Send("/go"); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Errorf("/go took %s", d)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Requests to one address with different arguments, one of them held back by
// the duplicate window, still each get their own reply.
func TestRepliesMatchRequestsInOrderSent(t *testing.T) {
	s := open(t, "tcp", newFake().serveTCP(t), Options{Scope: NoWorkspace})
	var wg sync.WaitGroup
	for round := range 5 {
		for n := range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if got, err := echo(s, ctx(t), n); err != nil || got != n {
					t.Errorf("round %d: asked %d, got %d, %v", round, n, got, err)
				}
			}()
		}
		time.Sleep(10 * time.Millisecond)
	}
	wg.Wait()
}

func echo(s *Session, c context.Context, n int) (int, error) {
	m, err := s.Request(c, "/echo", n)
	if err != nil {
		return 0, err
	}
	e, _ := parseEnvelope(m)
	var got int
	for _, r := range string(e.Data) {
		if r >= '0' && r <= '9' {
			got = got*10 + int(r-'0')
		}
	}
	return got, nil
}

func TestLateReplyIsNotTakenForTheNext(t *testing.T) {
	t.Parallel()
	f := newFake()
	unclaimed := make(chan osc.Message, 8)
	f.intercept = func(m osc.Message) bool {
		if m.Address == "/echo" && m.Args[0] == int32(1) {
			time.Sleep(200 * time.Millisecond)
		}
		return false
	}
	s := open(t, "tcp", f.serveTCP(t), Options{Scope: NoWorkspace,
		OnMessage: func(_ *Session, m osc.Message) { unclaimed <- m }})
	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := echo(s, short, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if got, err := echo(s, ctx(t), 2); err != nil || got != 2 {
		t.Fatalf("asked 2, got %d, %v", got, err)
	}
	select {
	case m := <-unclaimed:
		if !strings.Contains(m.String(), "[1]") {
			t.Fatalf("OnMessage got %s", m)
		}
	case <-time.After(time.Second):
		t.Fatal("the late reply never reached OnMessage")
	}
}

// If the abandoned request's reply was lost instead of late, the next
// request must still be answered, only a little later, and that delay must
// not go on forever.
func TestLostReplyDoesNotStealTheNext(t *testing.T) {
	t.Parallel()
	f := newFake()
	var lose atomic.Bool
	f.intercept = func(m osc.Message) bool { return m.Address == "/echo" && lose.Swap(false) }
	s := open(t, "tcp", f.serveTCP(t), Options{Scope: NoWorkspace})
	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	lose.Store(true)
	if _, err := echo(s, short, 1); err == nil {
		t.Fatal("answered")
	}
	abandoned := time.Now()
	for n := 2; time.Since(abandoned) < lateWindow+500*time.Millisecond; n++ {
		start := time.Now()
		if got, err := echo(s, ctx(t), n); err != nil || got != n {
			t.Fatalf("asked %d, got %d, %v", n, got, err)
		}
		d := time.Since(start)
		if d > lateGrace+150*time.Millisecond {
			t.Fatalf("request %d took %s", n, d)
		}
		if start.Sub(abandoned) > lateWindow+50*time.Millisecond && d > lateGrace/2 {
			t.Fatalf("still slowed down after lateWindow: %s", d)
		}
		time.Sleep(100 * time.Millisecond)
	}
	out := s.client.Load().out
	out.mu.Lock()
	defer out.mu.Unlock()
	if n := len(out.pending); n != 0 {
		t.Fatalf("%d addresses still queued", n)
	}
}

// QLab restarting: refused for longer than the old 2.2 s limit, then up but
// without its workspace, then back to normal.
func TestReconnectSurvivesRestart(t *testing.T) {
	t.Parallel()
	f := newFake()
	ln := f.listenOn(t, "127.0.0.1:0")
	states := newStateLog()
	s := open(t, "tcp", ln.Addr().String(), Options{Passcode: "1234", OnState: states.record})
	states.await(t, Connected)
	ln.Close()
	f.dropConns()
	states.await(t, Connecting)
	time.Sleep(2500 * time.Millisecond)
	if s.State() != Connecting {
		t.Fatalf("gave up: %v", s.Err())
	}
	f.closed.Store(true)
	before := f.connects.Load()
	f.listenOn(t, ln.Addr().String())
	eventuallyFor(t, 6*time.Second, "a connect while no workspace is open", func() bool { return f.connects.Load() > before })
	f.closed.Store(false)
	eventuallyFor(t, 9*time.Second, "reconnected", func() bool { return s.State() == Connected })
}

func eventuallyFor(t *testing.T, d time.Duration, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("never happened: %s", what)
}

func TestReconnectIsBounded(t *testing.T) {
	t.Parallel()
	for _, limit := range []time.Duration{-1, 1300 * time.Millisecond} {
		f := newFake()
		ln := f.listenOn(t, "127.0.0.1:0")
		s := open(t, "tcp", ln.Addr().String(), Options{Passcode: "1234", ReconnectFor: limit})
		start := time.Now()
		ln.Close()
		f.dropConns()
		within(t, max(limit, 0)+time.Second, "giving up", func() { <-s.Done() })
		if d := time.Since(start); d < limit {
			t.Errorf("gave up after %s, want %s", d, limit)
		}
		if s.Err() == nil {
			t.Error("no error")
		}
	}
}

// A changed passcode is QLab's answer, so it ends the reconnect at once.
func TestReconnectStopsOnRejection(t *testing.T) {
	t.Parallel()
	f := newFake()
	s := open(t, "tcp", f.serveTCP(t), Options{Passcode: "view"})
	f.mu.Lock()
	delete(f.grants, "view")
	f.mu.Unlock()
	f.dropConns()
	within(t, time.Second, "ending", func() { <-s.Done() })
	if !errors.Is(s.Err(), ErrBadPasscode) {
		t.Fatalf("got %v", s.Err())
	}
}
