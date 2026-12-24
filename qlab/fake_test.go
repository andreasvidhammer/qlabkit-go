package qlab

import (
	"bytes"
	"encoding/json"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/osc"
)

// fakeQLab answers the way QLab 5.6 was observed to: it ignores a message
// identical to the previous one within 100ms, answers /connect with
// "ok:<perms>", "ok:" (protected, no passcode), "badpass" or "error", and
// over UDP sends every reply to a fixed reply port.
type fakeQLab struct {
	grants   map[string]string // passcode -> connect reply data
	mute     atomic.Bool       // stop answering anything
	other    atomic.Bool       // WS2 is in front, not WS1
	closed   atomic.Bool       // no workspace is open
	connects atomic.Int32
	known    atomic.Bool  // has a connected client; one is enough for UDP
	kept     atomic.Bool  // that client's /udpKeepAlive
	accepts  atomic.Int32 // TCP connections ever
	open     atomic.Int32 // TCP connections now

	// intercept, if set, sees every message first (also ones QLab ignores as
	// duplicates) and may return true to swallow it, or sleep to answer late.
	intercept func(osc.Message) bool

	mu         sync.Mutex
	conns      []net.Conn
	workspaces []Workspace
}

func newFake() *fakeQLab {
	f := &fakeQLab{grants: map[string]string{
		"1234": "ok:view|edit|control",
		"view": "ok:view",
	}}
	f.setWorkspaces("WS1", "WS2")
	return f
}

func (f *fakeQLab) setWorkspaces(ids ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.workspaces = []Workspace{}
	for _, id := range ids {
		f.workspaces = append(f.workspaces, Workspace{ID: id, Name: "Show " + id, Version: "5.6.2", Port: 53000, UDPReplyPort: 53001})
	}
}

// serveTCP listens on loopback and returns the address.
func (f *fakeQLab) serveTCP(t *testing.T) string {
	t.Helper()
	return f.listenOn(t, "127.0.0.1:0").Addr().String()
}

// listenOn serves f on addr, which may be one it was served on before.
func (f *fakeQLab) listenOn(t *testing.T, addr string) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			f.accepts.Add(1)
			f.open.Add(1)
			f.mu.Lock()
			f.conns = append(f.conns, conn)
			f.mu.Unlock()
			go f.serveConn(conn)
		}
	}()
	t.Cleanup(func() { ln.Close(); f.dropConns() })
	return ln
}

func (f *fakeQLab) serveConn(conn net.Conn) {
	defer f.open.Add(-1)
	defer conn.Close()
	var slip osc.SlipDecoder
	var d dedupe
	buf := make([]byte, 4096)
	for {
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
}

// dropConns closes every TCP connection, as when QLab quits or the link dies.
func (f *fakeQLab) dropConns() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.conns {
		c.Close()
	}
	f.conns = nil
}

// serveUDP listens on loopback and sends replies to replyPort, not to the
// sender's port.
func (f *fakeQLab) serveUDP(t *testing.T, replyPort int) string {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	go func() {
		var d dedupe
		buf := make([]byte, 4096)
		for {
			n, from, err := conn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			if reply := f.answer(&d, buf[:n]); reply != nil {
				conn.WriteToUDP(reply, &net.UDPAddr{IP: from.IP, Port: replyPort})
			}
		}
	}()
	return conn.LocalAddr().String()
}

type dedupe struct {
	last []byte
	at   time.Time
}

func (d *dedupe) drop(pkt []byte) bool {
	dup := bytes.Equal(pkt, d.last) && time.Since(d.at) < 100*time.Millisecond
	d.last, d.at = append([]byte(nil), pkt...), time.Now()
	return dup
}

func (f *fakeQLab) answer(d *dedupe, pkt []byte) []byte {
	ms, err := osc.Decode(pkt)
	if err != nil || len(ms) == 0 {
		return nil
	}
	m := ms[0]
	if f.intercept != nil && f.intercept(m) {
		return nil
	}
	if f.mute.Load() || d.drop(pkt) {
		return nil
	}
	body := map[string]any{"address": m.Address, "status": "ok"}
	switch addr := m.Address; {
	case addr == "/version":
		body["data"] = "5.6.2"
	case addr == "/workspaces":
		f.mu.Lock()
		body["data"] = f.workspaces
		f.mu.Unlock()
	case addr == "/connect": // the front workspace
		front := "WS1"
		if f.other.Load() {
			front = "WS2"
		}
		f.connect(m, front, body)
	case strings.HasPrefix(addr, "/workspace/") && strings.HasSuffix(addr, "/connect"):
		switch id := strings.TrimSuffix(strings.TrimPrefix(addr, "/workspace/"), "/connect"); id {
		case "WS1", "WS2":
			f.connect(m, id, body)
		default:
			body["data"] = "error"
		}
	case addr == "/udpKeepAlive" && len(m.Args) == 0:
		body["data"] = f.kept.Load()
	case addr == "/udpKeepAlive":
		f.kept.Store(m.Args[0] == true && f.known.Load()) // ignored before a connect
		return nil
	case addr == "/disconnect":
		f.forget()
		return nil
	case addr == "/echo": // not QLab's: tells which request a reply answers
		body["data"] = m.Args
	case strings.HasPrefix(addr, "/workspace/") && strings.HasSuffix(addr, "/thump"):
		body["data"] = "thump"
	default:
		return nil // action messages get no reply
	}
	js, _ := json.Marshal(body)
	reply, _ := osc.Encode("/reply"+m.Address, string(js))
	return reply
}

// forget drops the UDP client, as a restart or a /disconnect does. A thump
// is still answered.
func (f *fakeQLab) forget() {
	f.known.Store(false)
	f.kept.Store(false)
}

func (f *fakeQLab) connect(m osc.Message, id string, body map[string]any) {
	f.connects.Add(1)
	body["workspace_id"] = id
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case f.closed.Load():
		body["data"] = "error"
	case len(m.Args) == 0:
		body["data"] = "ok:" // protected: nothing granted without a passcode
	case f.grants[m.Args[0].(string)] != "":
		body["data"] = f.grants[m.Args[0].(string)]
		f.known.Store(true)
	default:
		body["data"] = "badpass"
	}
}
