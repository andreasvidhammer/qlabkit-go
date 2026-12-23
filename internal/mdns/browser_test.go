package mdns

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/miekg/dns"
)

const svc = "_qlab._tcp.local."

// roundTrip packs and unpacks, so records arrive in the same presentation
// format a real packet produces (TXT bytes as \DDD escapes and all).
func roundTrip(t *testing.T, rrs ...dns.RR) *dns.Msg {
	t.Helper()
	m := new(dns.Msg)
	m.Response = true
	m.Answer = rrs
	b, err := m.Pack()
	if err != nil {
		t.Fatal(err)
	}
	out := new(dns.Msg)
	if err := out.Unpack(b); err != nil {
		t.Fatal(err)
	}
	return out
}

func hdr(name string, typ uint16, ttl uint32, flush bool) dns.RR_Header {
	class := uint16(dns.ClassINET)
	if flush {
		class |= cacheFlush
	}
	return dns.RR_Header{Name: name, Rrtype: typ, Class: class, Ttl: ttl}
}

func announce(t *testing.T, ip string) *dns.Msg {
	inst := `Studio\032Mac\032(2).` + svc
	host := "Studio-Mac.local."
	return roundTrip(t,
		&dns.PTR{Hdr: hdr(svc, dns.TypePTR, 4500, false), Ptr: inst},
		&dns.SRV{Hdr: hdr(inst, dns.TypeSRV, 120, true), Target: host, Port: 53000},
		// QLab's real TXT: uid, and version as 8 raw little-endian bytes (5602).
		&dns.TXT{Hdr: hdr(inst, dns.TypeTXT, 4500, true),
			Txt: []string{"uid=AB12C-DEF-GH345", `version=\226\021\000\000\000\000\000\000`}},
		&dns.A{Hdr: hdr(host, dns.TypeA, 120, true), A: netip.MustParseAddr(ip).AsSlice()},
	)
}

func TestResolveFromAnnouncement(t *testing.T) {
	c := newCache()
	now := time.Now()
	c.ingest(announce(t, "192.168.0.158"), 11, false, []string{svc}, now, time.Minute)

	got := c.snapshot([]string{svc})
	if len(got) != 1 {
		t.Fatalf("want 1 instance, got %+v", got)
	}
	in := got[0]
	if in.Name != "Studio Mac (2)" || in.Service != "_qlab._tcp" || in.Port != 53000 || in.Host != "Studio-Mac.local." {
		t.Fatalf("bad instance %+v", in)
	}
	if v := in.Text["version"]; string(v) != "\xe2\x15\x00\x00\x00\x00\x00\x00" {
		t.Fatalf("TXT version not raw bytes: %q", v)
	}
	if string(in.Text["uid"]) != "AB12C-DEF-GH345" {
		t.Fatalf("uid %q", in.Text["uid"])
	}
}

// The flush bit is per interface: loopback and LAN answers must coexist.
func TestCacheFlushIsPerInterface(t *testing.T) {
	c := newCache()
	now := time.Now()
	c.ingest(announce(t, "127.0.0.1"), 1, false, []string{svc}, now, time.Minute)
	c.ingest(announce(t, "192.168.0.158"), 11, false, []string{svc}, now.Add(2*time.Second), time.Minute)

	addrs := c.snapshot([]string{svc})[0].Addrs
	want := []netip.Addr{netip.MustParseAddr("192.168.0.158"), netip.MustParseAddr("127.0.0.1")}
	if len(addrs) != 2 || addrs[0] != want[0] || addrs[1] != want[1] {
		t.Fatalf("addrs %v, want %v (LAN first)", addrs, want)
	}

	// On the same interface, a flushed record does replace the old address.
	c.ingest(announce(t, "192.168.0.200"), 11, false, []string{svc}, now.Add(4*time.Second), time.Minute)
	addrs = c.snapshot([]string{svc})[0].Addrs
	if len(addrs) != 2 || addrs[0] != netip.MustParseAddr("192.168.0.200") {
		t.Fatalf("after flush: %v", addrs)
	}
}

func TestGoodbyeRemoves(t *testing.T) {
	c := newCache()
	now := time.Now()
	c.ingest(announce(t, "192.168.0.158"), 11, false, []string{svc}, now, time.Minute)
	bye := roundTrip(t, &dns.PTR{Hdr: hdr(svc, dns.TypePTR, 0, false), Ptr: `Studio\032Mac\032(2).` + svc})
	c.ingest(bye, 11, false, []string{svc}, now, time.Minute)
	if got := c.snapshot([]string{svc}); len(got) != 0 {
		t.Fatalf("still present after goodbye: %+v", got)
	}
}

func TestMissedRefreshesExpire(t *testing.T) {
	c := newCache()
	start := time.Now()
	c.ingest(announce(t, "192.168.0.158"), 11, false, []string{svc}, start, 10*time.Second)

	c.expire(start.Add(25*time.Second), start, 10*time.Second)
	if len(c.snapshot([]string{svc})) != 1 {
		t.Fatal("dropped before three refreshes were missed")
	}
	c.expire(start.Add(31*time.Second), start, 10*time.Second)
	if len(c.snapshot([]string{svc})) != 0 {
		t.Fatal("kept after three missed refreshes")
	}
}

func TestIgnoresOtherServices(t *testing.T) {
	c := newCache()
	other := roundTrip(t, &dns.PTR{Hdr: hdr("_airplay._tcp.local.", dns.TypePTR, 4500, false), Ptr: "TV._airplay._tcp.local."})
	c.ingest(other, 11, false, []string{svc}, time.Now(), time.Minute)
	if len(c.ptr) != 0 {
		t.Fatalf("cached unrelated service: %v", c.ptr)
	}
}

func TestUnescape(t *testing.T) {
	for in, want := range map[string]string{
		`Front\032of\032House`: "Front of House",
		`B\195\184rge`:         "Børge",
		`a\.b\\c`:              `a.b\c`,
		`plain`:                "plain",
	} {
		if got := unescape(in); got != want {
			t.Errorf("unescape(%q) = %q, want %q", in, got, want)
		}
	}
}

// testBrowser runs a browser on loopback sockets of its own, with made-up
// interfaces, and records the queries it would send.
type testBrowser struct {
	mu      sync.Mutex
	ifs     []iface
	queried map[int]int // interface index -> queries
	conns   chan *net.UDPConn
	changes chan []Instance
}

func startBrowser(t *testing.T, ifs ...iface) *testBrowser {
	t.Helper()
	tb := &testBrowser{ifs: ifs, queried: map[int]int{}, conns: make(chan *net.UDPConn, 8), changes: make(chan []Instance, 8)}
	b := newBrowser(Config{Services: []string{"_qlab._tcp"}, Refresh: time.Minute, Logf: t.Logf,
		OnChange: func(in []Instance) { tb.changes <- in }})
	b.listIfaces = func() ([]iface, error) {
		tb.mu.Lock()
		defer tb.mu.Unlock()
		return append([]iface(nil), tb.ifs...), nil
	}
	b.listen = func(func(string, ...any)) (*net.UDPConn, bool, error) {
		c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err == nil {
			tb.conns <- c
		}
		return c, true, err
	}
	b.send = func(ifi *net.Interface, _ []byte) error {
		tb.mu.Lock()
		defer tb.mu.Unlock()
		tb.queried[ifi.Index]++
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- b.run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("run returned %v", err)
		}
	})
	return tb
}

func (tb *testBrowser) setIfaces(ifs ...iface) {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	tb.ifs = ifs
}

func (tb *testBrowser) queries(index int) int {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	return tb.queried[index]
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(6 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("never happened: %s", what)
}

func testIface(index int, addrs string) iface {
	return iface{net.Interface{Index: index, Name: "test" + addrs}, addrs}
}

// Starting without a network is fine, and one that comes up later, or
// changes address, is queried at once instead of at the next refresh.
func TestLaterInterfacesAreQueried(t *testing.T) {
	t.Parallel()
	tb := startBrowser(t)
	time.Sleep(1200 * time.Millisecond)
	tb.setIfaces(testIface(90, "10.0.0.1/24"))
	waitFor(t, "query on the new interface", func() bool { return tb.queries(90) > 0 })
	tb.setIfaces(testIface(90, "10.0.0.1/24"), testIface(91, "10.0.1.1/24"))
	waitFor(t, "query on the second interface", func() bool { return tb.queries(91) > 0 })
}

func TestFailedSocketIsReplaced(t *testing.T) {
	t.Parallel()
	tb := startBrowser(t, testIface(90, "10.0.0.1/24"))
	(<-tb.conns).Close()
	var c *net.UDPConn
	select {
	case c = <-tb.conns:
	case <-time.After(5 * time.Second):
		t.Fatal("no new socket")
	}
	pkt, err := announce(t, "192.168.0.158").Pack()
	if err != nil {
		t.Fatal(err)
	}
	from, err := net.Dial("udp4", c.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer from.Close()
	from.Write(pkt)
	select {
	case in := <-tb.changes:
		if len(in) != 1 || in[0].Name != "Studio Mac (2)" {
			t.Fatalf("got %+v", in)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("deaf after replacing the socket")
	}
}

// Addresses learnt on an interface go with it, or with its network; the
// ones learnt elsewhere stay.
func TestAddressesGoWithTheirInterface(t *testing.T) {
	b := newBrowser(Config{Services: []string{"_qlab._tcp"}, Logf: t.Logf})
	b.legacy = true // no socket to join groups on
	ifs := []iface{testIface(1, "127.0.0.1/8"), testIface(11, "192.168.0.2/24")}
	b.listIfaces = func() ([]iface, error) { return ifs, nil }
	learn := func() {
		b.c.ingest(announce(t, "127.0.0.1"), 1, false, b.services, time.Now(), time.Minute)
		b.c.ingest(announce(t, "192.168.0.158"), 11, false, b.services, time.Now(), time.Minute)
	}
	check := func(what string, fresh bool, want int) {
		t.Helper()
		if got := b.updateIfaces(); got != fresh {
			t.Errorf("%s: fresh = %v", what, got)
		}
		if got := len(b.c.snapshot(b.services)[0].Addrs); got != want {
			t.Errorf("%s: %d addresses, want %d", what, got, want)
		}
	}
	learn()
	check("start", true, 2)
	check("no change", false, 2)
	ifs = []iface{ifs[0], testIface(11, "10.0.0.2/24")}
	check("other network", true, 1)
	learn()
	ifs = ifs[:1]
	check("unplugged", false, 1)
}
