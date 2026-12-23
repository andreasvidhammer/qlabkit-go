package mdns

import (
	"net/netip"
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
