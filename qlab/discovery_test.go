package qlab

import (
	"net/netip"
	"reflect"
	"testing"

	"github.com/andreasvidhammer/qlabkit-go/internal/mdns"
)

func TestMergeTCPAndUDP(t *testing.T) {
	lan, lo := netip.MustParseAddr("192.168.0.11"), netip.MustParseAddr("127.0.0.1")
	txt := map[string][]byte{"uid": []byte("AB12C-DEF-GH345"), "version": {0xe3, 0x15, 0, 0, 0, 0, 0, 0}}
	ss := merge([]mdns.Instance{
		{Name: "StudioMac", Service: ServiceTCP, Host: "studiomac.local.", Port: 53000, Addrs: []netip.Addr{lan}, Text: txt},
		{Name: "StudioMac", Service: ServiceUDP, Host: "studiomac.local.", Port: 53010, Addrs: []netip.Addr{lan, lo}, Text: txt},
	})
	if len(ss) != 1 {
		t.Fatalf("not merged: %+v", ss)
	}
	s := ss[0]
	if s.TCPPort != 53000 || s.UDPPort != 53010 || s.UID != "AB12C-DEF-GH345" || s.Build != 5603 || len(s.Addrs) != 2 {
		t.Fatalf("bad merge %+v", s)
	}
	want := Target{Network: "udp", Addrs: []string{"192.168.0.11:53010", "127.0.0.1:53010"}, Name: "StudioMac", UID: "AB12C-DEF-GH345"}
	if got := s.Target("udp"); !reflect.DeepEqual(got, want) {
		t.Fatalf("target %+v", got)
	}
}

// The union of two sorted address lists must be sorted again: the _tcp record
// may have resolved only on lo0 when the _udp one already has the LAN address.
func TestMergeKeepsLANAddressFirst(t *testing.T) {
	lan, ll := netip.MustParseAddr("192.168.0.158"), netip.MustParseAddr("fe80::1%lo0")
	lo := netip.MustParseAddr("127.0.0.1")
	ss := merge([]mdns.Instance{
		{Name: "Mac", Service: ServiceTCP, Host: "mac.local.", Port: 53000, Addrs: []netip.Addr{ll, lo}},
		{Name: "Mac", Service: ServiceUDP, Host: "mac.local.", Port: 53000, Addrs: []netip.Addr{lan, ll, lo}},
	})
	if want := []netip.Addr{lan, ll, lo}; !reflect.DeepEqual(ss[0].Addrs, want) {
		t.Fatalf("addrs %v, want %v", ss[0].Addrs, want)
	}
}

func TestParseTarget(t *testing.T) {
	for in, want := range map[string]string{
		"10.0.1.20":             "tcp://10.0.1.20:53000",
		"10.0.1.20:53010":       "tcp://10.0.1.20:53010",
		"udp://studio.local":    "udp://studio.local:53000",
		"UDP://10.0.1.20:53000": "udp://10.0.1.20:53000",
		"tcp://[fe80::1]:53000": "tcp://[fe80::1]:53000",
		"::1":                   "tcp://[::1]:53000",
	} {
		got, err := ParseTarget(in)
		if err != nil || got.String() != want {
			t.Errorf("%q: got %v %v, want %s", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "http://x", "host:0", "host:port"} {
		if _, err := ParseTarget(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
