package osc

import (
	"reflect"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	pkt, err := Encode("/cue/1/name", "My Cue", int32(3), float32(0.5), true)
	if err != nil {
		t.Fatal(err)
	}
	ms, err := Decode(pkt)
	if err != nil {
		t.Fatal(err)
	}
	want := Message{"/cue/1/name", []any{"My Cue", int32(3), float32(0.5), true}}
	if !reflect.DeepEqual(ms[0], want) {
		t.Fatalf("got %#v", ms[0])
	}
}

func TestParseLine(t *testing.T) {
	addr, args, err := ParseLine(`/cue/"1"/name "4" 4 1.5 hello "a \"b\""`)
	if err != nil {
		t.Fatal(err)
	}
	if addr != "/cue/1/name" {
		t.Fatalf("addr %q", addr)
	}
	want := []any{"4", int32(4), float32(1.5), "hello", `a "b"`}
	if !reflect.DeepEqual(args, want) {
		t.Fatalf("got %#v", args)
	}
}

func TestSlip(t *testing.T) {
	in := []byte{1, slipEnd, 2, slipEsc, 3}
	var d SlipDecoder
	enc := SlipEncode(in)
	got := d.Feed(enc[:3])
	got = append(got, d.Feed(enc[3:])...)
	if len(got) != 1 || !reflect.DeepEqual(got[0], in) {
		t.Fatalf("got %v", got)
	}
}

func TestMessageString(t *testing.T) {
	m := Message{"/cue/1/name", []any{`a "b"`, int32(3), float32(0.5), true, nil}}
	if got, want := m.String(), `/cue/1/name "a \"b\"" 3 0.5 true nil`; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

// Decode reads untrusted network bytes inside long-lived read loops, so it
// must reject malformed input with an error, never a panic.
func FuzzDecode(f *testing.F) {
	pkt, _ := Encode("/reply/version", `{"status":"ok","data":"5.6.2"}`)
	f.Add(pkt)
	f.Add([]byte("#bundle\x00"))
	f.Add([]byte("/a\x00\x00,ib\x00\x00\x00\x00\x00\x01"))
	f.Fuzz(func(t *testing.T, data []byte) {
		Decode(data)
	})
}
