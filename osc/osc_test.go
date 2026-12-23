package osc

import (
	"encoding/binary"
	"errors"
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

// Plain Go literals are int and float64; they go out as i and f.
func TestEncodeLiterals(t *testing.T) {
	pkt, err := Encode("/x", 5, 0.5)
	if err != nil {
		t.Fatal(err)
	}
	ms, err := Decode(pkt)
	if err != nil {
		t.Fatal(err)
	}
	if want := []any{int32(5), float32(0.5)}; !reflect.DeepEqual(ms[0].Args, want) {
		t.Fatalf("got %#v", ms[0].Args)
	}
	for _, bad := range []any{1 << 40, 1e300, "a\x00b", struct{}{}} {
		if _, err := Encode("/x", bad); err == nil {
			t.Errorf("Encode(%#v) succeeded", bad)
		}
	}
}

// Every argument type survives, with a string after it to show that its
// size was read correctly.
func TestRoundTripAllTypes(t *testing.T) {
	for _, a := range []any{
		[]byte{}, []byte{1}, []byte{1, 2, 3, 4}, []byte{1, 2, 3, 4, 5},
		int64(1 << 40), TimeTag(1), Impulse{}, nil, false,
	} {
		pkt, err := Encode("/x", a, "after")
		if err != nil {
			t.Fatal(err)
		}
		if len(pkt)%4 != 0 {
			t.Errorf("%#v: packet of %d bytes is not 4-aligned", a, len(pkt))
		}
		ms, err := Decode(pkt)
		if err != nil {
			t.Fatalf("%#v: %v", a, err)
		}
		if want := []any{a, "after"}; !reflect.DeepEqual(ms[0].Args, want) {
			t.Errorf("got %#v, want %#v", ms[0].Args, want)
		}
	}
}

func TestDecodedBlobIsACopy(t *testing.T) {
	pkt, _ := Encode("/x", []byte{1, 2, 3, 4})
	ms, _ := Decode(pkt)
	clear(pkt) // as when a read loop reuses its buffer
	if !reflect.DeepEqual(ms[0].Args[0], []byte{1, 2, 3, 4}) {
		t.Fatalf("got %v", ms[0].Args[0])
	}
}

func TestUnknownTypeDiscardsOnlyThatMessage(t *testing.T) {
	bad := []byte("/bad\x00\x00\x00\x00,ri\x00\x01\x02\x03\x04\x00\x00\x00\x05")
	if ms, err := Decode(bad); !errors.Is(err, ErrUnknownType) || len(ms) != 0 {
		t.Fatalf("got %v, %v", ms, err)
	}
	good, _ := Encode("/good", 1)
	bundle := []byte("#bundle\x00\x00\x00\x00\x00\x00\x00\x00\x01")
	for _, m := range [][]byte{bad, good} {
		bundle = append(binary.BigEndian.AppendUint32(bundle, uint32(len(m))), m...)
	}
	ms, err := Decode(bundle)
	if !errors.Is(err, ErrUnknownType) || len(ms) != 1 || ms[0].Address != "/good" {
		t.Fatalf("got %v, %v", ms, err)
	}
}
