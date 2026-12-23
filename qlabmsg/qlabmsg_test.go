package qlabmsg

import (
	"errors"
	"testing"

	"github.com/andreasvidhammer/qlabkit-go/osc"
)

func TestParseReply(t *testing.T) {
	m := osc.Message{Address: "/reply/version", Args: []any{`{"address":"/version","status":"ok","data":"5.6.2"}`}}
	r, err := ParseReply(m)
	if err != nil || r.Err() != nil {
		t.Fatalf("%+v %v", r, err)
	}
	var v string
	if err := r.Decode(&v); err != nil || v != "5.6.2" {
		t.Fatalf("data %q %v", v, err)
	}

	m.Args[0] = `{"address":"/cue/1/name","status":"denied"}`
	if r, _ := ParseReply(m); !errors.Is(r.Err(), ErrDenied) {
		t.Fatalf("denied: %v", r.Err())
	}

	for _, m := range []osc.Message{
		{Address: "/update/workspace/WS1", Args: []any{`{}`}},
		{Address: "/reply/version", Args: []any{"plain"}},
		{Address: "/reply/version"},
	} {
		if _, err := ParseReply(m); !errors.Is(err, ErrNotReply) {
			t.Errorf("%s: %v", m, err)
		}
	}
}

func TestPretty(t *testing.T) {
	got, ok := Pretty(osc.Message{Address: "/reply/x", Args: []any{`{"a":1}`}})
	if !ok || got != "{\n  \"a\": 1\n}" {
		t.Fatalf("%q %v", got, ok)
	}
	if _, ok := Pretty(osc.Message{Address: "/x", Args: []any{"hello"}}); ok {
		t.Fatal("plain string pretty-printed")
	}
}
