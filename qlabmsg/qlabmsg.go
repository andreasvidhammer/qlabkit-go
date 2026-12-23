// Package qlabmsg reads the payload of QLab's OSC messages: the JSON
// envelope of every /reply. It works on plain osc.Message values, wherever
// they came from (qlab.Session.Request, OnMessage, Trace, or any socket),
// and does not depend on package qlab.
package qlabmsg

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/andreasvidhammer/qlabkit-go/osc"
)

var (
	ErrNotReply = errors.New("qlabmsg: not a QLab reply")
	ErrDenied   = errors.New("qlabmsg: denied")
	ErrFailed   = errors.New("qlabmsg: error")
)

// Reply is the JSON body QLab sends as the one string argument of
// /reply/{address}.
type Reply struct {
	Address     string          `json:"address"`
	Status      string          `json:"status"` // "ok", "error" or "denied"
	WorkspaceID string          `json:"workspace_id,omitempty"`
	Data        json.RawMessage `json:"data,omitempty"`
}

// ParseReply reads m as a QLab reply.
func ParseReply(m osc.Message) (Reply, error) {
	var r Reply
	s, ok := jsonArg(m)
	if !ok || !strings.HasPrefix(m.Address, "/reply/") {
		return r, fmt.Errorf("%w: %s", ErrNotReply, m.Address)
	}
	if err := json.Unmarshal([]byte(s), &r); err != nil {
		return r, fmt.Errorf("%w: %s: %v", ErrNotReply, m.Address, err)
	}
	return r, nil
}

// Err turns the status into an error: nil for "ok", else ErrDenied or
// ErrFailed.
func (r Reply) Err() error {
	switch r.Status {
	case "ok":
		return nil
	case "denied":
		return fmt.Errorf("%w: %s", ErrDenied, r.Address)
	default:
		return fmt.Errorf("%w: %s: %s %s", ErrFailed, r.Address, r.Status, r.Data)
	}
}

// Decode unmarshals the reply's data into v.
func (r Reply) Decode(v any) error { return json.Unmarshal(r.Data, v) }

// Pretty returns m's JSON argument indented for display, if it has exactly
// one string argument holding a JSON object or array.
func Pretty(m osc.Message) (string, bool) {
	s, ok := jsonArg(m)
	if !ok {
		return "", false
	}
	var b bytes.Buffer
	if json.Indent(&b, []byte(s), "", "  ") != nil {
		return "", false
	}
	return b.String(), true
}

func jsonArg(m osc.Message) (string, bool) {
	if len(m.Args) != 1 {
		return "", false
	}
	s, ok := m.Args[0].(string)
	t := strings.TrimSpace(s)
	return s, ok && (strings.HasPrefix(t, "{") || strings.HasPrefix(t, "["))
}
