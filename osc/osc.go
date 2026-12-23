// Package osc implements the subset of OSC 1.0/1.1 needed to talk to QLab:
// message encoding/decoding and SLIP framing for TCP.
package osc

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Impulse is the OSC 1.1 "I" argument (infinitum, or bang). It carries no data.
type Impulse struct{}

// TimeTag is an OSC "t" argument: a 64-bit NTP timestamp.
type TimeTag uint64

// ErrUnknownType is Decode's error for an argument type it can't size. The
// whole message is discarded, as OSC 1.0 asks: skipping just that argument
// would misread every one after it.
var ErrUnknownType = errors.New("osc: unknown argument type")

var (
	errShort = errors.New("osc: truncated packet")
	errNUL   = errors.New("osc: string contains a NUL byte")
)

// bigEndian is OSC's byte order for every number.
var bigEndian = binary.BigEndian

// Encode builds an OSC message. Args and the OSC types they are sent as:
//
//	int32, int        i (an int must fit in 32 bits)
//	float32, float64  f (a float64 is rounded)
//	string            s
//	[]byte            b
//	bool, nil         T or F, N
//	int64             h
//	TimeTag           t
//	Impulse           I
//
// int and float64 are what Go makes of plain literals, so they map to the
// types every OSC receiver understands.
func Encode(address string, args ...any) ([]byte, error) {
	tags, data := ",", []byte(nil)
	for _, arg := range args {
		switch v := arg.(type) {
		case int:
			if int(int32(v)) != v {
				return nil, fmt.Errorf("osc: int %d does not fit in int32", v)
			}
			arg = int32(v)
		case float64:
			if math.IsInf(float64(float32(v)), 0) && !math.IsInf(v, 0) {
				return nil, fmt.Errorf("osc: float64 %g does not fit in float32", v)
			}
			arg = float32(v)
		}

		switch v := arg.(type) {
		case int32:
			tags += "i"
			data = bigEndian.AppendUint32(data, uint32(v))
		case float32:
			tags += "f"
			data = bigEndian.AppendUint32(data, math.Float32bits(v))
		case int64:
			tags += "h"
			data = bigEndian.AppendUint64(data, uint64(v))
		case TimeTag:
			tags += "t"
			data = bigEndian.AppendUint64(data, uint64(v))
		case string:
			if strings.Contains(v, "\x00") {
				return nil, errNUL
			}
			tags += "s"
			data = appendString(data, v)
		case []byte:
			if uint64(len(v)) > math.MaxInt32 {
				return nil, errors.New("osc: blob too large")
			}
			tags += "b"
			data = pad(append(bigEndian.AppendUint32(data, uint32(len(v))), v...))
		case bool:
			if v {
				tags += "T"
			} else {
				tags += "F"
			}
		case nil:
			tags += "N"
		case Impulse:
			tags += "I"
		default:
			return nil, fmt.Errorf("osc: unsupported arg type %T", arg)
		}
	}
	if strings.Contains(address, "\x00") {
		return nil, errNUL
	}
	return append(appendString(appendString(nil, address), tags), data...), nil
}

// appendString ends s with at least one NUL, as OSC wants.
func appendString(b []byte, s string) []byte { return pad(append(append(b, s...), 0)) }

// pad fills b with NULs to a multiple of four bytes.
func pad(b []byte) []byte { return append(b, make([]byte, padding(len(b)))...) }

func padding(n int) int { return (4 - n%4) % 4 }

// Message is a decoded OSC message. Args hold int32, float32, string,
// []byte, bool, nil, int64, float64, TimeTag or Impulse.
type Message struct {
	Address string
	Args    []any
}

// String renders the message the way ParseLine reads it back: strings
// quoted, nil as "nil", everything else as Go prints it. Blobs are shown by
// size only, and don't read back.
func (m Message) String() string {
	var b strings.Builder
	b.WriteString(m.Address)
	for _, a := range m.Args {
		b.WriteByte(' ')
		switch v := a.(type) {
		case string:
			b.WriteString(strconv.Quote(v))
		case []byte:
			fmt.Fprintf(&b, "<blob %d bytes>", len(v))
		case Impulse:
			b.WriteString("<impulse>")
		case nil:
			b.WriteString("nil")
		default:
			fmt.Fprint(&b, v)
		}
	}
	return b.String()
}

// Decode parses a message or bundle, flattening bundles into their messages.
// A bundle element that can't be decoded doesn't take the others with it:
// the rest are returned along with the first error.
func Decode(pkt []byte) ([]Message, error) {
	if bytes.HasPrefix(pkt, []byte("#bundle\x00")) {
		return decodeBundle(pkt)
	}
	r := reader{rest: pkt}
	m := Message{Address: r.string()}
	if r.err != nil {
		return nil, r.err
	}
	if len(r.rest) == 0 { // some senders leave out the type tags
		return []Message{m}, nil
	}
	tags, tagged := strings.CutPrefix(r.string(), ",")
	if r.err != nil || !tagged {
		return []Message{m}, r.err
	}
	for _, tag := range tags {
		m.Args = append(m.Args, r.arg(tag))
		if r.err != nil {
			return nil, fmt.Errorf("%w in %s", r.err, m.Address)
		}
	}
	return []Message{m}, nil
}

func decodeBundle(pkt []byte) (msgs []Message, firstErr error) {
	r := reader{rest: pkt}
	r.take(16) // "#bundle\0" and an 8-byte time tag
	for r.err == nil && len(r.rest) >= 4 {
		elem := r.sized()
		if r.err != nil {
			break
		}
		ms, err := Decode(elem)
		if firstErr == nil {
			firstErr = err
		}
		msgs = append(msgs, ms...)
	}
	return msgs, cmp.Or(r.err, firstErr)
}

// reader takes values off the front of a packet. After a failed read, err is
// set and the values read are meaningless.
type reader struct {
	rest []byte
	err  error
}

func (r *reader) arg(tag rune) any {
	switch tag {
	case 'i':
		return int32(bigEndian.Uint32(r.take(4)))
	case 'f':
		return math.Float32frombits(bigEndian.Uint32(r.take(4)))
	case 'h':
		return int64(bigEndian.Uint64(r.take(8)))
	case 'd':
		return math.Float64frombits(bigEndian.Uint64(r.take(8)))
	case 't':
		return TimeTag(bigEndian.Uint64(r.take(8)))
	case 's', 'S':
		return r.string()
	case 'b':
		blob := r.sized()
		r.take(padding(len(blob)))
		return append([]byte{}, blob...) // copied: callers may reuse the packet's buffer
	case 'I':
		return Impulse{}
	case 'T', 'F':
		return tag == 'T'
	case 'N':
		return nil
	}
	r.err = fmt.Errorf("%w %q", ErrUnknownType, tag)
	return nil
}

// take returns the next n bytes, or fails and returns eight zeros, enough for
// any number.
func (r *reader) take(n int) []byte {
	if r.err != nil || n < 0 || n > len(r.rest) {
		r.err = errShort
		return make([]byte, 8)
	}
	b := r.rest[:n]
	r.rest = r.rest[n:]
	return b
}

// sized reads a block preceded by its 32-bit length.
func (r *reader) sized() []byte { return r.take(int(bigEndian.Uint32(r.take(4)))) }

// string reads up to a NUL, and the padding after it as far as there is any.
func (r *reader) string() string {
	end := bytes.IndexByte(r.rest, 0)
	if end < 0 {
		r.err = errShort
		return ""
	}
	padded := end + 1 + padding(end+1)
	return string(r.take(min(padded, len(r.rest)))[:end])
}
