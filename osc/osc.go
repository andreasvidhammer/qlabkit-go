// Package osc implements the subset of OSC 1.0/1.1 needed to talk to QLab:
// message encoding/decoding and SLIP framing for TCP.
package osc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Encode builds an OSC message. Each arg is int32, float32, string, bool or nil.
func Encode(address string, args ...any) ([]byte, error) {
	var b bytes.Buffer
	tags := ","
	var body bytes.Buffer
	for _, a := range args {
		switch v := a.(type) {
		case int32:
			tags += "i"
			binary.Write(&body, binary.BigEndian, v)
		case float32:
			tags += "f"
			binary.Write(&body, binary.BigEndian, math.Float32bits(v))
		case string:
			tags += "s"
			writeString(&body, v)
		case bool:
			if v {
				tags += "T"
			} else {
				tags += "F"
			}
		case nil:
			tags += "N"
		default:
			return nil, fmt.Errorf("osc: unsupported arg type %T", a)
		}
	}
	writeString(&b, address)
	writeString(&b, tags)
	b.Write(body.Bytes())
	return b.Bytes(), nil
}

func writeString(b *bytes.Buffer, s string) {
	b.WriteString(s)
	for pad := 4 - len(s)%4; pad > 0; pad-- {
		b.WriteByte(0)
	}
}

var errShort = errors.New("osc: truncated packet")

// Message is a decoded OSC message.
type Message struct {
	Address string
	Args    []any
}

// String renders the message the way ParseLine reads it back: strings
// quoted, nil as "nil", everything else as Go prints it.
func (m Message) String() string {
	var b strings.Builder
	b.WriteString(m.Address)
	for _, a := range m.Args {
		b.WriteByte(' ')
		switch v := a.(type) {
		case string:
			b.WriteString(strconv.Quote(v))
		case nil:
			b.WriteString("nil")
		default:
			fmt.Fprint(&b, v)
		}
	}
	return b.String()
}

// Decode parses a message or bundle, flattening bundles into their messages.
func Decode(pkt []byte) ([]Message, error) {
	if bytes.HasPrefix(pkt, []byte("#bundle\x00")) {
		if len(pkt) < 16 { // "#bundle\0" + 8-byte time tag
			return nil, errShort
		}
		var out []Message
		p := pkt[16:]
		for len(p) >= 4 {
			n := int(binary.BigEndian.Uint32(p))
			if len(p) < 4+n {
				return out, errShort
			}
			ms, err := Decode(p[4 : 4+n])
			if err != nil {
				return out, err
			}
			out = append(out, ms...)
			p = p[4+n:]
		}
		return out, nil
	}
	addr, p, err := readString(pkt)
	if err != nil {
		return nil, err
	}
	m := Message{Address: addr}
	if len(p) == 0 {
		return []Message{m}, nil
	}
	tags, p, err := readString(p)
	if err != nil || !strings.HasPrefix(tags, ",") {
		return []Message{m}, err
	}
	for _, t := range tags[1:] {
		switch t {
		case 'i':
			if len(p) < 4 {
				return nil, errShort
			}
			m.Args = append(m.Args, int32(binary.BigEndian.Uint32(p)))
			p = p[4:]
		case 'f':
			if len(p) < 4 {
				return nil, errShort
			}
			m.Args = append(m.Args, math.Float32frombits(binary.BigEndian.Uint32(p)))
			p = p[4:]
		case 'h':
			if len(p) < 8 {
				return nil, errShort
			}
			m.Args = append(m.Args, int64(binary.BigEndian.Uint64(p)))
			p = p[8:]
		case 'd':
			if len(p) < 8 {
				return nil, errShort
			}
			m.Args = append(m.Args, math.Float64frombits(binary.BigEndian.Uint64(p)))
			p = p[8:]
		case 's', 'S':
			var s string
			if s, p, err = readString(p); err != nil {
				return nil, err
			}
			m.Args = append(m.Args, s)
		case 'b':
			if len(p) < 4 {
				return nil, errShort
			}
			n := int(binary.BigEndian.Uint32(p))
			padded := 4 + (n+3)/4*4
			if len(p) < padded {
				return nil, errShort
			}
			m.Args = append(m.Args, fmt.Sprintf("<blob %d bytes>", n))
			p = p[padded:]
		case 'T':
			m.Args = append(m.Args, true)
		case 'F':
			m.Args = append(m.Args, false)
		case 'N':
			m.Args = append(m.Args, nil)
		}
	}
	return []Message{m}, nil
}

func readString(p []byte) (string, []byte, error) {
	end := bytes.IndexByte(p, 0)
	if end < 0 {
		return "", nil, errShort
	}
	next := (end + 4) / 4 * 4
	if next > len(p) {
		next = len(p)
	}
	return string(p[:end]), p[next:], nil
}

// ParseLine turns console input like `/cue/1/name "My Cue" 3 0.5` into an
// address and typed args. Bare numbers become int32/float32, true/false become
// T/F, and everything else (or anything quoted) is a string.
func ParseLine(line string) (string, []any, error) {
	toks, quoted, err := tokenize(line)
	if err != nil {
		return "", nil, err
	}
	if len(toks) == 0 {
		return "", nil, errors.New("empty command")
	}
	if !strings.HasPrefix(toks[0], "/") {
		return "", nil, errors.New("address must start with /")
	}
	var args []any
	for i, t := range toks[1:] {
		if quoted[i+1] {
			args = append(args, t)
			continue
		}
		if n, err := strconv.ParseInt(t, 10, 32); err == nil {
			args = append(args, int32(n))
		} else if f, err := strconv.ParseFloat(t, 32); err == nil {
			args = append(args, float32(f))
		} else if t == "true" || t == "false" {
			args = append(args, t == "true")
		} else {
			args = append(args, t)
		}
	}
	return toks[0], args, nil
}

func tokenize(s string) ([]string, []bool, error) {
	var toks []string
	var quoted []bool
	var cur strings.Builder
	inTok, inQuote, wasQuoted := false, false, false
	flush := func() {
		if inTok {
			toks = append(toks, cur.String())
			quoted = append(quoted, wasQuoted)
		}
		cur.Reset()
		inTok, wasQuoted = false, false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case inQuote && c == '\\' && i+1 < len(s):
			i++
			cur.WriteByte(s[i])
		case c == '"':
			inQuote = !inQuote
			inTok, wasQuoted = true, true
		case !inQuote && (c == ' ' || c == '\t'):
			flush()
		default:
			inTok = true
			cur.WriteByte(c)
		}
	}
	if inQuote {
		return nil, nil, errors.New("unterminated quote")
	}
	flush()
	return toks, quoted, nil
}

// SLIP framing (RFC 1055, double-ended) as used by OSC 1.1 over TCP.
const (
	slipEnd    = 0xC0
	slipEsc    = 0xDB
	slipEscEnd = 0xDC
	slipEscEsc = 0xDD
)

// SlipEncode frames a packet for a TCP stream.
func SlipEncode(pkt []byte) []byte {
	out := []byte{slipEnd}
	for _, c := range pkt {
		switch c {
		case slipEnd:
			out = append(out, slipEsc, slipEscEnd)
		case slipEsc:
			out = append(out, slipEsc, slipEscEsc)
		default:
			out = append(out, c)
		}
	}
	return append(out, slipEnd)
}

// SlipDecoder accumulates stream bytes and yields complete packets.
type SlipDecoder struct {
	buf []byte
	esc bool
}

// Feed consumes bytes and returns any packets completed by them.
func (d *SlipDecoder) Feed(data []byte) [][]byte {
	var pkts [][]byte
	for _, c := range data {
		switch {
		case d.esc:
			d.esc = false
			switch c {
			case slipEscEnd:
				d.buf = append(d.buf, slipEnd)
			case slipEscEsc:
				d.buf = append(d.buf, slipEsc)
			}
		case c == slipEsc:
			d.esc = true
		case c == slipEnd:
			if len(d.buf) > 0 {
				pkts = append(pkts, d.buf)
				d.buf = nil
			}
		default:
			d.buf = append(d.buf, c)
		}
	}
	return pkts
}
