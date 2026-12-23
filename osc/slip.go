package osc

import (
	"bytes"
	"slices"
)

// SLIP framing (RFC 1055, double-ended) as used by OSC 1.1 over TCP.
const (
	slipEnd    = 0xC0
	slipEsc    = 0xDB
	slipEscEnd = 0xDC
	slipEscEsc = 0xDD
)

// SlipEncode frames a packet for a TCP stream.
func SlipEncode(pkt []byte) []byte {
	pkt = bytes.ReplaceAll(pkt, []byte{slipEsc}, []byte{slipEsc, slipEscEsc})
	pkt = bytes.ReplaceAll(pkt, []byte{slipEnd}, []byte{slipEsc, slipEscEnd})
	return slices.Concat([]byte{slipEnd}, pkt, []byte{slipEnd})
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
