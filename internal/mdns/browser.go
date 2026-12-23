// Package mdns is a minimal multicast DNS service browser (RFC 6762/6763):
// just enough to keep a live list of instances of a few service types on the
// local link. IPv4 transport only; AAAA records are still collected.
package mdns

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/miekg/dns"
	"golang.org/x/net/ipv4"
)

// Instance is one resolved service instance.
type Instance struct {
	Name    string            // instance label, unescaped: "Studio Mac (2)"
	Service string            // "_qlab._tcp"
	Host    string            // SRV target: "Studio-Mac.local."
	Port    int               // SRV port
	Addrs   []netip.Addr      // LAN IPv4 first, then IPv6, loopback last
	Text    map[string][]byte // TXT values as raw bytes (they may be binary)
}

// Config selects what to browse and how to report it.
type Config struct {
	// Services to watch, e.g. "_qlab._tcp". The domain is always "local.".
	Services []string
	// Refresh is the steady-state requery interval (default 30s). An instance
	// that misses three consecutive refreshes is dropped (RFC 6762 §10.5
	// "passive observation of failures", simplified) instead of waiting out
	// its PTR TTL, which is typically 75 minutes.
	Refresh time.Duration
	// OnChange receives the complete, sorted instance list whenever it
	// changes. Called from the browser goroutine; must not block for long.
	OnChange func([]Instance)
	// Logf, if set, receives debug output.
	Logf func(format string, args ...any)
}

var (
	group     = net.IPv4(224, 0, 0, 251)
	groupAddr = &net.UDPAddr{IP: group, Port: 5353}
)

// Browse runs until ctx is cancelled, reporting through cfg.OnChange. It keeps
// up with interfaces that come and go, including starting with none, and
// replaces its socket if that fails.
func Browse(ctx context.Context, cfg Config) error {
	if len(cfg.Services) == 0 {
		return errors.New("mdns: no services to browse")
	}
	return newBrowser(cfg).run(ctx)
}

type browser struct {
	Config
	cache  *cache
	ifaces []iface

	pc     *ipv4.PacketConn // nil while waiting to reopen
	legacy bool             // bound to an ephemeral port: replies are unicast, TTLs capped at 10s
	pkts   chan packet
	dead   chan error // why pc failed

	nextBrowse time.Time     // when to ask for all instances again,
	backoff    time.Duration // and how long to wait after that

	// Replaced by tests.
	listIfaces func() ([]iface, error)
	listen     func(logf func(string, ...any)) (conn *net.UDPConn, legacy bool, err error)
	send       func(ifi *net.Interface, pkt []byte) error
}

type packet struct {
	msg     *dns.Msg
	ifIndex int
}

// iface is a network interface to browse on, and its IPv4 addresses.
type iface struct {
	net.Interface
	addrs string
}

// in reports whether list has i with the same addresses: other addresses mean
// another network.
func (i iface) in(list []iface) bool {
	return slices.ContainsFunc(list, func(o iface) bool { return o.Index == i.Index && o.addrs == i.addrs })
}

func newBrowser(cfg Config) *browser {
	cfg.Refresh = cmp.Or(max(cfg.Refresh, 0), 30*time.Second)
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	if cfg.OnChange == nil {
		cfg.OnChange = func([]Instance) {}
	}
	var services []string
	for _, s := range cfg.Services {
		services = append(services, dns.Fqdn(strings.ToLower(s)+".local"))
	}
	b := &browser{
		Config: cfg, cache: newCache(services, cfg.Refresh), pkts: make(chan packet, 32),
		listIfaces: multicastIfaces, listen: listen,
	}
	b.send = b.multicast
	return b
}

func (b *browser) run(ctx context.Context) error {
	if err := b.open(ctx); err != nil {
		return err
	}
	defer func() {
		if b.pc != nil {
			b.pc.Close()
		}
	}()
	b.maintain(ctx, time.Now())

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var last []Instance
	var lastResolve time.Time
	for {
		// Whatever happened, derive the list anew and compare.
		now := time.Now()
		b.cache.expire(now)
		found, missing := b.cache.resolve()
		if !reflect.DeepEqual(found, last) {
			last = found
			b.OnChange(found)
		}
		if len(missing) > 0 && now.Sub(lastResolve) >= time.Second {
			lastResolve = now
			b.query(missing)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case p := <-b.pkts:
			b.cache.ingest(p.msg, p.ifIndex, b.legacy, time.Now())
		case err := <-b.dead:
			b.Logf("mdns: socket failed, reopening: %v", err)
			b.pc.Close()
			b.pc = nil
		case now := <-tick.C:
			b.maintain(ctx, now)
		}
	}
}

// maintain does the regular work: replacing a failed socket, following the
// network interfaces, and asking for all instances when it's time.
func (b *browser) maintain(ctx context.Context, now time.Time) {
	if b.pc == nil {
		if err := b.open(ctx); err != nil {
			b.Logf("mdns: reopen: %v", err)
			return
		}
	}
	if b.updateIfaces() { // somewhere new to look: start over
		b.nextBrowse = now
		b.backoff = time.Second
	}
	if now.Before(b.nextBrowse) {
		return
	}
	var questions []dns.Question
	for _, s := range b.cache.services {
		questions = append(questions, question(s, dns.TypePTR))
	}
	b.query(questions)
	// 1s, 2s, 4s, 8s, 16s, then steady refresh (RFC 6762 §5.2).
	b.nextBrowse = now.Add(b.backoff)
	b.backoff = min(2*b.backoff, b.Refresh)
}

// open starts receiving on a new socket, and has every interface joined and
// queried again.
func (b *browser) open(ctx context.Context) error {
	conn, legacy, err := b.listen(b.Logf)
	if err != nil {
		return err
	}
	b.legacy = legacy
	b.pc = ipv4.NewPacketConn(conn)
	b.pc.SetControlMessage(ipv4.FlagInterface, true)
	b.pc.SetMulticastLoopback(true)
	b.pc.SetMulticastTTL(255)
	b.nextBrowse, b.backoff = time.Time{}, time.Second
	b.dead = make(chan error, 1)
	go readLoop(ctx, b.pc, b.pkts, b.dead)
	return nil
}

func listen(logf func(string, ...any)) (*net.UDPConn, bool, error) {
	// Binding the group address (not 0.0.0.0) makes Go set SO_REUSEPORT, so we
	// can share 5353 with the system responder (mDNSResponder on macOS).
	conn, err := net.ListenUDP("udp4", groupAddr)
	if err == nil {
		return conn, false, nil
	}
	// RFC 6762 §6.7 "legacy unicast": queries from a non-5353 port get
	// unicast answers. We miss unsolicited announcements, but browsing works.
	logf("mdns: bind 5353 failed (%v), falling back to legacy unicast", err)
	if conn, err = net.ListenUDP("udp4", &net.UDPAddr{}); err != nil {
		return nil, false, fmt.Errorf("mdns: listen: %w", err)
	}
	return conn, true, nil
}

// updateIfaces lists the interfaces again, joins the multicast group on them,
// and forgets addresses learnt on those that are gone or have moved to another
// network. It reports whether there is a new network to query.
func (b *browser) updateIfaces() (fresh bool) {
	cur, err := b.listIfaces()
	if err != nil {
		b.Logf("mdns: list interfaces: %v", err)
		return false
	}
	for _, old := range b.ifaces {
		if !old.in(cur) {
			b.Logf("mdns: %s (%s) is gone", old.Name, old.addrs)
			b.cache.dropIface(old.Index)
			if !b.legacy {
				b.pc.LeaveGroup(&old.Interface, &net.UDPAddr{IP: group}) // fails if it no longer exists
			}
		}
	}
	for _, ifi := range cur {
		known := ifi.in(b.ifaces)
		if !known {
			b.Logf("mdns: browsing on %s (%s)", ifi.Name, ifi.addrs)
			fresh = true
		}
		// Joined every time: the system may drop a membership when an interface
		// goes down and up between two checks. Already being a member is an
		// error, and fine.
		if !b.legacy {
			err := b.pc.JoinGroup(&ifi.Interface, &net.UDPAddr{IP: group})
			if err != nil && !known && !errors.Is(err, syscall.EADDRINUSE) {
				b.Logf("mdns: join %s: %v", ifi.Name, err)
			}
		}
	}
	b.ifaces = cur
	return fresh
}

// multicastIfaces lists the interfaces worth browsing. Having none is not an
// error: one may come up later.
func multicastIfaces() ([]iface, error) {
	all, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	var out []iface
	for _, ifi := range all {
		if ifi.Flags&net.FlagUp == 0 || ifi.Flags&net.FlagMulticast == 0 {
			continue
		}
		// Skip interfaces without IPv4 (awdl0, llw0, most utun).
		addrs, _ := ifi.Addrs()
		var v4 []string
		for _, a := range addrs {
			if n, ok := a.(*net.IPNet); ok && n.IP.To4() != nil {
				v4 = append(v4, n.String())
			}
		}
		if len(v4) > 0 {
			slices.Sort(v4)
			out = append(out, iface{ifi, strings.Join(v4, " ")})
		}
	}
	return out, nil
}

func readLoop(ctx context.Context, pc *ipv4.PacketConn, out chan<- packet, dead chan<- error) {
	buf := make([]byte, 9000)
	for {
		n, cm, _, err := pc.ReadFrom(buf)
		if err != nil {
			dead <- err // buffered; nobody reads it once Browse has returned
			return
		}
		m := new(dns.Msg)
		if m.Unpack(buf[:n]) != nil || !m.Response {
			continue // other queriers' known-answer lists are not answers
		}
		p := packet{msg: m}
		if cm != nil {
			p.ifIndex = cm.IfIndex
		}
		select {
		case out <- p:
		case <-ctx.Done():
			return
		}
	}
}

func (b *browser) query(questions []dns.Question) {
	if b.pc == nil {
		return
	}
	m := dns.Msg{Question: questions}
	if b.legacy {
		m.Id = dns.Id() // legacy unicast replies echo the ID
	}
	pkt, err := m.Pack()
	if err != nil {
		b.Logf("mdns: pack: %v", err)
		return
	}
	for _, ifi := range b.ifaces {
		if err := b.send(&ifi.Interface, pkt); err != nil {
			b.Logf("mdns: send on %s: %v", ifi.Name, err)
		}
	}
}

func (b *browser) multicast(ifi *net.Interface, pkt []byte) error {
	if err := b.pc.SetMulticastInterface(ifi); err != nil {
		return err
	}
	_, err := b.pc.WriteTo(pkt, nil, groupAddr)
	return err
}
