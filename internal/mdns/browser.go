// Package mdns is a minimal multicast DNS service browser (RFC 6762/6763):
// just enough to keep a live list of instances of a few service types on the
// local link. IPv4 transport only; AAAA records are still collected.
package mdns

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"reflect"
	"sort"
	"strings"
	"sync"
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

// Browse runs until ctx is cancelled, reporting through cfg.OnChange.
func Browse(ctx context.Context, cfg Config) error {
	if len(cfg.Services) == 0 {
		return errors.New("mdns: no services to browse")
	}
	if cfg.Refresh <= 0 {
		cfg.Refresh = 30 * time.Second
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}

	b := &browser{cfg: cfg, c: newCache()}
	for _, s := range cfg.Services {
		b.services = append(b.services, dns.Fqdn(strings.ToLower(s)+".local"))
	}
	if err := b.open(); err != nil {
		return err
	}
	defer b.pc.Close()

	pkts := make(chan packet, 32)
	go b.readLoop(ctx, pkts)

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	start := time.Now()
	nextQuery, backoff := start, time.Second
	var lastResolve time.Time
	var last []Instance

	for {
		now := time.Now()
		if !now.Before(nextQuery) {
			b.query(b.browseQuestions())
			nextQuery = now.Add(backoff)
			// 1s, 2s, 4s, 8s, 16s, then steady refresh (RFC 6762 §5.2).
			if backoff *= 2; backoff > cfg.Refresh {
				backoff = cfg.Refresh
			}
		}
		b.c.expire(now, start, cfg.Refresh)
		if qs := b.c.missing(b.services); len(qs) > 0 && now.Sub(lastResolve) >= time.Second {
			b.query(qs)
			lastResolve = now
		}
		if cur := b.c.snapshot(b.services); !reflect.DeepEqual(cur, last) {
			last = cur
			if cfg.OnChange != nil {
				cfg.OnChange(cur)
			}
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case p := <-pkts:
			b.c.ingest(p.msg, p.ifIndex, b.legacy, b.services, time.Now(), cfg.Refresh)
		case <-tick.C:
		}
	}
}

type packet struct {
	msg     *dns.Msg
	ifIndex int
}

type browser struct {
	cfg      Config
	services []string // lower-case FQDNs: "_qlab._tcp.local."
	c        *cache

	pc     *ipv4.PacketConn
	legacy bool // bound to an ephemeral port: replies are unicast, TTLs capped at 10s
	ifaces []net.Interface
	mu     sync.Mutex // serialises SetMulticastInterface+WriteTo
}

func (b *browser) open() error {
	b.ifaces = multicastIfaces()
	if len(b.ifaces) == 0 {
		return errors.New("mdns: no multicast-capable IPv4 interfaces")
	}
	// Binding the group address (not 0.0.0.0) makes Go set SO_REUSEPORT, so we
	// can share 5353 with the system responder (mDNSResponder on macOS).
	conn, err := net.ListenUDP("udp4", groupAddr)
	if err != nil {
		// RFC 6762 §6.7 "legacy unicast": queries from a non-5353 port get
		// unicast answers. We miss unsolicited announcements, but browsing works.
		b.cfg.Logf("mdns: bind 5353 failed (%v), falling back to legacy unicast", err)
		if conn, err = net.ListenUDP("udp4", &net.UDPAddr{}); err != nil {
			return fmt.Errorf("mdns: listen: %w", err)
		}
		b.legacy = true
	}
	b.pc = ipv4.NewPacketConn(conn)
	b.pc.SetControlMessage(ipv4.FlagInterface, true)
	b.pc.SetMulticastLoopback(true)
	b.pc.SetMulticastTTL(255)
	if !b.legacy {
		for i := range b.ifaces {
			if err := b.pc.JoinGroup(&b.ifaces[i], &net.UDPAddr{IP: group}); err != nil {
				b.cfg.Logf("mdns: join %s: %v", b.ifaces[i].Name, err)
			}
		}
	}
	return nil
}

func multicastIfaces() []net.Interface {
	all, _ := net.Interfaces()
	var out []net.Interface
	for _, ifi := range all {
		if ifi.Flags&net.FlagUp == 0 || ifi.Flags&net.FlagMulticast == 0 {
			continue
		}
		// Skip interfaces without IPv4 (awdl0, llw0, most utun).
		addrs, _ := ifi.Addrs()
		for _, a := range addrs {
			if n, ok := a.(*net.IPNet); ok && n.IP.To4() != nil {
				out = append(out, ifi)
				break
			}
		}
	}
	return out
}

func (b *browser) readLoop(ctx context.Context, out chan<- packet) {
	buf := make([]byte, 9000)
	for {
		n, cm, _, err := b.pc.ReadFrom(buf)
		if err != nil {
			return // socket closed by Browse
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

func (b *browser) browseQuestions() []dns.Question {
	qs := make([]dns.Question, len(b.services))
	for i, s := range b.services {
		qs[i] = dns.Question{Name: s, Qtype: dns.TypePTR, Qclass: dns.ClassINET}
	}
	return qs
}

func (b *browser) query(qs []dns.Question) {
	m := new(dns.Msg)
	m.Question = qs
	if b.legacy {
		m.Id = dns.Id() // legacy unicast replies echo the ID
	}
	pkt, err := m.Pack()
	if err != nil {
		b.cfg.Logf("mdns: pack: %v", err)
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := range b.ifaces {
		if err := b.pc.SetMulticastInterface(&b.ifaces[i]); err != nil {
			continue
		}
		if _, err := b.pc.WriteTo(pkt, nil, groupAddr); err != nil {
			b.cfg.Logf("mdns: send on %s: %v", b.ifaces[i].Name, err)
		}
	}
}

// cache holds the four record kinds browsing needs, keyed by lower-case
// escaped FQDN. Address records are kept per interface because the
// cache-flush bit is scoped to the interface it arrived on: QLab answers with
// 127.0.0.1 on lo0 and its LAN address on en0, and a shared set would flap.
type cache struct {
	ptr  map[string]map[string]ptrRec // service -> instance key -> rec
	srv  map[string]srvRec            // instance key -> rec
	txt  map[string]txtRec            // instance key -> rec
	addr map[addrKey]map[netip.Addr]time.Time
}

type ptrRec struct {
	name     string // escaped instance FQDN, original case
	exp      time.Time
	lastSeen time.Time
}

type srvRec struct {
	target string // lower-case key into addr
	host   string // as announced, for display
	port   int
	exp    time.Time
}

type txtRec struct {
	text map[string][]byte
	exp  time.Time
}

type addrKey struct {
	ifIndex int
	host    string
}

func newCache() *cache {
	return &cache{
		ptr:  map[string]map[string]ptrRec{},
		srv:  map[string]srvRec{},
		txt:  map[string]txtRec{},
		addr: map[addrKey]map[netip.Addr]time.Time{},
	}
}

const cacheFlush = 1 << 15

func (c *cache) ingest(m *dns.Msg, ifIndex int, legacy bool, services []string, now time.Time, refresh time.Duration) {
	rrs := append(append(append([]dns.RR{}, m.Answer...), m.Ns...), m.Extra...)
	expiry := func(h *dns.RR_Header) time.Time {
		ttl := time.Duration(h.Ttl) * time.Second
		if legacy && ttl < 3*refresh {
			ttl = 3 * refresh // unicast answers cap TTLs at 10s; outlive our requery
		}
		return now.Add(ttl)
	}

	// Pass 1: service records, so pass 2 knows which hostnames matter.
	for _, rr := range rrs {
		h := rr.Header()
		key := strings.ToLower(h.Name)
		switch r := rr.(type) {
		case *dns.PTR:
			if !contains(services, key) {
				continue
			}
			inst := strings.ToLower(r.Ptr)
			if h.Ttl == 0 { // goodbye
				delete(c.ptr[key], inst)
				continue
			}
			if c.ptr[key] == nil {
				c.ptr[key] = map[string]ptrRec{}
			}
			c.ptr[key][inst] = ptrRec{name: r.Ptr, exp: expiry(h), lastSeen: now}
		case *dns.SRV:
			if serviceOf(key, services) == "" {
				continue
			}
			if h.Ttl == 0 {
				delete(c.srv, key)
				continue
			}
			c.srv[key] = srvRec{target: strings.ToLower(r.Target), host: r.Target, port: int(r.Port), exp: expiry(h)}
		case *dns.TXT:
			if serviceOf(key, services) == "" {
				continue
			}
			if h.Ttl == 0 {
				delete(c.txt, key)
				continue
			}
			c.txt[key] = txtRec{text: parseTXT(r.Txt), exp: expiry(h)}
		}
	}

	targets := map[string]bool{}
	for _, s := range c.srv {
		targets[s.target] = true
	}
	flushed := map[addrKey]bool{}
	for _, rr := range rrs {
		h := rr.Header()
		var ip netip.Addr
		switch r := rr.(type) {
		case *dns.A:
			ip, _ = netip.AddrFromSlice(r.A.To4())
		case *dns.AAAA:
			ip, _ = netip.AddrFromSlice(r.AAAA)
			if ip.IsLinkLocalUnicast() {
				if ifi, err := net.InterfaceByIndex(ifIndex); err == nil {
					ip = ip.WithZone(ifi.Name)
				}
			}
		default:
			continue
		}
		host := strings.ToLower(h.Name)
		if !ip.IsValid() || !targets[host] {
			continue
		}
		k := addrKey{ifIndex, host}
		if h.Class&cacheFlush != 0 && !flushed[k] {
			// RFC 6762 §10.2: flush same-name records older than one second.
			for a, added := range c.addr[k] {
				if now.Sub(added) > time.Second {
					delete(c.addr[k], a)
				}
			}
			flushed[k] = true
		}
		if h.Ttl == 0 {
			delete(c.addr[k], ip)
			continue
		}
		if c.addr[k] == nil {
			c.addr[k] = map[netip.Addr]time.Time{}
		}
		// Address TTLs (typically 2 minutes for SRV-linked hosts) are refreshed
		// with every answer; expiry is tracked on the SRV, not per address.
		c.addr[k][ip] = now
	}
}

func (c *cache) expire(now, start time.Time, refresh time.Duration) {
	poof := 3 * refresh
	for svc, insts := range c.ptr {
		for k, p := range insts {
			// Only apply the missed-refresh rule once we have been running
			// long enough to have sent those refreshes.
			if now.After(p.exp) || (now.Sub(start) > poof && now.Sub(p.lastSeen) > poof) {
				delete(insts, k)
			}
		}
		if len(insts) == 0 {
			delete(c.ptr, svc)
		}
	}
	for k, s := range c.srv {
		if now.After(s.exp) {
			delete(c.srv, k)
		}
	}
	for k, t := range c.txt {
		if now.After(t.exp) {
			delete(c.txt, k)
		}
	}
	// Drop addresses of hosts no SRV points at any more.
	live := map[string]bool{}
	for _, s := range c.srv {
		live[s.target] = true
	}
	for k := range c.addr {
		if !live[k.host] {
			delete(c.addr, k)
		}
	}
}

// missing returns questions for instances that are announced but not yet
// resolvable: no SRV, or an SRV whose host has no addresses.
func (c *cache) missing(services []string) []dns.Question {
	var qs []dns.Question
	for _, svc := range services {
		for k, p := range c.ptr[svc] {
			s, ok := c.srv[k]
			if !ok {
				qs = append(qs,
					dns.Question{Name: p.name, Qtype: dns.TypeSRV, Qclass: dns.ClassINET},
					dns.Question{Name: p.name, Qtype: dns.TypeTXT, Qclass: dns.ClassINET})
				continue
			}
			if len(c.hostAddrs(s.target)) == 0 {
				qs = append(qs, dns.Question{Name: s.target, Qtype: dns.TypeA, Qclass: dns.ClassINET})
			}
		}
	}
	return qs
}

func (c *cache) hostAddrs(host string) []netip.Addr {
	seen := map[netip.Addr]bool{}
	var out []netip.Addr
	for k, set := range c.addr {
		if k.host != host {
			continue
		}
		for a := range set {
			if !seen[a] {
				seen[a] = true
				out = append(out, a)
			}
		}
	}
	SortAddrs(out)
	return out
}

// SortAddrs orders addresses by preference: LAN IPv4 first, then IPv6,
// link-local, and loopback last.
func SortAddrs(a []netip.Addr) {
	sort.Slice(a, func(i, j int) bool {
		ri, rj := addrRank(a[i]), addrRank(a[j])
		if ri != rj {
			return ri < rj
		}
		return a[i].Less(a[j])
	})
}

func addrRank(a netip.Addr) int {
	switch {
	case a.IsLoopback():
		return 3
	case a.Is4():
		return 0
	case a.IsLinkLocalUnicast():
		return 2
	default:
		return 1
	}
}

func (c *cache) snapshot(services []string) []Instance {
	var out []Instance
	for _, svc := range services {
		svcLabel := strings.TrimSuffix(svc, ".local.")
		for k, p := range c.ptr[svc] {
			s, ok := c.srv[k]
			if !ok {
				continue
			}
			addrs := c.hostAddrs(s.target)
			if len(addrs) == 0 {
				continue
			}
			inst := Instance{
				Name:    unescape(p.name[:len(p.name)-len(svc)-1]),
				Service: svcLabel,
				Host:    s.host,
				Port:    s.port,
				Addrs:   addrs,
				Text:    c.txt[k].text,
			}
			out = append(out, inst)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].Service < out[j].Service
	})
	return out
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// serviceOf returns the watched service an instance FQDN belongs to, or "".
func serviceOf(inst string, services []string) string {
	for _, s := range services {
		if strings.HasSuffix(inst, "."+s) {
			return s
		}
	}
	return ""
}

// parseTXT splits key=value strings. miekg/dns presents TXT strings in
// presentation format, so non-printable bytes arrive as \DDD escapes.
func parseTXT(txt []string) map[string][]byte {
	out := map[string][]byte{}
	for _, t := range txt {
		raw := unescape(t)
		k, v, _ := strings.Cut(raw, "=")
		if k == "" {
			continue
		}
		k = strings.ToLower(k)
		if _, dup := out[k]; !dup { // RFC 6763 §6.4: first occurrence wins
			out[k] = []byte(v)
		}
	}
	return out
}

// unescape reverses DNS presentation-format escaping (\DDD and \c).
func unescape(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != '\\' || i+1 >= len(s) {
			b.WriteByte(c)
			continue
		}
		if i+3 < len(s) && isDigit(s[i+1]) && isDigit(s[i+2]) && isDigit(s[i+3]) {
			b.WriteByte(byte(int(s[i+1]-'0')*100 + int(s[i+2]-'0')*10 + int(s[i+3]-'0')))
			i += 3
			continue
		}
		i++
		b.WriteByte(s[i])
	}
	return b.String()
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }
