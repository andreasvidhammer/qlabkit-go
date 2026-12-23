package mdns

import (
	"cmp"
	"maps"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/miekg/dns"
)

// cache holds the four record kinds browsing needs. Names used as keys are
// lower-case FQDNs, escaped the way miekg/dns presents them.
type cache struct {
	services []string      // "_qlab._tcp.local."
	stale    time.Duration // how long an instance may go unheard

	ptr  map[string]ptrRec     // by instance
	srv  map[string]srvRec     // by instance
	txt  map[string]txtRec     // by instance
	addr map[addrKey]time.Time // when last heard; kept while an SRV names the host
}

type ptrRec struct {
	name    string // instance FQDN, original case
	service string
	expires time.Time
}

type srvRec struct {
	host    string // original case
	port    int
	expires time.Time
}

type txtRec struct {
	text    map[string][]byte
	expires time.Time
}

// addrKey includes the interface because the cache-flush bit is scoped to the
// one it arrived on: QLab answers with 127.0.0.1 on lo0 and its LAN address on
// en0, and a shared set would flap.
type addrKey struct {
	ifIndex int
	host    string
	ip      netip.Addr
}

func newCache(services []string, refresh time.Duration) *cache {
	return &cache{
		services: services,
		stale:    3 * refresh,
		ptr:      map[string]ptrRec{},
		srv:      map[string]srvRec{},
		txt:      map[string]txtRec{},
		addr:     map[addrKey]time.Time{},
	}
}

const cacheFlush = 1 << 15

// ingest stores the records of a response that arrived on interface ifIndex.
func (c *cache) ingest(m *dns.Msg, ifIndex int, legacy bool, now time.Time) {
	for _, rr := range slices.Concat(m.Answer, m.Ns, m.Extra) {
		h := rr.Header()
		name := strings.ToLower(h.Name)
		ttl := time.Duration(h.Ttl) * time.Second
		goodbye := ttl == 0
		if legacy {
			ttl = max(ttl, c.stale) // unicast answers cap TTLs at 10s; outlive our requery
		}
		expires := now.Add(ttl)

		switch r := rr.(type) {
		case *dns.PTR:
			if slices.Contains(c.services, name) && strings.HasSuffix(strings.ToLower(r.Ptr), "."+name) {
				// Every query is answered, so silence means it's gone.
				heard := now.Add(min(ttl, c.stale))
				store(c.ptr, strings.ToLower(r.Ptr), ptrRec{r.Ptr, name, heard}, goodbye)
			}
		case *dns.SRV:
			if c.isInstance(name) {
				store(c.srv, name, srvRec{r.Target, int(r.Port), expires}, goodbye)
			}
		case *dns.TXT:
			if c.isInstance(name) {
				store(c.txt, name, txtRec{parseTXT(r.Txt), expires}, goodbye)
			}
		case *dns.A, *dns.AAAA:
			ip := address(rr, ifIndex)
			if !ip.IsValid() {
				continue
			}
			if h.Class&cacheFlush != 0 {
				// RFC 6762 §10.2: flush same-name records older than one second.
				maps.DeleteFunc(c.addr, func(k addrKey, heard time.Time) bool {
					return k.ifIndex == ifIndex && k.host == name && now.Sub(heard) > time.Second
				})
			}
			store(c.addr, addrKey{ifIndex, name, ip}, now, goodbye)
		}
	}
}

func store[K comparable, V any](m map[K]V, key K, v V, goodbye bool) {
	if goodbye {
		delete(m, key)
	} else {
		m[key] = v
	}
}

func (c *cache) isInstance(name string) bool {
	return slices.ContainsFunc(c.services, func(s string) bool { return strings.HasSuffix(name, "."+s) })
}

func address(rr dns.RR, ifIndex int) netip.Addr {
	if a, ok := rr.(*dns.A); ok {
		ip, _ := netip.AddrFromSlice(a.A.To4())
		return ip
	}
	ip, _ := netip.AddrFromSlice(rr.(*dns.AAAA).AAAA)
	if ip.IsLinkLocalUnicast() {
		if ifi, err := net.InterfaceByIndex(ifIndex); err == nil {
			return ip.WithZone(ifi.Name)
		}
	}
	return ip
}

// dropIface forgets the addresses learnt on an interface.
func (c *cache) dropIface(index int) {
	maps.DeleteFunc(c.addr, func(k addrKey, _ time.Time) bool { return k.ifIndex == index })
}

// expire drops outdated records, and addresses of hosts no SRV points at.
func (c *cache) expire(now time.Time) {
	maps.DeleteFunc(c.ptr, func(_ string, r ptrRec) bool { return now.After(r.expires) })
	maps.DeleteFunc(c.srv, func(_ string, r srvRec) bool { return now.After(r.expires) })
	maps.DeleteFunc(c.txt, func(_ string, r txtRec) bool { return now.After(r.expires) })
	hosts := map[string]bool{}
	for _, r := range c.srv {
		hosts[strings.ToLower(r.host)] = true
	}
	maps.DeleteFunc(c.addr, func(k addrKey, _ time.Time) bool { return !hosts[k.host] })
}

// resolve lists the instances that are complete, sorted, and the questions to
// ask about the others: those without an SRV, or whose host has no address.
func (c *cache) resolve() (found []Instance, missing []dns.Question) {
	for key, ptr := range c.ptr {
		srv, ok := c.srv[key]
		if !ok {
			missing = append(missing, question(ptr.name, dns.TypeSRV), question(ptr.name, dns.TypeTXT))
			continue
		}
		addrs := c.hostAddrs(srv.host)
		if len(addrs) == 0 {
			missing = append(missing, question(srv.host, dns.TypeA))
			continue
		}
		found = append(found, Instance{
			Name:    unescape(ptr.name[:len(ptr.name)-len("."+ptr.service)]),
			Service: strings.TrimSuffix(ptr.service, ".local."),
			Host:    srv.host,
			Port:    srv.port,
			Addrs:   addrs,
			Text:    c.txt[key].text,
		})
	}
	slices.SortFunc(found, func(a, b Instance) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Service, b.Service))
	})
	return found, missing
}

func question(name string, typ uint16) dns.Question {
	return dns.Question{Name: name, Qtype: typ, Qclass: dns.ClassINET}
}

func (c *cache) hostAddrs(host string) []netip.Addr {
	var out []netip.Addr
	for k := range c.addr {
		if k.host == strings.ToLower(host) {
			out = append(out, k.ip)
		}
	}
	return SortAddrs(out)
}

// SortAddrs orders addresses by preference, without duplicates: LAN IPv4
// first, then IPv6, link-local, and loopback last. It reuses a.
func SortAddrs(a []netip.Addr) []netip.Addr {
	rank := func(a netip.Addr) int {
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
	slices.SortFunc(a, func(x, y netip.Addr) int {
		return cmp.Or(cmp.Compare(rank(x), rank(y)), x.Compare(y))
	})
	return slices.Compact(a)
}

// parseTXT splits key=value strings.
func parseTXT(txt []string) map[string][]byte {
	out := map[string][]byte{}
	for _, t := range txt {
		k, v, _ := strings.Cut(unescape(t), "=")
		k = strings.ToLower(k)
		if _, dup := out[k]; k != "" && !dup { // RFC 6763 §6.4: first occurrence wins
			out[k] = []byte(v)
		}
	}
	return out
}

// unescape reverses the presentation format in which miekg/dns gives names and
// TXT strings: \DDD for a byte, \c for a character.
func unescape(s string) string {
	var out []byte
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			if n, err := strconv.ParseUint(s[i+1:min(i+4, len(s))], 10, 8); err == nil {
				out = append(out, byte(n))
				i += 3
				continue
			}
			i++
		}
		out = append(out, s[i])
	}
	return string(out)
}
