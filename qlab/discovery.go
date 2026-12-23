// Package qlab finds QLab 5 instances on the local network via Bonjour (or
// takes a typed-in address), connects to them over QLab's public OSC API, and
// keeps the connection alive. It does not interpret what an app sends or
// receives after that; see package qlabmsg for QLab's reply JSON.
package qlab

import (
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/internal/mdns"
)

// Bonjour service types QLab advertises. QLab also registers
// "_qlab_state._tcp" (port 54000), which is not part of the documented OSC
// API and is deliberately not browsed.
const (
	ServiceTCP = "_qlab._tcp"
	ServiceUDP = "_qlab._udp"
)

// Server is one OSC port of a running QLab application. A workspace set to a
// port of its own makes QLab advertise a second instance, with the same UID,
// and is listed only there. Workspaces themselves aren't advertised: list them
// with Session.Workspaces once connected.
type Server struct {
	Name    string       // Bonjour instance name, e.g. "Studio Mac (2)"
	Host    string       // e.g. "Studio-Mac.local."
	Addrs   []netip.Addr // LAN IPv4 first, loopback last
	TCPPort int          // OSC over TCP (SLIP); 0 if not advertised
	UDPPort int          // OSC over UDP; 0 if not advertised
	UID     string       // TXT "uid": opaque, stable across instance renames
	Build   uint64       // TXT "version": QLab's build number (CFBundleVersion); use /version for the display string
}

// Key identifies the server across updates: the TXT uid when present, plus
// the port, since one QLab app advertises every port it listens on under the
// same uid.
func (s Server) Key() string {
	if s.UID == "" {
		return s.Name + "|" + s.Host
	}
	return s.UID + ":" + strconv.Itoa(cmp.Or(s.TCPPort, s.UDPPort))
}

// Endpoints lists dialable "ip:port" addresses for network "tcp" or "udp",
// in preference order.
func (s Server) Endpoints(network string) []string {
	port := s.TCPPort
	if network == "udp" {
		port = s.UDPPort
	}
	if port == 0 {
		return nil
	}
	out := []string{}
	for _, a := range s.Addrs {
		out = append(out, net.JoinHostPort(a.String(), strconv.Itoa(port)))
	}
	return out
}

// Target is s as something to Open over network ("tcp" or "udp"). It has
// no addresses if s doesn't advertise that network, and Open says so.
func (s Server) Target(network string) Target {
	return Target{Network: network, Addrs: s.Endpoints(network), Name: s.Name, UID: s.UID}
}

// BrowseOptions tunes Browse. The zero value is fine.
type BrowseOptions struct {
	// Refresh is the steady-state requery interval (default 30s). A server
	// that misses three refreshes in a row is dropped.
	Refresh time.Duration
	// Poll is how often BrowseWorkspaces re-lists each server's workspaces
	// (default 5s): opening and closing one doesn't change the Bonjour record.
	Poll   time.Duration
	Logger *slog.Logger // mDNS internals, at debug level
}

// Browse watches the local network for QLab instances until ctx is done,
// calling onChange with the full sorted list whenever it changes.
func Browse(ctx context.Context, onChange func([]Server)) error {
	return BrowseWith(ctx, BrowseOptions{}, onChange)
}

// BrowseWith is Browse with options.
func BrowseWith(ctx context.Context, o BrowseOptions, onChange func([]Server)) error {
	cfg := mdns.Config{
		Services: []string{ServiceTCP, ServiceUDP},
		Refresh:  o.Refresh,
		OnChange: func(insts []mdns.Instance) { onChange(merge(insts)) },
	}
	if o.Logger != nil {
		cfg.Logf = func(format string, args ...any) { o.Logger.Debug(fmt.Sprintf(format, args...)) }
	}
	return mdns.Browse(ctx, cfg)
}

// Discover browses for wait and returns what it found.
func Discover(ctx context.Context, wait time.Duration) ([]Server, error) {
	var servers []Server
	bctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	err := Browse(bctx, func(ss []Server) { servers = ss })
	if err != nil && bctx.Err() == nil {
		return nil, err
	}
	return servers, ctx.Err()
}

// merge folds the _tcp and _udp registrations of each app into one Server.
func merge(insts []mdns.Instance) []Server {
	servers := []Server{}
	for _, in := range insts {
		i := slices.IndexFunc(servers, func(s Server) bool { return s.Name == in.Name && s.Host == in.Host })
		if i < 0 {
			i = len(servers)
			servers = append(servers, Server{Name: in.Name, Host: in.Host})
		}
		s := &servers[i]
		if in.Service == ServiceTCP {
			s.TCPPort = in.Port
		} else {
			s.UDPPort = in.Port
		}
		s.Addrs = mdns.SortAddrs(append(s.Addrs, in.Addrs...))
		s.UID = cmp.Or(string(in.Text["uid"]), s.UID)
		s.Build = cmp.Or(parseBuild(in.Text["version"]), s.Build)
	}
	slices.SortStableFunc(servers, func(a, b Server) int { return cmp.Compare(a.Name, b.Name) })
	return servers
}

// parseBuild decodes the TXT "version" value: QLab sends 8 raw bytes, a
// little-endian integer equal to the app's CFBundleVersion. A textual value
// is accepted too in case that ever changes. It is 0 if there is none.
func parseBuild(v []byte) uint64 {
	if len(v) == 8 {
		return binary.LittleEndian.Uint64(v)
	}
	n, _ := strconv.ParseUint(string(v), 10, 64)
	return n
}
