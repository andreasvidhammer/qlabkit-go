package qlab

import (
	"fmt"
	"net"
	"strconv"
	"strings"
)

// DefaultPort is QLab's OSC port for both TCP and UDP.
const DefaultPort = 53000

// Target is somewhere to Open: typed in by hand (ParseTarget) or discovered
// (Server.Target). Both kinds are dialled the same way.
type Target struct {
	Network string   // "tcp" or "udp"
	Addrs   []string // "host:port", tried in order
	Name    string   // display name; the Bonjour instance name when discovered
	UID     string   // Bonjour TXT uid when discovered, else empty
}

// ParseTarget reads a manually entered address: "tcp://host:port",
// "udp://host", "host:port" or "host". The network defaults to tcp and the
// port to DefaultPort.
func ParseTarget(s string) (Target, error) {
	network, rest := "tcp", strings.TrimSpace(s)
	if n, r, ok := strings.Cut(rest, "://"); ok {
		network, rest = strings.ToLower(n), r
	}
	if network != "tcp" && network != "udp" {
		return Target{}, fmt.Errorf("qlab: unsupported network %q in %q", network, s)
	}
	host, port, err := net.SplitHostPort(rest)
	if err != nil { // no port, or a bare IPv6 address
		host, port = strings.Trim(rest, "[]"), strconv.Itoa(DefaultPort)
	}
	if host == "" {
		return Target{}, fmt.Errorf("qlab: no host in %q", s)
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return Target{}, fmt.Errorf("qlab: bad port %q in %q", port, s)
	}
	addr := net.JoinHostPort(host, port)
	return Target{Network: network, Addrs: []string{addr}, Name: addr}, nil
}

func (t Target) String() string {
	if len(t.Addrs) == 0 {
		return t.Network + "://" + t.Name
	}
	return t.Network + "://" + t.Addrs[0]
}
