package qlab

import (
	"context"
	"slices"
	"time"
)

// Listing is one discovered server and the workspaces it has open.
type Listing struct {
	Server     Server
	Workspaces []Workspace // each carries QLab's display version
	Err        error       // why the last query failed; Workspaces is then empty
}

// BrowseWorkspaces is Browse plus each server's open workspaces, which Bonjour
// doesn't advertise. It lists them over a short-lived NoWorkspace connection
// when a server appears and every o.Poll after that, and calls onChange with
// the full list, sorted like Browse, whenever anything changes. A server is
// included once its first query has finished.
func BrowseWorkspaces(ctx context.Context, o BrowseOptions, onChange func([]Listing)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	servers := make(chan []Server, 1)
	errc := make(chan error, 1)
	go func() {
		errc <- BrowseWith(ctx, o, func(ss []Server) {
			select { // only the latest snapshot matters
			case <-servers:
			default:
			}
			servers <- ss
		})
		cancel() // a failed browse ends the watch too
	}()
	watchWorkspaces(ctx, servers, o.Poll, listWorkspaces, onChange)
	return <-errc
}

// listWorkspaces asks s for its workspaces over a connection of its own,
// preferring TCP, which needs no reply port.
func listWorkspaces(ctx context.Context, s Server) ([]Workspace, error) {
	network := "tcp"
	if s.TCPPort == 0 {
		network = "udp"
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	sess, err := Open(ctx, s.Target(network), Options{
		Scope: NoWorkspace, Timeout: 2 * time.Second, Attempts: 1, Heartbeat: -1,
	})
	if err != nil {
		return nil, err
	}
	defer sess.Close()
	return sess.Workspaces(ctx)
}

// watchWorkspaces keeps one Listing per server in servers, querying each
// with list (at most one query per server at a time), until ctx is done.
func watchWorkspaces(ctx context.Context, servers <-chan []Server, poll time.Duration,
	list func(context.Context, Server) ([]Workspace, error), onChange func([]Listing)) {
	if poll <= 0 {
		poll = 5 * time.Second
	}
	type result struct {
		key string
		ws  []Workspace
		err error
	}
	results := make(chan result)
	var known []Server
	listed := map[string]Listing{}
	busy := map[string]bool{}
	var last []Listing

	query := func(s Server) {
		k := s.Key()
		if busy[k] {
			return
		}
		busy[k] = true
		go func() {
			ws, err := list(ctx, s)
			select {
			case results <- result{k, ws, err}:
			case <-ctx.Done():
			}
		}()
	}
	emit := func() {
		out := []Listing{} // never nil: it often ends up as JSON
		for _, s := range known {
			if l, ok := listed[s.Key()]; ok {
				l.Server = s
				out = append(out, l)
			}
		}
		if !sameListings(out, last) {
			last = out
			onChange(out)
		}
	}

	tick := time.NewTicker(poll)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case known = <-servers:
			present := map[string]bool{}
			for _, s := range known {
				present[s.Key()] = true
				if _, ok := listed[s.Key()]; !ok {
					query(s)
				}
			}
			for k := range listed {
				if !present[k] {
					delete(listed, k)
				}
			}
			emit()
		case <-tick.C:
			for _, s := range known {
				query(s)
			}
		case r := <-results:
			delete(busy, r.key)
			if slices.ContainsFunc(known, func(s Server) bool { return s.Key() == r.key }) {
				listed[r.key] = Listing{Workspaces: r.ws, Err: r.err}
				emit()
			}
		}
	}
}

func sameListings(a, b []Listing) bool {
	return slices.EqualFunc(a, b, func(x, y Listing) bool {
		return sameServer(x.Server, y.Server) && slices.Equal(x.Workspaces, y.Workspaces) &&
			errText(x.Err) == errText(y.Err)
	})
}

func sameServer(a, b Server) bool {
	return a.Name == b.Name && a.Host == b.Host && slices.Equal(a.Addrs, b.Addrs) &&
		a.TCPPort == b.TCPPort && a.UDPPort == b.UDPPort && a.UID == b.UID && a.Build == b.Build
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
