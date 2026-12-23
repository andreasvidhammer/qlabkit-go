package qlab

import (
	"context"
	"slices"
	"sync"
	"time"
)

// Listing is one discovered server and the workspaces it has open.
type Listing struct {
	Server     Server
	Workspaces []Workspace // each carries QLab's display version
	Err        error       // why the last query failed; Workspaces is then empty
}

// BrowseWorkspaces is Browse plus each server's open workspaces, which Bonjour
// doesn't advertise. It lists them when a server appears and every o.Poll
// after that, over one NoWorkspace connection per server that stays open for
// as long as the server is there, and calls onChange with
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
	l := &lister{sessions: map[string]*Session{}}
	defer l.close()
	watchWorkspaces(ctx, servers, o.Poll, l.list, l.drop, onChange)
	return <-errc
}

// lister asks servers for their workspaces, keeping each TCP connection for
// the next time. The caller runs at most one list per server at a time.
type lister struct {
	mu       sync.Mutex
	sessions map[string]*Session // by Server.Key; absent while in use
}

const listTimeout = 2 * time.Second // for one step: opening, or asking

func (l *lister) list(ctx context.Context, s Server) ([]Workspace, error) {
	if sess := l.take(s.Key()); sess != nil {
		ws, err := ask(ctx, sess)
		if err == nil {
			l.put(s.Key(), sess)
			return ws, nil
		}
		sess.Close() // likely stale: QLab restarted, or the network changed
	}
	network := "tcp"
	if s.TCPPort == 0 {
		network = "udp"
	}
	octx, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()
	sess, err := Open(octx, s.Target(network), Options{
		Scope: NoWorkspace, Timeout: listTimeout, Attempts: 1, Heartbeat: -1, ReconnectFor: -1,
	})
	if err != nil {
		return nil, err
	}
	ws, err := ask(ctx, sess)
	if err != nil || network == "udp" { // don't sit on the UDP reply port between polls
		sess.Close()
		return ws, err
	}
	l.put(s.Key(), sess)
	return ws, nil
}

func ask(ctx context.Context, sess *Session) ([]Workspace, error) {
	ctx, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()
	return sess.Workspaces(ctx)
}

func (l *lister) take(key string) *Session {
	l.mu.Lock()
	defer l.mu.Unlock()
	sess := l.sessions[key]
	delete(l.sessions, key)
	return sess
}

func (l *lister) put(key string, sess *Session) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sessions[key] = sess
}

// drop closes the connection kept for a server, if any.
func (l *lister) drop(key string) {
	if sess := l.take(key); sess != nil {
		sess.Close()
	}
}

func (l *lister) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, sess := range l.sessions {
		sess.Close()
	}
	clear(l.sessions)
}

// watchWorkspaces keeps one Listing per server in servers, querying each
// with list (at most one query per server at a time), until ctx is done and
// the last query has returned. It calls drop when a server is gone.
func watchWorkspaces(ctx context.Context, servers <-chan []Server, poll time.Duration,
	list func(context.Context, Server) ([]Workspace, error), drop func(key string), onChange func([]Listing)) {
	if poll <= 0 {
		poll = 5 * time.Second
	}
	type result struct {
		key string
		ws  []Workspace
		err error
	}
	results := make(chan result)
	var queries sync.WaitGroup
	defer queries.Wait()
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
		queries.Add(1)
		go func() {
			defer queries.Done()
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
					if !busy[k] { // else when its query returns
						drop(k)
					}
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
			} else {
				drop(r.key)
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
