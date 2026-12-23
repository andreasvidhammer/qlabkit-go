package qlab

import (
	"cmp"
	"context"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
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
// as long as the server is there, and calls onChange with the full list,
// sorted like Browse, whenever anything changes. A server is included once its
// first query has finished.
func BrowseWorkspaces(ctx context.Context, o BrowseOptions, onChange func([]Listing)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	servers := make(chan []Server, 1)
	browsed := make(chan error, 1)
	go func() {
		browsed <- BrowseWith(ctx, o, func(ss []Server) {
			select { // only the latest snapshot matters
			case <-servers:
			default:
			}
			servers <- ss
		})
		cancel() // a failed browse ends the watch too
	}()
	watchWorkspaces(ctx, servers, cmp.Or(max(o.Poll, 0), 5*time.Second), onChange)
	return <-browsed
}

// watchWorkspaces runs one poller for each server in the latest list from
// servers, and reports their combined listings, until ctx is done.
func watchWorkspaces(ctx context.Context, servers <-chan []Server, interval time.Duration, onChange func([]Listing)) {
	type result struct {
		from    *poller
		listing Listing
	}
	results := make(chan result)
	var running sync.WaitGroup
	defer running.Wait()

	start := func(s Server) *poller {
		pctx, stop := context.WithCancel(ctx)
		p := &poller{stop: stop}
		p.server.Store(&s)
		running.Go(func() {
			p.run(pctx, interval, func(l Listing) {
				select {
				case results <- result{p, l}:
				case <-pctx.Done():
				}
			})
		})
		return p
	}

	var known []Server
	pollers := map[string]*poller{} // by Server.Key
	var last []Listing
	for {
		select {
		case <-ctx.Done():
			return
		case known = <-servers:
			gone := pollers
			pollers = map[string]*poller{}
			for _, s := range known {
				key := s.Key()
				p := cmp.Or(pollers[key], gone[key])
				if p == nil {
					p = start(s)
				}
				p.server.Store(&s)
				pollers[key] = p
				delete(gone, key)
			}
			for _, p := range gone {
				p.stop()
			}
		case r := <-results:
			r.from.latest = &r.listing
		}

		all := []Listing{} // never nil: it often ends up as JSON
		for _, s := range known {
			if l := pollers[s.Key()].latest; l != nil {
				all = append(all, Listing{Server: s, Workspaces: l.Workspaces, Err: l.Err})
			}
		}
		if !slices.EqualFunc(all, last, sameListing) {
			last = all
			onChange(all)
		}
	}
}

func sameListing(a, b Listing) bool {
	return reflect.DeepEqual(a.Server, b.Server) && slices.Equal(a.Workspaces, b.Workspaces) &&
		fmt.Sprint(a.Err) == fmt.Sprint(b.Err)
}

// poller lists the workspaces of one server again and again.
type poller struct {
	server  atomic.Pointer[Server] // as last advertised
	stop    context.CancelFunc
	latest  *Listing // nil until the first query has finished; belongs to watchWorkspaces
	session *Session // kept open between queries; belongs to run
}

func (p *poller) run(ctx context.Context, interval time.Duration, report func(Listing)) {
	defer p.disconnect()
	for {
		ws, err := p.list(ctx)
		report(Listing{Workspaces: ws, Err: err})
		if !sleep(ctx, interval) {
			return
		}
	}
}

const listTimeout = 2 * time.Second // for one step: opening, or asking

func (p *poller) list(ctx context.Context) ([]Workspace, error) {
	if p.session != nil {
		if ws, err := p.ask(ctx); err == nil {
			return ws, nil
		}
		p.disconnect() // likely stale: QLab restarted, or the network changed
	}
	server, network := p.server.Load(), "tcp"
	if server.TCPPort == 0 {
		network = "udp"
		defer p.disconnect() // don't sit on the UDP reply port between polls
	}
	octx, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()
	s, err := Open(octx, server.Target(network), Options{
		Scope: NoWorkspace, Timeout: listTimeout, Attempts: 1, Heartbeat: -1, ReconnectFor: -1,
	})
	if err != nil {
		return nil, err
	}
	p.session = s
	return p.ask(ctx)
}

func (p *poller) ask(ctx context.Context) ([]Workspace, error) {
	ctx, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()
	return p.session.Workspaces(ctx)
}

func (p *poller) disconnect() {
	if p.session != nil {
		p.session.Close()
		p.session = nil
	}
}
