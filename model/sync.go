package model

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/qlab"
	"github.com/andreasvidhammer/qlabkit-go/qlabmsg"
)

// work is what the next batch has to look at. Being sets, it stays small
// however many updates arrive.
type work struct {
	all, tree, now, settings bool
	lists                    bool // look if there are other cue lists now
	cues                     map[string]bool
	heads                    map[string]string // list -> playhead
	load                     map[string][]string
	waiting, full            []chan error
}

func (w *work) empty() bool {
	return !w.all && !w.tree && !w.now && !w.settings && !w.lists && len(w.cues) == 0 && len(w.heads) == 0
}

func (w *work) cue(id string) {
	if w.cues == nil {
		w.cues = map[string]bool{}
	}
	w.cues[id] = true
}

// more adds properties to load for a cue.
func (w *work) more(id string, keys []string) {
	if w.load == nil {
		w.load = map[string][]string{}
	}
	w.load[id] = append(w.load[id], keys...)
}

func (w *work) head(list, cue string) {
	if w.heads == nil {
		w.heads = map[string]string{}
	}
	w.heads[list] = cue
}

// run is the only goroutine that builds snapshots.
func (m *Model) run() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { <-m.sess.Done(); cancel() }()
	opened := false
	for {
		select {
		case <-m.wake:
		case <-ctx.Done():
			m.offline()
			return
		}
		m.settle(ctx)
		w, down := m.take()
		if down || m.sess.State() != qlab.Connected {
			m.offline()
			m.putBack(w) // Connected wakes us again
			continue
		}
		retry, err := m.batch(ctx, w)
		if err != nil { // the connection, or an answer that never came
			m.offline()
			if !opened {
				for _, c := range w.waiting {
					c <- err // Open gives up on the first failure
				}
				return
			}
			w.all = true
			m.putBack(w)
			if m.sess.State() == qlab.Connected {
				time.AfterFunc(retryAfter, func() { poke(m.wake) })
			}
			continue
		}
		if !opened && m.opts.Playback > 0 {
			go m.followPlayback(ctx)
		}
		opened = true
		for _, c := range w.waiting {
			c <- nil
		}
		m.full = append(m.full, w.full...)
		if len(m.fill) > 0 {
			m.add(func(w *work) { w.now = true })
		} else {
			for _, c := range m.full {
				c <- nil
			}
			m.full = nil
		}
		if len(retry) > 0 {
			time.AfterFunc(retryAfter, func() {
				m.add(func(w *work) {
					for _, id := range retry {
						w.cue(id)
					}
				})
			})
		}
	}
}

// settle waits until updates have been quiet for Debounce, or 1s in all.
func (m *Model) settle(ctx context.Context) {
	for {
		m.mu.Lock()
		now, left := m.todo.now, time.Second-time.Since(m.since)
		m.mu.Unlock()
		if now || left <= 0 {
			return
		}
		select {
		case <-m.wake:
		case <-time.After(min(left, m.opts.Debounce)):
			return
		case <-ctx.Done():
			return
		}
	}
}

// take empties the to-do set. down is true from the moment a connection is lost
// until the next one has subscribed: until then nothing read can be trusted to
// stay current.
func (m *Model) take() (w work, down bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w, m.todo = m.todo, work{}
	return w, m.down
}

func (m *Model) putBack(w work) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := &m.todo
	n.all, n.tree = n.all || w.all, n.tree || w.tree
	n.settings, n.lists = n.settings || w.settings, n.lists || w.lists
	n.waiting = append(n.waiting, w.waiting...)
	n.full = append(n.full, w.full...)
	for id := range w.cues {
		n.cue(id)
	}
	for l, h := range w.heads {
		if _, newer := n.heads[l]; !newer {
			n.head(l, h)
		}
	}
	for id, keys := range w.load {
		n.more(id, keys)
	}
}

// draft is the snapshot being built. cues is copied from the last one, and a
// cue is copied before it is changed.
type draft struct {
	old   *Snapshot
	lists []string
	cues  map[string]*Cue
}

func (d *draft) edit(id string) *Cue {
	c := d.cues[id]
	if c == d.old.cues[id] {
		n := *c
		n.props = maps.Clone(c.props)
		c, d.cues[id] = &n, &n
	}
	return c
}

// dependents lists the cues that may show something else now that ids changed,
// which QLab doesn't always say:
//   - what they are in: a group's duration follows its cues' pre-waits
//   - unnamed cues that target them: "fade Rain" is named after its target
//   - what is in a cart: a cue can move to an empty cell without changing order
func (d *draft) dependents(ids []string) []string {
	if len(ids) == 0 {
		return nil
	}
	var out []string
	seen := map[string]bool{}
	add := func(id string) bool {
		isNew := !seen[id]
		seen[id] = true
		if isNew {
			out = append(out, id)
		}
		return isNew
	}
	unnamed := map[string][]string{} // by target
	for id, c := range d.cues {
		if to, _ := Get[string](*c, "cueTargetID"); to != "" && c.Name() == "" {
			unnamed[to] = append(unnamed[to], id)
		}
	}
	var named func(id string)
	named = func(id string) {
		for _, u := range unnamed[id] {
			if add(u) {
				named(u) // its own name may be the target of another's
			}
		}
	}
	for _, id := range ids {
		c := d.cues[id]
		if c == nil {
			continue
		}
		named(id)
		if c.Type() == "Cart" {
			for _, k := range c.children {
				if d.cues[k].props["cartPosition"] != nil {
					add(k)
				}
			}
		}
		for p := d.cues[c.ParentID]; p != nil; p = d.cues[p.ParentID] {
			add(p.ID)
		}
	}
	return out
}

// batch reads what w asks for and publishes the result. It returns the cues
// to try again: they are in the tree, but QLab wouldn't answer for them.
func (m *Model) batch(ctx context.Context, w work) (retry []string, err error) {
	old := m.snap.Load()
	d := &draft{old: old, lists: old.lists, cues: maps.Clone(old.cues)}
	for id, keys := range w.load {
		all := slices.Concat(m.extra[id], keys)
		slices.Sort(all)
		m.extra[id] = slices.Compact(all)
	}
	tree := w.all || w.tree
	read := slices.Collect(maps.Keys(w.cues))
	if !tree {
		if tree, err = m.reshaped(ctx, d, w.lists, read); err != nil {
			return nil, err
		}
	}
	settings := old.settings
	if w.all || w.settings {
		if settings, err = m.readSettings(ctx); err != nil {
			return nil, err
		}
	}
	for { // once, or twice if a cue turns out to be gone
		if tree {
			added, err := m.readTree(ctx, d)
			if err != nil {
				return nil, err
			}
			if !w.all {
				read = append(read, added...)
			}
		}
		if w.all {
			m.fill = m.wanted(d)
			w.all = false
		}
		for l, h := range w.heads { // before reading, since what is read now is newer
			if d.cues[l] != nil {
				d.edit(l).props["playheadID"], _ = json.Marshal(h)
			}
		}
		read = append(read, d.dependents(read)...)
		w.heads = nil // must not undo what is read, if there is a second round
		m.fill = slices.DeleteFunc(m.fill, func(id string) bool { return slices.Contains(read, id) })
		n := min(chunk, len(m.fill))
		read = append(read, m.fill[:n]...)
		m.fill = m.fill[n:]
		refused, err := m.readProps(ctx, d, read)
		if err != nil {
			return nil, err
		}
		if len(refused) == 0 || tree {
			retry = refused
			break
		}
		tree, read = true, nil
	}
	for id, c := range d.cues { // keep the old pointer if nothing differs
		if o := old.cues[id]; o != nil && o != c && o.equal(c) {
			d.cues[id] = o
		}
	}
	for id := range m.extra {
		if d.cues[id] == nil {
			delete(m.extra, id)
		}
	}
	st := Live
	if len(m.fill) > 0 {
		st = Loading
	}
	m.publish(func(s *Snapshot) bool {
		s.status, s.at, s.lists, s.cues, s.settings = st, time.Now(), d.lists, d.cues, settings
		return true
	})
	return retry, nil
}

// retryAfter is how long to wait before reading something again that failed.
const retryAfter = time.Second

// chunk is how many cues are read in the background at a time: few enough
// that a Load or a live update never waits long behind them.
const chunk = 32

// wanted lists, in show order, the cues that need more than the tree gave.
func (m *Model) wanted(d *draft) (ids []string) {
	for c := range (&Snapshot{lists: d.lists, cues: d.cues}).All() {
		if len(m.opts.Keys) > 0 || len(m.extra[c.ID]) > 0 || c.ParentID == "" {
			ids = append(ids, c.ID)
		}
	}
	return ids
}

func (m *Model) readSettings(ctx context.Context) (map[string]json.RawMessage, error) {
	out := map[string]json.RawMessage{}
	for _, a := range m.opts.Settings {
		var v json.RawMessage
		if err := m.read(ctx, &v, a); err != nil && !errors.Is(err, qlabmsg.ErrFailed) {
			return nil, err
		}
		if v != nil { // nil if this QLab doesn't have it
			out[a] = v
		}
	}
	return out, nil
}

// publish replaces the snapshot with an edited copy of itself, unless edit
// returns false.
func (m *Model) publish(edit func(*Snapshot) bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := *m.snap.Load()
	if !edit(&s) {
		return
	}
	m.snap.Store(&s)
	close(m.news)
	m.news = make(chan struct{})
}

// offline publishes that the snapshot may be out of date. What was playing is
// dropped, since nobody knows if it still is.
func (m *Model) offline() {
	m.publish(func(s *Snapshot) bool {
		s.status, s.playing = Offline, nil
		return true
	})
}

// reshaped reports whether the tree has to be read again: a cue is new to us,
// or a container's children (or the workspace's lists) are no longer the ones
// we know.
func (m *Model) reshaped(ctx context.Context, d *draft, lists bool, ids []string) (bool, error) {
	if lists {
		if differ, err := m.differ(ctx, "/cueLists/uniqueIDs/shallow", d.lists); differ || err != nil {
			return differ, err
		}
	}
	for _, id := range ids {
		c := d.cues[id]
		if c == nil {
			return true, nil
		}
		if t := c.Type(); t != "Group" && t != "Cue List" && t != "Cart" {
			continue
		}
		if differ, err := m.differ(ctx, "/cue_id/"+id+"/children/uniqueIDs/shallow", c.children); differ || err != nil {
			return differ, err
		}
	}
	return false, nil
}

// differ reports whether QLab lists other cues at path than ids, or none.
func (m *Model) differ(ctx context.Context, path string, ids []string) (bool, error) {
	var cues []struct{ UniqueID string }
	err := m.read(ctx, &cues, path)
	if errors.Is(err, qlabmsg.ErrFailed) {
		return true, nil
	}
	return !slices.EqualFunc(cues, ids, func(c struct{ UniqueID string }, id string) bool { return c.UniqueID == id }), err
}

// readTree replaces d's tree with QLab's, in one request, so that a cue is
// never seen in two places or none. It returns the cues that are new.
func (m *Model) readTree(ctx context.Context, d *draft) (added []string, err error) {
	var lists []map[string]json.RawMessage
	if err := m.read(ctx, &lists, "/cueLists"); err != nil {
		return nil, err
	}
	was := d.cues
	d.cues = make(map[string]*Cue, len(was))
	var walk func(cs []map[string]json.RawMessage, parent string) ([]string, error)
	walk = func(cs []map[string]json.RawMessage, parent string) ([]string, error) {
		var ids []string
		for i, s := range cs {
			var id string
			if err := json.Unmarshal(s["uniqueID"], &id); err != nil {
				return nil, err
			}
			ids = append(ids, id)
			c := &Cue{ID: id, props: map[string]json.RawMessage{}}
			if o := was[id]; o != nil {
				c.props = maps.Clone(o.props)
			} else {
				added = append(added, id)
			}
			c.ParentID, c.Index = parent, i
			for _, k := range treeKeys {
				if v, ok := s[k]; ok {
					c.props[k] = v
				}
			}
			d.cues[id] = c
			var kids []map[string]json.RawMessage
			if raw, ok := s["cues"]; ok {
				if err := json.Unmarshal(raw, &kids); err != nil {
					return nil, err
				}
			}
			if c.children, err = walk(kids, id); err != nil {
				return nil, err
			}
		}
		return ids, nil
	}
	d.lists, err = walk(lists, "")
	return added, err
}

// workers is how many cues are read at once.
const workers = 8

// readProps re-reads the properties of ids, skipping any that are gone. It
// returns those QLab refused.
func (m *Model) readProps(ctx context.Context, d *draft, ids []string) (refused []string, err error) {
	var running sync.WaitGroup
	defer running.Wait() // they read m.extra, which the next batch may change
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type result struct {
		id  string
		v   map[string]json.RawMessage
		err error
	}
	jobs, results := make(chan *Cue, len(ids)), make(chan result, len(ids))
	n := 0
	for _, id := range slices.Compact(slices.Sorted(slices.Values(ids))) {
		if c := d.cues[id]; c != nil {
			jobs <- c
			n++
		}
	}
	close(jobs)
	for range min(workers, n) {
		running.Go(func() {
			for c := range jobs {
				v, err := m.readCue(ctx, c)
				results <- result{c.ID, v, err}
			}
		})
	}
	for range n {
		r := <-results
		switch {
		case errors.Is(r.err, qlabmsg.ErrFailed):
			refused = append(refused, r.id)
		case r.err != nil:
			return nil, r.err
		default:
			c := d.edit(r.id)
			for _, k := range treeKeys {
				if v, ok := c.props[k]; ok && r.v[k] == nil {
					r.v[k] = v // only /cueLists has it
				}
			}
			c.props = r.v
		}
	}
	return refused, nil
}

func (m *Model) readCue(ctx context.Context, c *Cue) (map[string]json.RawMessage, error) {
	keys := slices.Concat(m.opts.Keys, m.extra[c.ID])
	if c.Type() == "Cue List" {
		keys = append(keys, "playheadID")
	}
	b, err := json.Marshal(slices.Concat(treeKeys, keys))
	if err != nil {
		return nil, err
	}
	v := map[string]json.RawMessage{}
	if err := m.read(ctx, &v, "/cue_id/"+c.ID+"/valuesForKeys", string(b)); err != nil {
		return nil, err
	}
	if v == nil { // the reply was null
		v = map[string]json.RawMessage{}
	}
	for _, k := range keys { // QLab leaves out what the cue doesn't have
		if _, ok := v[k]; !ok {
			v[k] = json.RawMessage("null")
		}
	}
	return v, nil
}
