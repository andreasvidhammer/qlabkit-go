// Package model keeps a live, in-memory copy of one QLab workspace: its cue
// lists, the cues' properties, the playheads and, if asked, what is playing.
//
// A Model reads the workspace, follows QLab's updates and reads again after a
// lost connection. Its state comes out as immutable Snapshots, and Updates
// says what changed between them.
package model

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/osc"
	"github.com/andreasvidhammer/qlabkit-go/qlab"
	"github.com/andreasvidhammer/qlabkit-go/qlabmsg"
)

// DefaultKeys are loaded for every cue unless Options.Keys says otherwise.
var DefaultKeys = []string{"notes", "preWait", "postWait", "duration", "continueMode",
	"cueTargetID", "targetMode", "fileTarget", "mode", "isBroken", "isWarning"}

// treeKeys come with /cueLists, so every cue always has them.
var treeKeys = []string{"type", "number", "name", "listName", "colorName", "colorName/live", "flagged", "armed"}

// ErrWorkspaceClosed is why a Model can end, besides the reasons a
// qlab.Session has.
var ErrWorkspaceClosed = errors.New("model: the workspace was closed in QLab")

// Options configures Open. The zero value is fine.
type Options struct {
	Keys     []string // loaded for every cue; nil means DefaultKeys, empty only what the cue list shows
	Settings []string // workspace settings to keep, by address, such as "/settings/audio/patchList"

	// Playback is how often to ask QLab what is playing, such as every 250ms.
	// Starts, pauses and stops show up at once anyway, but QLab doesn't say
	// when a pre-wait ends. Zero means never, and Snapshot.Playing stays empty.
	Playback time.Duration

	// Initial is what to start from, usually a snapshot saved earlier. Its
	// properties are used until they have been read again.
	Initial *Snapshot

	Debounce time.Duration // quiet time that ends a batch of QLab's updates (default 100ms)
}

// Update is a new Snapshot and what changed since the one before it.
type Update struct {
	Snapshot *Snapshot
	Changes  []Change // empty when only something else changed
	Settings []string // Options.Settings whose value changed
	Playing  bool     // Snapshot.Playing changed
}

// Model is a live copy of one workspace. Like the qlab.Session under it, it
// runs once: when it ends, Done closes and Err says why.
type Model struct {
	sess *qlab.Session
	ws   string
	opts Options

	snap  atomic.Pointer[Snapshot]
	why   atomic.Pointer[error] // set if the Model ended the session itself
	wake  chan struct{}         // something to do
	poll  chan struct{}         // something may have started or stopped
	ready chan struct{}         // closed once sess and ws are set
	first chan struct{}         // closed once the first connection has subscribed

	// Owned by run.
	extra map[string][]string // properties added by Load, by cue
	fill  []string            // cues still to be read in the background
	full  []chan error        // waiting for fill to be empty

	mu    sync.Mutex
	todo  work
	since time.Time     // when todo stopped being empty
	down  bool          // disconnected, or not subscribed again yet
	news  chan struct{} // closed and replaced whenever snap is
}

// Open connects and returns once every cue is known by name, number and
// place. The rest is read in the background: see Wait.
//
// It needs TCP and exactly one workspace, with view access. It subscribes to
// QLab's updates and turns on /alwaysReply, so replies to messages the app
// sends with Session.Send arrive in qlab.Options.OnMessage. A callback in
// those options that blocks also holds up the Model.
//
// ctx bounds only the opening. The Model lives until Close, until the
// workspace is closed, or until the session gives up reconnecting.
func Open(ctx context.Context, t qlab.Target, q qlab.Options, o Options) (*Model, error) {
	if t.Network != "tcp" {
		return nil, errors.New("model: needs TCP: a cue list can be too big for UDP")
	}
	if q.Scope == qlab.AllWorkspaces || q.Scope == qlab.NoWorkspace {
		return nil, errors.New("model: needs one workspace")
	}
	if o.Keys == nil {
		o.Keys = DefaultKeys
	}
	if o.Debounce <= 0 {
		o.Debounce = 100 * time.Millisecond
	}
	q.Require.View = true
	m := &Model{opts: o, extra: map[string][]string{},
		wake: make(chan struct{}, 1), poll: make(chan struct{}, 1), news: make(chan struct{}),
		ready: make(chan struct{}), first: make(chan struct{})}
	onState, onMessage := q.OnState, q.OnMessage
	q.OnState = func(s *qlab.Session, st qlab.State, err error) {
		m.onState(s, st)
		if onState != nil {
			onState(s, st, err)
		}
	}
	q.OnMessage = func(s *qlab.Session, msg osc.Message) {
		m.onMessage(s, msg)
		if onMessage != nil {
			onMessage(s, msg)
		}
	}
	s, err := qlab.Open(ctx, t, q)
	if err != nil {
		return nil, err
	}
	if err := m.start(ctx, s); err != nil {
		s.Close()
		return nil, err
	}
	return m, nil
}

// start loads the cue tree over s and leaves the Model running.
func (m *Model) start(ctx context.Context, s *qlab.Session) error {
	grants := s.Grants()
	if len(grants) == 0 {
		return cmp.Or(s.Err(), qlab.ErrNotConnected) // lost again already
	}
	m.sess, m.ws = s, grants[0].WorkspaceID
	first := &Snapshot{workspace: m.ws}
	if i := m.opts.Initial; i != nil {
		if i.workspace != m.ws {
			return fmt.Errorf("model: Options.Initial is of workspace %s, not %s", i.workspace, m.ws)
		}
		*first = *i
		first.status, first.playing = Offline, nil
	}
	m.snap.Store(first)
	select {
	case <-m.first:
	case <-s.Done():
		return s.Err()
	}
	done := make(chan error, 1)
	return m.await(ctx, done, func(w *work) {
		w.all, w.now, w.waiting = true, true, append(w.waiting, done)
		close(m.ready)
		go m.run()
	})
}

// Snapshot is the workspace as of now. It costs nothing to ask.
func (m *Model) Snapshot() *Snapshot { return m.snap.Load() }

// Session is the connection underneath, for anything the Model doesn't do.
func (m *Model) Session() *qlab.Session { return m.sess }

// Close ends the Model and its session.
func (m *Model) Close() error { return m.sess.Close() }

// Done is closed when the Model has ended.
func (m *Model) Done() <-chan struct{} { return m.sess.Done() }

// Err is nil while the Model lives, then why it ended: ErrWorkspaceClosed, or
// what qlab.Session.Err says.
func (m *Model) Err() error {
	err := m.sess.Err()
	if why := m.why.Load(); why != nil && errors.Is(err, qlab.ErrClosed) {
		return *why
	}
	return err
}

// end closes the session for a reason of the Model's own.
func (m *Model) end(why error) {
	m.why.CompareAndSwap(nil, &why)
	go m.sess.Close()
}

// Wait returns once the snapshot is Live: everything asked for has been read.
func (m *Model) Wait(ctx context.Context) error {
	done := make(chan error, 1)
	return m.await(ctx, done, func(w *work) { w.now, w.full = true, append(w.full, done) })
}

// Refresh reads cues again and returns once the snapshot has them. Without
// ids it reads everything again, settings included. It is only needed for what
// QLab sends no update for: an Audio cue's levels, or an audio patch that
// another OSC client renamed.
func (m *Model) Refresh(ctx context.Context, ids ...string) error {
	if len(ids) == 0 {
		done := make(chan error, 1)
		return m.await(ctx, done, func(w *work) { w.all, w.now, w.full = true, true, append(w.full, done) })
	}
	return m.wait(ctx, func(w *work) {
		for _, id := range ids {
			w.cue(id)
		}
	})
}

// Load reads some cues ahead of the background loading, with keys added to
// Options.Keys, and returns once the snapshot has them. The added properties
// stay up to date from then on. Cues that don't exist are ignored.
func (m *Model) Load(ctx context.Context, ids []string, keys ...string) error {
	return m.wait(ctx, func(w *work) {
		for _, id := range ids {
			w.more(id, keys)
			w.cue(id)
		}
	})
}

// Set changes one property of a cue in QLab and returns once the snapshot
// shows it. If QLab refuses, the error is qlabmsg.ErrFailed, or
// qlabmsg.ErrDenied without edit access.
func (m *Model) Set(ctx context.Context, id, key string, args ...any) error {
	if _, err := m.Do(ctx, "/cue_id/"+id+"/"+key, args...); err != nil {
		return err
	}
	return m.Refresh(ctx, id)
}

// Do sends a message to the workspace, such as "/go" or "/stop", and returns
// QLab's reply. The error includes a refusal, like Set's. path is what follows
// /workspace/{id}. The result shows up in the snapshot soon after.
//
// Some replies carry data. "/new" answers with the new cue's ID, which Refresh
// then brings into the snapshot:
//
//	r, err := m.Do(ctx, "/new", "memo")
//	...
//	var id string
//	err = r.Decode(&id)
//	err = m.Refresh(ctx, id)
//
// Every call counts: two equal ones in a row are spaced out, so that QLab
// doesn't take the second for a duplicate. To have it ignore a double press
// of GO instead, use Session.Send.
func (m *Model) Do(ctx context.Context, path string, args ...any) (qlabmsg.Reply, error) {
	r, err := m.ask(ctx, path, args...)
	poke(m.poll)
	if strings.HasPrefix(path, "/settings/") { // QLab doesn't announce all of these
		m.add(func(w *work) { w.settings = true })
	}
	return r, err
}

// Updates yields what changed from since to now, then every change until ctx
// or the Model ends. A nil since means from nothing, so that the first Update
// holds every cue. The first Update always comes, even if nothing changed.
//
// Each loop goes at its own pace: a slow one gets fewer, bigger updates. Any
// number can run at once, and the body may call any Model method.
func (m *Model) Updates(ctx context.Context, since *Snapshot) iter.Seq[Update] {
	return func(yield func(Update) bool) {
		last := cmp.Or(since, &Snapshot{})
		for first := true; ctx.Err() == nil; first = false {
			m.mu.Lock()
			s, news := m.snap.Load(), m.news
			m.mu.Unlock()
			u := Update{Snapshot: s, Changes: Diff(last, s), Settings: changedSettings(last, s), Playing: !samePlaying(last, s)}
			if first || len(u.Changes) > 0 || len(u.Settings) > 0 || u.Playing || s.status != last.status {
				if !yield(u) {
					return
				}
			}
			last = s
			select {
			case <-news:
				continue
			case <-ctx.Done():
				return
			case <-m.sess.Done():
			}
			if s.status == Offline {
				return
			}
			<-news // run has yet to publish that it's over
		}
	}
}

// add puts something on the to-do list.
func (m *Model) add(f func(*work)) {
	m.mu.Lock()
	if m.todo.empty() {
		m.since = time.Now()
	}
	f(&m.todo)
	m.mu.Unlock()
	poke(m.wake)
}

func poke(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// wait returns once a batch with what f adds is in the snapshot.
func (m *Model) wait(ctx context.Context, f func(*work)) error {
	done := make(chan error, 1)
	return m.await(ctx, done, func(w *work) { f(w); w.now, w.waiting = true, append(w.waiting, done) })
}

func (m *Model) await(ctx context.Context, done chan error, f func(*work)) error {
	m.add(f)
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-m.sess.Done():
		return m.Err()
	}
}

func (m *Model) onState(s *qlab.Session, st qlab.State) {
	m.mu.Lock()
	m.down = st != qlab.Connected
	m.mu.Unlock()
	switch st {
	case qlab.Connected:
		s.Send("/alwaysReply", 1)
		s.Send("/updates", 1) // before reading, so nothing is missed in between
		select {
		case <-m.first:
			m.add(func(w *work) { w.all, w.now = true, true })
		default: // Open does the first load
			close(m.first)
		}
	case qlab.Connecting:
		m.add(func(w *work) { w.now = true }) // so that run publishes Offline
	}
}

// onMessage puts QLab's updates on the to-do list. They only say where to
// look, not what changed.
func (m *Model) onMessage(s *qlab.Session, msg osc.Message) {
	rest, ok := strings.CutPrefix(msg.Address, "/update/workspace/")
	if !ok {
		return
	}
	select {
	case <-m.ready:
	case <-s.Done():
		return
	}
	if rest, ok = strings.CutPrefix(rest, m.ws); !ok {
		return
	}
	id, isCue := strings.CutPrefix(rest, "/cue_id/")
	list, isHead := strings.CutPrefix(rest, "/cueList/")
	switch {
	case rest == "/disconnect":
		m.end(ErrWorkspaceClosed)
	case rest == "":
		m.add(func(w *work) { w.tree, w.settings = true, true })
	case strings.HasPrefix(rest, "/settings"): // undocumented, so only a hint
		m.add(func(w *work) { w.settings = true })
	case id == "__root__": // undocumented: the lists changed, or just something playing
		m.add(func(w *work) { w.lists = true })
	case isCue:
		m.add(func(w *work) { w.cue(id) })
		poke(m.poll)
	case isHead:
		list, _ = strings.CutSuffix(list, "/playbackPosition")
		head := "none"
		if len(msg.Args) > 0 {
			head, _ = msg.Args[0].(string)
		}
		m.add(func(w *work) { w.head(list, head) })
		poke(m.poll)
	}
}

// How long QLab gets to answer. A big show's /cueLists is a big reply.
const (
	askTimeout  = 5 * time.Second
	treeTimeout = 30 * time.Second
)

// read asks for something below /workspace/{id} and decodes the answer.
func (m *Model) read(ctx context.Context, v any, path string, args ...any) error {
	r, err := m.ask(ctx, path, args...)
	if err != nil {
		return err
	}
	return r.Decode(v)
}

func (m *Model) ask(ctx context.Context, path string, args ...any) (qlabmsg.Reply, error) {
	timeout := askTimeout
	if path == "/cueLists" {
		timeout = treeTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	msg, err := m.sess.Request(ctx, "/workspace/"+m.ws+path, args...)
	if err != nil {
		return qlabmsg.Reply{}, err
	}
	r, err := qlabmsg.ParseReply(msg)
	return r, cmp.Or(err, r.Err())
}
