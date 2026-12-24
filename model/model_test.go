package model_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/model"
	"github.com/andreasvidhammer/qlabkit-go/qlab"
	"github.com/andreasvidhammer/qlabkit-go/qlabmsg"
)

// bg is a context that ends a test that hangs.
func bg(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// rig is a Model of a fake QLab, and an operator editing the same workspace.
type rig struct {
	t  *testing.T
	f  *fakeQLab
	m  *model.Model
	op *qlab.Session

	mu sync.Mutex
	up []model.Update // all since Open
}

// add puts a cue in the fake before it is served.
func add(f *fakeQLab, parent, id, typ, num string) *fakeCue {
	c := f.add(parent, -1, newCue(id, typ))
	c.p["number"] = num
	return c
}

// setup opens a Model of f and waits until it is live.
func setup(t *testing.T, f *fakeQLab, o model.Options) *rig {
	t.Helper()
	r := open(t, f, o)
	if err := r.m.Wait(bg(t)); err != nil {
		t.Fatal(err)
	}
	return r
}

func open(t *testing.T, f *fakeQLab, o model.Options) *rig {
	t.Helper()
	addr, err := f.serveOn()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.close)
	r := &rig{f: f, t: t}
	tg, _ := qlab.ParseTarget("tcp://" + addr)
	r.m, err = model.Open(bg(t), tg, qlab.Options{Scope: qlab.WorkspaceID(f.ws)}, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.m.Close() })
	from := r.m.Snapshot()
	go func() {
		for u := range r.m.Updates(context.Background(), from) {
			r.mu.Lock()
			r.up = append(r.up, u)
			r.mu.Unlock()
		}
	}()
	r.op, err = qlab.Open(bg(t), tg, qlab.Options{Scope: qlab.WorkspaceID(f.ws)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.op.Close() })
	r.op.Send("/alwaysReply", 1)
	return r
}

// show is a small workspace: list L with groups G1 (A, F) and G2, and cue M.
func show() *fakeQLab {
	f := newFake("WS")
	add(f, "", "L", "Cue List", "")
	add(f, "L", "G1", "Group", "10")
	add(f, "G1", "A", "Audio", "1")
	add(f, "G1", "F", "Fade", "2").p["cueTargetID"] = "A"
	add(f, "L", "G2", "Group", "20")
	add(f, "L", "M", "Memo", "3")
	return f
}

// do sends a message as the operator.
func (r *rig) do(a string, args ...any) {
	r.t.Helper()
	m, err := r.op.Request(bg(r.t), "/workspace/WS"+a, args...)
	if err == nil {
		var p qlabmsg.Reply
		p, err = qlabmsg.ParseReply(m)
		if err == nil {
			err = p.Err()
		}
	}
	if err != nil {
		r.t.Fatal(a, err)
	}
}

// changes says what the updates reported, such as "+X", "-X", "X moved name".
func (r *rig) changes() (out []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, u := range r.up {
		for _, c := range u.Changes {
			if c.Loaded && !c.Moved && len(c.Keys) == 0 {
				continue
			}
			switch {
			case c.Before == nil:
				out = append(out, "+"+c.After.ID)
			case c.After == nil:
				out = append(out, "-"+c.Before.ID)
			default:
				s := c.After.ID
				if c.Moved {
					s += " moved"
				}
				out = append(out, strings.TrimSpace(s+" "+strings.Join(c.Keys, ",")))
			}
		}
	}
	return
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(6 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatal("never: " + what)
}

func TestEdits(t *testing.T) {
	r := setup(t, show(), model.Options{})
	s0 := r.m.Snapshot()
	if s0.Len() != 6 || s0.Status() != model.Live {
		t.Fatal(s0.Len())
	}
	r.do("/cue_id/A/name", "Rain")
	eventually(t, "name", func() bool { return slices.Contains(r.changes(), "A listName,name") })
	if c, _ := s0.Cue("A"); c.Name() != "" {
		t.Fatal("old snapshot changed")
	}
	r.do("/move/A", 0, "G2")
	eventually(t, "move", func() bool { return slices.Contains(r.changes(), "A moved") })
	c, _ := r.m.Snapshot().Cue("A")
	if c.ParentID != "G2" || c.Name() != "Rain" {
		t.Fatal(c)
	}
	r.do("/delete_id/G2")
	eventually(t, "delete", func() bool {
		x := r.changes()
		return slices.Contains(x, "-A") && slices.Contains(x, "-G2") && slices.Contains(x, "F cueTargetID,listName")
	})
	r.do("/new", "memo", "M")
	eventually(t, "new", func() bool { return r.m.Snapshot().Len() == 5 })
	p, ok := r.m.Snapshot().Playhead("L")
	eventually(t, "head", func() bool { p, ok = r.m.Snapshot().Playhead("L"); return ok })
	t.Log(r.changes(), p.ID)
}

func TestSetLoadRefuse(t *testing.T) {
	r := setup(t, show(), model.Options{})
	at := time.Now()
	if err := r.m.Set(bg(t), "M", "notes", "hi"); err != nil {
		t.Fatal(err)
	}
	c, _ := r.m.Snapshot().Cue("M")
	if v, _ := model.Get[string](c, "notes"); v != "hi" {
		t.Fatal(v)
	}
	if err := r.m.Set(bg(t), "M", "notes", "hi"); err != nil { // no update from QLab
		t.Fatal(err)
	}
	t.Log("two sets", time.Since(at))
	if err := r.m.Set(bg(t), "M", "continueMode", 7); !errors.Is(err, qlabmsg.ErrFailed) {
		t.Fatal(err)
	}
	if _, ok := model.Get[float64](c, "rate"); ok {
		t.Fatal("rate loaded")
	}
	err := r.m.Load(bg(t), []string{"A"}, "rate")
	c, _ = r.m.Snapshot().Cue("A")
	if v, ok := model.Get[float64](c, "rate"); err != nil || !ok || v != 1 {
		t.Fatal(v, ok, err)
	}
	r.do("/cue_id/A/rate", float32(0.5)) // stays current
	eventually(t, "rate", func() bool { return slices.Contains(r.changes(), "A rate") })
}

func TestReconnectAndInitial(t *testing.T) {
	r := setup(t, show(), model.Options{})
	b, err := json.Marshal(r.m.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	r.f.edit(func(f *fakeQLab) []string { f.lookup("M").p["name"] = "missed"; return nil }) // no update sent
	r.f.dropConns()
	eventually(t, "resync", func() bool {
		return r.m.Snapshot().Status() == model.Live && slices.Contains(r.changes(), "M listName,name")
	})

	var old model.Snapshot
	if err := json.Unmarshal(b, &old); err != nil {
		t.Fatal(err)
	}
	if old.Len() != 6 || old.Status() == model.Live || len(model.Diff(&old, &old)) != 0 {
		t.Fatal("round trip")
	}
	m2, err := model.Open(bg(t), r.m.Session().Target(), qlab.Options{Scope: qlab.WorkspaceID("WS")},
		model.Options{Initial: &old})
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	if err := m2.Wait(bg(t)); err != nil {
		t.Fatal(err)
	}
	var u model.Update
	for u = range m2.Updates(bg(t), &old) {
		break
	}
	if len(u.Changes) != 1 || !slices.Equal(u.Changes[0].Keys, []string{"listName", "name"}) {
		t.Fatalf("%+v", u.Changes)
	}
}

func TestSlowLoopMerges(t *testing.T) {
	r := setup(t, show(), model.Options{Debounce: time.Millisecond})
	n := 0
	for u := range r.m.Updates(bg(t), nil) {
		if n++; n == 2 {
			if c, _ := u.Snapshot.Cue("M"); c.Name() != "19" {
				t.Fatal(c.Name())
			}
			return
		}
		for i := range 20 {
			if err := r.m.Set(bg(t), "M", "name", fmt.Sprint(i)); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// A cue disappears while the batch that renames another is being read.
func TestVanishMidBatch(t *testing.T) {
	f := show()
	var armed atomic.Bool
	f.hook = func(a string) {
		if strings.HasSuffix(a, "/cue_id/A/valuesForKeys") && armed.CompareAndSwap(true, false) {
			f.vanish("A")
		}
	}
	r := setup(t, f, model.Options{})
	armed.Store(true)
	f.edit(func(f *fakeQLab) []string {
		f.lookup("M").p["name"] = "kept"
		return []string{"/cue_id/A", "/cue_id/M"}
	})
	eventually(t, "both", func() bool {
		x := r.changes()
		return slices.Contains(x, "-A") && slices.Contains(x, "M listName,name")
	})
}

// Random operator edits; the model must end up equal to a fresh load.
func TestFuzzConverges(t *testing.T) {
	for seed := range int64(40) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rnd := rand.New(rand.NewSource(seed))
			r := setup(t, show(), model.Options{Debounce: 5 * time.Millisecond})
			for i := range 150 {
				s := r.m.Snapshot()
				var ids, groups []string
				for c := range s.All() {
					if c.ParentID != "" {
						ids = append(ids, c.ID)
					}
					if c.Type() == "Group" || c.Type() == "Cue List" {
						groups = append(groups, c.ID)
					}
				}
				pick := func(x []string) string { return x[rnd.Intn(len(x))] }
				var a string
				var args []any
				switch k := rnd.Intn(10); {
				case k < 3 || len(ids) < 3:
					a, args = "/new", []any{[]string{"memo", "group"}[rnd.Intn(2)], pick(groups)}
				case k < 6:
					a, args = "/move/"+pick(ids), []any{rnd.Intn(4), pick(groups)}
				case k < 7:
					a = "/delete_id/" + pick(ids)
				default:
					a, args = "/cue_id/"+pick(ids)+"/name", []any{fmt.Sprint("n", i)}
				}
				if _, err := r.op.Request(bg(t), "/workspace/WS"+a, args...); err != nil {
					t.Fatal(i, a, args, err)
				}
				if i == 75 && seed%2 == 0 {
					r.f.dropConns()
					r.op.Close()
					r.op, _ = qlab.Open(bg(t), r.m.Session().Target(), qlab.Options{Scope: qlab.WorkspaceID("WS")})
					t.Cleanup(func() { r.op.Close() })
					r.op.Send("/alwaysReply", 1)
				}
			}
			fresh, err := model.Open(bg(t), r.m.Session().Target(), qlab.Options{Scope: qlab.WorkspaceID("WS")}, model.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer fresh.Close()
			if err := fresh.Wait(bg(t)); err != nil {
				t.Fatal(err)
			}
			eventually(t, "converged", func() bool {
				s := r.m.Snapshot()
				return s.Status() == model.Live && len(model.Diff(s, fresh.Snapshot())) == 0 && s.Len() == fresh.Snapshot().Len()
			})
			// Replaying the reported changes must give the same set of cues.
			have := map[string]bool{"L": true, "G1": true, "A": true, "F": true, "G2": true, "M": true}
			eventually(t, "told", func() bool {
				h := map[string]bool{}
				for k := range have {
					h[k] = true
				}
				for _, c := range r.changes() {
					if c[0] == '+' {
						h[c[1:]] = true
					} else if c[0] == '-' {
						delete(h, c[1:])
					}
				}
				return len(h) == fresh.Snapshot().Len()
			})
		})
	}
}

func TestBigShow(t *testing.T) {
	f := newFake("WS")
	add(f, "", "L", "Cue List", "")
	for g := range 200 {
		add(f, "L", fmt.Sprint("G", g), "Group", fmt.Sprint(g))
		for c := range 14 {
			add(f, fmt.Sprint("G", g), fmt.Sprint("C", g, "-", c), "Audio", fmt.Sprint(g, ".", c))
		}
	}
	var n atomic.Int64
	f.hook = func(string) { n.Add(1) }
	at := time.Now()
	r := setup(t, f, model.Options{})
	t.Log("cues", r.m.Snapshot().Len(), "open", time.Since(at), "requests", n.Load())
	n.Store(0)
	at = time.Now()
	r.do("/move/C5-3", 0, "G9")
	eventually(t, "move", func() bool { return len(r.changes()) > 0 })
	t.Log("move seen after", time.Since(at), "requests", n.Load(), r.changes())
	b, _ := json.Marshal(r.m.Snapshot())
	t.Log("saved bytes", len(b))
}

func TestCallsInsideLoop(t *testing.T) {
	closed := make(chan struct{})
	r := setup(t, show(), model.Options{})
	m := r.m
	go func() {
		for u := range m.Updates(context.Background(), m.Snapshot()) {
			for _, c := range u.Changes {
				if c.After != nil && c.After.ID == "A" && slices.Contains(c.Keys, "name") {
					if err := m.Handle("M").Set(context.Background(), "notes", c.After.Name()); err != nil {
						t.Error(err)
					}
					m.Close()
					close(closed)
				}
			}
		}
	}()
	r.do("/cue_id/A/name", "x")
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("stuck")
	}
	eventually(t, "not live after close", func() bool { return r.m.Snapshot().Status() != model.Live })
	if err := r.m.Refresh(bg(t), "A"); !errors.Is(err, qlab.ErrClosed) {
		t.Fatal(err)
	}
}

func TestPropertyAppears(t *testing.T) {
	r := setup(t, show(), model.Options{Keys: []string{"sliceMarkers"}})
	r.f.edit(func(f *fakeQLab) []string {
		f.lookup("A").p["sliceMarkers"] = []int{1}
		return []string{"/cue_id/A"}
	})
	eventually(t, "marker", func() bool { return slices.Contains(r.changes(), "A sliceMarkers") })
	r.f.edit(func(f *fakeQLab) []string { delete(f.lookup("A").p, "sliceMarkers"); return []string{"/cue_id/A"} })
	eventually(t, "gone", func() bool { return len(r.changes()) == 2 })
}

func TestTreeOnly(t *testing.T) {
	f := show()
	addr, _ := f.serveOn()
	defer f.close()
	tg, _ := qlab.ParseTarget("tcp://" + addr)
	m, err := model.Open(bg(t), tg, qlab.Options{Scope: qlab.WorkspaceID("WS")}, model.Options{Keys: []string{}})
	if err != nil {
		t.Fatal(err)
	}
	c, _ := m.Snapshot().Cue("A")
	if _, ok := model.Get[string](c, "notes"); ok {
		t.Fatal("notes loaded")
	}
	m.Close()
}

// QLab answers one request at a time, 2 ms each.
func TestTreeFirst(t *testing.T) {
	f := newFake("WS")
	add(f, "", "L", "Cue List", "")
	for i := range 1000 {
		add(f, "L", fmt.Sprint("C", i), "Audio", fmt.Sprint(i))
	}
	var one sync.Mutex
	f.hook = func(string) { one.Lock(); time.Sleep(2 * time.Millisecond); one.Unlock() }
	at := time.Now()
	r := open(t, f, model.Options{})
	opened := time.Since(at)
	if s := r.m.Snapshot(); s.Status() == model.Live || s.Len() != 1001 {
		t.Fatal(s.Status(), s.Len())
	}
	at = time.Now()
	if err := r.m.Load(bg(t), []string{"C900", "C901"}, "rate"); err != nil {
		t.Fatal(err)
	}
	s := r.m.Snapshot()
	c, _ := s.Cue("C900")
	if _, ok := model.Get[float64](c, "rate"); !ok || s.Status() == model.Live {
		t.Fatal("not ahead of the rest", s.Status())
	}
	jump := time.Since(at)
	if err := r.m.Wait(bg(t)); err != nil || r.m.Snapshot().Status() != model.Live {
		t.Fatal(err)
	}
	t.Log("open", opened, "load jumped in", jump, "all", time.Since(at))
	eventually(t, "loaded reported", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		got := map[string]bool{}
		for _, u := range r.up {
			for _, c := range u.Changes {
				if c.Loaded {
					got[c.After.ID] = true
				}
			}
		}
		return len(got) > 900
	})
}

func TestTargetAndDescendants(t *testing.T) {
	f := show()
	f.lookup("F").p["targetMode"] = 0
	r := setup(t, f, model.Options{})
	if c, ok := r.m.Snapshot().Target("F"); !ok || c.ID != "A" {
		t.Fatal(c, ok)
	}
	f.edit(func(f *fakeQLab) []string { f.lookup("F").p["targetMode"] = 1; return []string{"/cue_id/F"} })
	eventually(t, "patch target", func() bool { _, ok := r.m.Snapshot().Target("F"); return !ok })
	n := 0
	for range r.m.Snapshot().Descendants("L") {
		n++
	}
	if n != 5 {
		t.Fatal(n)
	}
}

func TestSettings(t *testing.T) {
	const patches, missing = "/settings/audio/patchList", "/settings/audio/nope"
	type patch struct{ UniqueID, Name string }
	f := show()
	f.settings[patches] = []patch{{"P1", "Main"}}
	r := setup(t, f, model.Options{Settings: []string{patches, missing}})
	if v, ok := model.Setting[[]patch](r.m.Snapshot(), patches); !ok || v[0].Name != "Main" {
		t.Fatal(v, ok)
	}
	if _, ok := model.Setting[any](r.m.Snapshot(), missing); ok {
		t.Fatal("a refused setting has a value")
	}
	for _, update := range []string{"", "/settings/audio"} {
		r.f.edit(func(f *fakeQLab) []string {
			f.settings[patches] = []patch{{"P1", "Renamed" + update}}
			return []string{update}
		})
		eventually(t, "setting", func() bool {
			v, _ := model.Setting[[]patch](r.m.Snapshot(), patches)
			return v[0].Name == "Renamed"+update
		})
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if last := r.up[len(r.up)-1]; !slices.Equal(last.Settings, []string{patches}) || len(last.Changes) > 0 {
		t.Fatalf("%+v", last)
	}
}

// What one cue shows can depend on another, and QLab doesn't always say so.
func TestDependents(t *testing.T) {
	f := show()
	add(f, "G2", "S", "Start", "").p["cueTargetID"] = "F" // "start fade A", whatever A is called
	add(f, "", "C", "Cart", "")
	add(f, "C", "X", "Memo", "").p["cartPosition"] = []int{1, 1}
	r := setup(t, f, model.Options{Keys: append([]string{"cartPosition"}, model.DefaultKeys...)})
	cue := func(id string) model.Cue { c, _ := r.m.Snapshot().Cue(id); return c }

	r.do("/cue_id/A/name", "rain")
	eventually(t, "names", func() bool {
		return cue("F").DisplayName() == "fade rain" && cue("S").DisplayName() == "start fade rain"
	})
	was := cue("G1").Duration()
	r.do("/cue_id/F/preWait", 30)
	eventually(t, "duration", func() bool { return cue("G1").Duration() == was+30*time.Second })
	r.f.edit(func(f *fakeQLab) []string {
		f.lookup("X").p["cartPosition"] = []int{3, 3}
		return []string{"/cue_id/C"}
	})
	eventually(t, "cell", func() bool {
		at, _ := model.Get[[]int](cue("X"), "cartPosition")
		return slices.Equal(at, []int{3, 3})
	})
}

// Another OSC client can rename a patch without QLab saying so.
func TestUnannouncedSettings(t *testing.T) {
	const patches = "/settings/audio/patchList"
	f := show()
	f.settings[patches] = "old"
	r := setup(t, f, model.Options{Settings: []string{patches}})
	is := func(want string) func() bool {
		return func() bool { v, _ := model.Setting[string](r.m.Snapshot(), patches); return v == want }
	}
	quietly := func(v string) {
		r.f.edit(func(f *fakeQLab) []string { f.settings[patches] = v; return nil })
	}
	quietly("new")
	if err := r.m.Refresh(bg(t)); err != nil || !is("new")() || r.m.Snapshot().Status() != model.Live {
		t.Fatal(err, r.m.Snapshot().Status())
	}
	quietly("newer")
	if _, err := r.m.Do(bg(t), patches); err != nil { // stands in for setting one
		t.Fatal(err)
	}
	eventually(t, "newer", is("newer"))
}

// QLab says __root__ for every start and stop, which must not cost a big
// show's whole tree each time.
func TestPlayingKeepsTree(t *testing.T) {
	var trees atomic.Int32
	f := show()
	f.announces = true
	f.hook = func(a string) {
		if strings.HasSuffix(a, "/cueLists") {
			trees.Add(1)
		}
	}
	r := setup(t, f, model.Options{Playback: 20 * time.Millisecond})
	before := trees.Load()
	r.do("/cue_id/A/start")
	eventually(t, "playing", func() bool { return len(r.m.Snapshot().Playing()) == 1 })
	r.do("/stop")
	eventually(t, "stopped", func() bool { return len(r.m.Snapshot().Playing()) == 0 })
	if err := r.m.Refresh(bg(t), "A"); err != nil { // after whatever the updates asked for
		t.Fatal(err)
	}
	if n := trees.Load() - before; n > 0 {
		t.Errorf("read the tree %d times", n)
	}
}

// Closing the workspace, or QLab itself, must not end the Model: it goes on
// when the workspace is open again.
func TestWorkspaceReopened(t *testing.T) {
	t.Parallel()
	f := show()
	r := setup(t, f, model.Options{})
	f.edit(func(*fakeQLab) []string { return []string{"/disconnect"} })
	eventually(t, "offline", func() bool { return r.m.Snapshot().Status() == model.Offline })
	f.edit(func(f *fakeQLab) []string { f.lookup("M").p["name"] = "edited meanwhile"; return nil })
	eventually(t, "live", func() bool {
		c, _ := r.m.Snapshot().Cue("M")
		return r.m.Snapshot().Status() == model.Live && c.Name() == "edited meanwhile"
	})
}

func TestUpdatesLoop(t *testing.T) {
	r := setup(t, show(), model.Options{})
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			n, renamed, live := 0, false, true
			for u := range r.m.Updates(context.Background(), nil) {
				if n == 0 && len(u.Changes) != 6 {
					t.Error("first", len(u.Changes))
				}
				for _, c := range u.Changes {
					renamed = renamed || c.After.Name() == "x"
				}
				n, live = n+1, u.Snapshot.Status() == model.Live
			}
			if !renamed || live {
				t.Error(n, renamed, live)
			}
		})
	}
	time.Sleep(50 * time.Millisecond)
	r.do("/cue_id/A/name", "x")
	eventually(t, "x", func() bool { c, _ := r.m.Snapshot().Cue("A"); return c.Name() == "x" })
	time.Sleep(20 * time.Millisecond)
	r.m.Close()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("loops still running")
	}
}

func TestStatusAndDo(t *testing.T) {
	r := setup(t, show(), model.Options{})
	if _, err := r.m.Do(bg(t), "/stop"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.m.Do(bg(t), "/nonsense"); !errors.Is(err, qlabmsg.ErrFailed) {
		t.Fatal(err)
	}
	r.f.dropConns()
	seen := func() (out []model.Status) {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, u := range r.up {
			if st := u.Snapshot.Status(); len(out) == 0 || out[len(out)-1] != st {
				out = append(out, st)
			}
		}
		return
	}
	eventually(t, "offline, then live", func() bool {
		x := seen()
		i := slices.Index(x, model.Offline)
		return i >= 0 && x[len(x)-1] == model.Live
	})
	t.Log(seen())
}

// A loop may stop early, by break or by its context.
func TestLoopStops(t *testing.T) {
	r := setup(t, show(), model.Options{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		for range r.m.Updates(ctx, nil) {
		}
		close(done)
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("still running")
	}
}

func TestPlayback(t *testing.T) {
	for _, announces := range []bool{false, true} {
		t.Run(fmt.Sprint("announces=", announces), func(t *testing.T) {
			t.Parallel()
			f := show()
			f.announces = announces
			f.byID["A"].p["preWait"], f.byID["A"].p["duration"] = 0.4, 20.0
			every := 40 * time.Millisecond
			if announces {
				every = time.Hour // then only an update can tell
			}
			r := setup(t, f, model.Options{Playback: every})
			state := func(want model.PlayState) func() bool {
				return func() bool {
					p, ok := r.m.Snapshot().PlayingCue("A")
					return ok && p.State == want
				}
			}
			r.do("/cue_id/A/start")
			eventually(t, "waiting", state(model.Waiting))
			if p, _ := r.m.Snapshot().PlayingCue("A"); p.Duration != 400*time.Millisecond {
				t.Fatalf("%+v", p)
			}
			time.Sleep(450 * time.Millisecond)
			if announces { // nothing says that the pre-wait is over
				r.do("/cue_id/M/notes", "x")
			}
			eventually(t, "running", state(model.Running))

			r.mu.Lock()
			before := len(r.up)
			r.mu.Unlock()
			time.Sleep(300 * time.Millisecond)
			r.mu.Lock()
			if n := len(r.up) - before; n > 1 {
				t.Errorf("%d updates while nothing changed", n)
			}
			r.mu.Unlock()
			p, _ := r.m.Snapshot().PlayingCue("A")
			if e := p.ElapsedAt(time.Now()); e < 250*time.Millisecond || e > 5*time.Second || p.Duration != 20*time.Second {
				t.Errorf("elapsed %s of %s", e, p.Duration)
			}

			r.do("/cue_id/A/pause")
			eventually(t, "paused", state(model.Paused))
			p, _ = r.m.Snapshot().PlayingCue("A")
			if p.ElapsedAt(time.Now().Add(time.Hour)) != p.Elapsed {
				t.Error("a paused cue moves")
			}
			r.do("/cue_id/M/start")
			eventually(t, "two", func() bool { return len(r.m.Snapshot().Playing()) == 2 })
			if got := r.m.Snapshot().Playing(); got[0].CueID != "A" || got[1].CueID != "M" {
				t.Error("not in show order", got)
			}
			r.do("/stop")
			eventually(t, "stopped", func() bool { return len(r.m.Snapshot().Playing()) == 0 })
		})
	}
}

func TestPlaybackOffline(t *testing.T) {
	r := setup(t, show(), model.Options{Playback: 20 * time.Millisecond})
	r.do("/cue_id/A/start")
	playing := func() bool { return len(r.m.Snapshot().Playing()) == 1 }
	eventually(t, "playing", playing)
	b, err := json.Marshal(r.m.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	var saved model.Snapshot
	if err := json.Unmarshal(b, &saved); err != nil || len(saved.Playing()) > 0 {
		t.Fatal("saved what was playing", err)
	}
	r.f.dropConns()
	eventually(t, "playing again", func() bool { return r.m.Snapshot().Status() == model.Live && playing() })
	r.mu.Lock()
	for _, u := range r.up {
		if u.Snapshot.Status() == model.Offline && len(u.Snapshot.Playing()) > 0 {
			t.Error("claims to know what plays while offline")
		}
	}
	r.mu.Unlock()
	r.m.Close()
	eventually(t, "nothing after close", func() bool { return !playing() })
}

func TestElapsedAt(t *testing.T) {
	at := time.Now()
	p := model.Playing{Elapsed: time.Second, Duration: 3 * time.Second, At: at}
	for after, want := range map[time.Duration]time.Duration{
		-time.Second: time.Second, 0: time.Second, time.Second: 2 * time.Second, time.Minute: 3 * time.Second,
	} {
		if got := p.ElapsedAt(at.Add(after)); got != want {
			t.Errorf("after %s: %s, want %s", after, got, want)
		}
	}
	p.Duration = 0
	if got := p.ElapsedAt(at.Add(time.Minute)); got != 61*time.Second {
		t.Error("without a duration:", got)
	}
}

func TestHandle(t *testing.T) {
	r := setup(t, show(), model.Options{Playback: 20 * time.Millisecond})
	ctx, l, a := bg(t), r.m.Handle("L"), r.m.Handle("A")
	for what, err := range map[string]error{
		"name":     a.SetName(ctx, "Rain"),
		"number":   a.SetNumber(ctx, "99"),
		"notes":    a.SetNotes(ctx, "loud"),
		"playhead": l.SetPlayhead(ctx, "A"),
	} {
		if err != nil {
			t.Error(what, err)
		}
	}
	if c, ok := a.Cue(); !ok || c.Name() != "Rain" || c.Number() != "99" || c.Notes() != "loud" {
		t.Error(c)
	}
	if err := a.SetNumber(ctx, "10"); !errors.Is(err, qlabmsg.ErrFailed) {
		t.Error("taken number:", err)
	}
	if err := l.Go(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "GO", func() bool {
		s := r.m.Snapshot()
		_, playing := s.PlayingCue("A")
		next, _ := s.Playhead("L")
		return playing && next.ID == "F"
	})
	if err := errors.Join(a.Pause(ctx), a.Resume(ctx), a.Stop(ctx), a.Start(ctx), l.SetPlayhead(ctx, "")); err != nil {
		t.Error(err)
	}
	eventually(t, "no playhead", func() bool { _, ok := r.m.Snapshot().Playhead("L"); return !ok })
	r.do("/delete_id/A")
	eventually(t, "deleted", func() bool { _, ok := a.Cue(); return !ok })
}

// The connection drops while the rest is still loading.
func TestDropWhileLoading(t *testing.T) {
	f := newFake("WS")
	add(f, "", "L", "Cue List", "")
	for i := range 200 {
		add(f, "L", fmt.Sprint("C", i), "Audio", fmt.Sprint(i))
	}
	f.hook = func(string) { time.Sleep(time.Millisecond) }
	r := open(t, f, model.Options{})
	if r.m.Snapshot().Status() != model.Loading {
		t.Fatal(r.m.Snapshot().Status())
	}
	f.edit(func(f *fakeQLab) []string { f.lookup("C0").p["notes"] = "missed"; return nil })
	f.dropConns()
	if err := r.m.Wait(bg(t)); err != nil {
		t.Fatal(err)
	}
	for c := range r.m.Snapshot().All() {
		if _, ok := model.Get[string](c, "notes"); !ok {
			t.Fatal(c.ID, "never loaded")
		}
	}
	if c, _ := r.m.Snapshot().Cue("C0"); c.Notes() != "missed" {
		t.Fatal(c.Notes())
	}
}

func TestOpenFails(t *testing.T) {
	serve := func(f *fakeQLab) qlab.Target {
		addr, err := f.serveOn()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(f.close)
		tg, err := qlab.ParseTarget("tcp://" + addr)
		if err != nil {
			t.Fatal(err)
		}
		return tg
	}
	ok := serve(show())
	if _, err := model.Open(bg(t), qlab.Target{Network: "udp"}, qlab.Options{}, model.Options{}); err == nil {
		t.Error("UDP accepted")
	}
	for _, scope := range []qlab.Scope{qlab.AllWorkspaces, qlab.NoWorkspace} {
		if _, err := model.Open(bg(t), ok, qlab.Options{Scope: scope}, model.Options{}); err == nil {
			t.Error(scope, "accepted")
		}
	}
	other := setup(t, func() *fakeQLab { f := show(); f.ws = "OTHER"; return f }(), model.Options{}).m.Snapshot()
	if _, err := model.Open(bg(t), ok, qlab.Options{}, model.Options{Initial: other}); err == nil {
		t.Error("another workspace's snapshot accepted")
	}

	// The connection is lost for good before the tree has been read.
	f := show()
	f.hook = func(a string) {
		if strings.HasSuffix(a, "/cueLists") {
			f.close()
		}
	}
	if _, err := model.Open(context.Background(), serve(f), qlab.Options{ReconnectFor: -1}, model.Options{}); err == nil {
		t.Error("opened without a tree")
	}
}

// By default the Model follows the front workspace, but must not end or change
// shows because another one is in front after a reconnect.
func TestWaitsForItsWorkspace(t *testing.T) {
	t.Parallel()
	f := show()
	addr, err := f.serveOn()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.close)
	tg, _ := qlab.ParseTarget("tcp://" + addr)
	m, err := model.Open(bg(t), tg, qlab.Options{}, model.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	ours := f.ws
	f.edit(func(f *fakeQLab) []string { f.ws = "OTHER"; return nil })
	f.dropConns()
	time.Sleep(1500 * time.Millisecond) // longer than the first retry
	if m.Err() != nil || m.Snapshot().Status() != model.Offline || m.Snapshot().WorkspaceID() != ours {
		t.Fatal(m.Err(), m.Snapshot().Status(), m.Snapshot().WorkspaceID())
	}
	f.edit(func(f *fakeQLab) []string { f.ws = ours; return nil })
	eventually(t, "live", func() bool { return m.Snapshot().Status() == model.Live })
}

// The playhead moves, the connection drops before that update is handled, and
// it moves again before the reconnect.
func TestPlayheadAfterReconnect(t *testing.T) {
	t.Parallel()
	var trees atomic.Int32
	f := show()
	f.hook = func(a string) {
		if strings.HasSuffix(a, "/cueLists") {
			trees.Add(1)
		}
	}
	r := setup(t, f, model.Options{Debounce: 500 * time.Millisecond})
	before := trees.Load()
	r.f.edit(func(f *fakeQLab) []string { return f.setPlayhead(f.lookup("L"), "G1") })
	time.Sleep(50 * time.Millisecond)
	r.f.dropConns()
	r.f.edit(func(f *fakeQLab) []string { return f.setPlayhead(f.lookup("L"), "M") })
	// Not by status: a quick reconnect is offline too briefly to be seen.
	eventually(t, "reconnected", func() bool { return trees.Load() > before })
	if err := r.m.Wait(bg(t)); err != nil {
		t.Fatal(err)
	}
	if c, _ := r.m.Snapshot().Playhead("L"); c.ID != "M" {
		t.Errorf("the playhead is at %q, not M", c.ID)
	}
}

// When a read fails, the others of its batch must be over before the next one
// starts. Only the race detector sees this reliably.
func TestLoadWhileDisconnecting(t *testing.T) {
	t.Parallel()
	f := show()
	var ids []string
	for i := range 400 {
		ids = append(ids, fmt.Sprintf("X%03d", i))
		add(f, "L", ids[i], "Memo", "")
	}
	r := setup(t, f, model.Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for g := range 2 {
		wg.Go(func() {
			for i := 0; ctx.Err() == nil; i = (i + 10) % 360 {
				one, done := context.WithTimeout(ctx, 50*time.Millisecond)
				r.m.Load(one, ids[i:i+40], "rate", fmt.Sprint("k", g))
				done()
			}
		})
	}
	for ctx.Err() == nil {
		time.Sleep(137 * time.Millisecond)
		if r.m.Session().State() == qlab.Connected {
			f.dropConns()
		}
	}
	wg.Wait()
}

func TestDoReply(t *testing.T) {
	r := setup(t, show(), model.Options{})
	reply, err := r.m.Do(bg(t), "/new", "memo")
	if err != nil {
		t.Fatal(err)
	}
	var id string
	if err := reply.Decode(&id); err != nil {
		t.Fatal(err)
	}
	if err := r.m.Refresh(bg(t), id); err != nil {
		t.Fatal(err)
	}
	if c, ok := r.m.Snapshot().Cue(id); !ok || c.Type() != "Memo" {
		t.Fatalf("%q isn't in the snapshot: %+v", id, c)
	}
}

func TestCueJSON(t *testing.T) {
	r := setup(t, show(), model.Options{})
	c, _ := r.m.Snapshot().Cue("A")
	b, err := json.Marshal(map[string]any{"cue": c, "ptr": &c, "status": model.Live, "state": model.Paused})
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Cue, Ptr struct {
			ID, Parent string
			Props      map[string]any
		}
		Status, State string
	}
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got.Cue.ID != "A" || got.Cue.Parent != "G1" || got.Cue.Props["type"] != "Audio" || got.Ptr.Props["type"] != "Audio" ||
		got.Status != "live" || got.State != "paused" {
		t.Errorf("%s", b)
	}
	b, _ = json.Marshal(c)
	var back model.Cue
	if err := json.Unmarshal(b, &back); err != nil || back.Name() != c.Name() || back.ParentID != c.ParentID || back.PreWait() != c.PreWait() {
		t.Errorf("%v: %s came back as %+v", err, b, back)
	}
}

// An app that changes a Change must not change the Model's own cues.
func TestChangesAreCopies(t *testing.T) {
	r := setup(t, show(), model.Options{})
	for u := range r.m.Updates(bg(t), nil) {
		for _, c := range u.Changes {
			c.After.ID = "broken"
		}
		break
	}
	if c, ok := r.m.Snapshot().Cue("A"); !ok || c.ID != "A" {
		t.Fatal(c, ok)
	}
}
