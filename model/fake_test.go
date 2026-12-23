package model_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/osc"
)

const rootID = "__root__"

// fakeCue is one cue, list or cart. p holds its properties under QLab's keys.
type fakeCue struct {
	id     string
	p      map[string]any
	parent *fakeCue // nil for lists and carts
	kids   []*fakeCue
}

func (c *fakeCue) typ() string { return c.p["type"].(string) }

func (c *fakeCue) container() bool {
	t := c.typ()
	return t == "Group" || t == "Cue List" || t == "Cart"
}

type conn struct {
	c           net.Conn
	mu          sync.Mutex
	updates     atomic.Bool // read by other connections' handlers in emit
	alwaysReply bool
	last        []byte
	lastAt      time.Time
}

func (k *conn) write(addr string, args ...any) {
	pkt, err := osc.Encode(addr, args...)
	if err != nil {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.c.Write(osc.SlipEncode(pkt))
}

// fakeQLab is an in-memory QLab with one open workspace, served over TCP. It
// answers the messages a Model sends and sends the updates QLab 5.6 was seen
// to send.
type fakeQLab struct {
	ws string
	// settings are the replies to workspace settings, by address.
	settings map[string]any
	// announces makes a cue that starts, pauses or stops send updates, for
	// itself, the root and its list, as QLab 5.6.6 does.
	announces bool

	// hook, if set, sees every message first, and may sleep to answer late.
	// Set it before serving.
	hook func(addr string)

	mu      sync.Mutex
	lists   []*fakeCue
	byID    map[string]*fakeCue
	current string
	played  map[string]play
	seq     int
	conns   []*conn
	ln      net.Listener
}

func newFake(ws string) *fakeQLab {
	return &fakeQLab{ws: ws, settings: map[string]any{}, byID: map[string]*fakeCue{}, played: map[string]play{}}
}

// play is a cue's clock, pre-wait included. While paused it stands at before.
type play struct {
	since  time.Time
	before time.Duration
	paused bool
}

func (p play) elapsed() time.Duration {
	if p.paused {
		return p.before
	}
	return p.before + time.Since(p.since)
}

// transport starts a cue, or stops, pauses or resumes what plays in it, and
// returns the updates to send.
func (f *fakeQLab) transport(c *fakeCue, action string) (updates []string) {
	p, playing := f.played[c.id]
	switch {
	case action == "start":
		f.played[c.id] = play{since: time.Now()}
	case action == "stop" && playing:
		delete(f.played, c.id)
	case action == "pause" && playing && !p.paused:
		f.played[c.id] = play{before: p.elapsed(), paused: true}
	case action == "resume" && playing && p.paused:
		f.played[c.id] = play{since: time.Now(), before: p.before}
	default:
		playing = false
	}
	if f.announces && (playing || action == "start") {
		updates = append(updates, cueUpdate(c.id), cueUpdate(rootID), cueUpdate(f.listOf(c).id))
	}
	if action != "start" {
		for _, k := range c.kids {
			updates = append(updates, f.transport(k, action)...)
		}
	}
	return updates
}

// serveOn listens on loopback and returns the address to dial.
func (f *fakeQLab) serveOn() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	f.ln = ln
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			k := &conn{c: c}
			f.mu.Lock()
			f.conns = append(f.conns, k)
			f.mu.Unlock()
			go f.serve(k)
		}
	}()
	return ln.Addr().String(), nil
}

func (f *fakeQLab) close() {
	if f.ln != nil {
		f.ln.Close()
	}
	f.dropConns()
}

// dropConns closes every client connection.
func (f *fakeQLab) dropConns() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, k := range f.conns {
		k.c.Close()
	}
	f.conns = nil
}

func (f *fakeQLab) serve(k *conn) {
	defer k.c.Close()
	var slip osc.SlipDecoder
	buf := make([]byte, 65536)
	for {
		n, err := k.c.Read(buf)
		if err != nil {
			return
		}
		for _, pkt := range slip.Feed(buf[:n]) {
			// QLab ignores a message identical to the previous one within 100ms.
			if bytes.Equal(pkt, k.last) && time.Since(k.lastAt) < 100*time.Millisecond {
				continue
			}
			k.last, k.lastAt = append([]byte(nil), pkt...), time.Now()
			ms, err := osc.Decode(pkt)
			if err != nil || len(ms) == 0 {
				continue
			}
			f.handle(k, ms[0])
		}
	}
}

// reply sends QLab's JSON reply. Data nil with ok status is sent only when
// the client asked for /alwaysReply, as QLab does for setters and actions.
func (f *fakeQLab) reply(k *conn, m osc.Message, status string, data any, always bool) {
	if always && !k.alwaysReply {
		return
	}
	body := map[string]any{"address": m.Address, "status": status}
	if m.Address == "/connect" || strings.HasPrefix(m.Address, "/workspace/") {
		body["workspace_id"] = f.ws
	}
	if data != nil {
		body["data"] = data
	}
	b, _ := json.Marshal(body)
	k.write("/reply"+m.Address, string(b))
}

func argString(m osc.Message, i int) (string, bool) {
	if i >= len(m.Args) {
		return "", false
	}
	switch v := m.Args[i].(type) {
	case string:
		return v, true
	case int32:
		return strconv.Itoa(int(v)), true
	case float32:
		return strconv.FormatFloat(float64(v), 'f', -1, 32), true
	}
	return "", false
}

func argNumber(m osc.Message, i int) (float64, bool) {
	if i >= len(m.Args) {
		return 0, false
	}
	switch v := m.Args[i].(type) {
	case int32:
		return float64(v), true
	case float32:
		return float64(v), true
	case bool:
		if v {
			return 1, true
		}
		return 0, true
	case string:
		n, err := strconv.ParseFloat(v, 64)
		return n, err == nil
	}
	return 0, false
}

func (f *fakeQLab) handle(k *conn, m osc.Message) {
	addr := m.Address
	if f.hook != nil {
		f.hook(addr)
	}
	switch addr {
	case "/alwaysReply":
		n, ok := argNumber(m, 0)
		if !ok {
			f.reply(k, m, "ok", k.alwaysReply, false)
			return
		}
		k.alwaysReply = n != 0
		f.reply(k, m, "ok", nil, true)
		return
	case "/updates":
		n, ok := argNumber(m, 0)
		if !ok {
			f.reply(k, m, "ok", k.updates.Load(), false)
			return
		}
		k.updates.Store(n != 0)
		f.reply(k, m, "ok", nil, true)
		return
	case "/connect": // the front workspace
		f.reply(k, m, "ok", "ok:view|edit|control", false)
		return
	case "/version":
		f.reply(k, m, "ok", "5.6.2", false)
		return
	}
	rel, ok := strings.CutPrefix(addr, "/workspace/"+f.ws)
	if !ok {
		f.reply(k, m, "error", nil, false)
		return
	}
	f.mu.Lock()
	status, data, always, updates := f.workspace(rel, m)
	f.mu.Unlock()
	f.reply(k, m, status, data, always && status == "ok")
	// Updates follow the reply, as in QLab.
	if len(updates) > 0 {
		f.emit(updates...)
	}
}

// emit sends updates (paths below /update/workspace/{ws}, "" for the bare
// workspace update) to every subscribed connection.
func (f *fakeQLab) emit(paths ...string) {
	f.mu.Lock()
	conns := slices.Clone(f.conns)
	f.mu.Unlock()
	for _, k := range conns {
		if !k.updates.Load() {
			continue
		}
		for _, p := range paths {
			addr, arg, hasArg := strings.Cut(p, " ")
			if hasArg {
				k.write("/update/workspace/"+f.ws+addr, arg)
			} else {
				k.write("/update/workspace/" + f.ws + addr)
			}
		}
	}
}

func cueUpdate(id string) string { return "/cue_id/" + id }

// workspace handles a workspace-relative address with f.mu held. It returns
// the reply status and data, whether the reply is only sent under
// /alwaysReply, and the updates to emit.
func (f *fakeQLab) workspace(rel string, m osc.Message) (status string, data any, always bool, updates []string) {
	switch {
	case rel == "/connect":
		return "ok", "ok:view|edit|control", false, nil
	case rel == "/thump":
		return "ok", "thump", false, nil
	case strings.HasPrefix(rel, "/settings/"):
		if v, ok := f.settings[rel]; ok {
			return "ok", v, false, nil
		}
		return "error", nil, false, nil
	case rel == "/cueLists":
		return "ok", f.summaries(f.lists, true), false, nil
	case rel == "/cueLists/uniqueIDs/shallow":
		return "ok", idList(f.lists), false, nil
	case rel == "/new":
		return f.create(m)
	case rel == "/runningOrPausedCues/uniqueIDs/shallow":
		var cs []*fakeCue
		for _, id := range slices.Sorted(maps.Keys(f.played)) {
			cs = append(cs, f.byID[id])
		}
		return "ok", idList(cs), false, nil
	case rel == "/go":
		l := f.byID[f.current]
		if l == nil {
			return "ok", nil, true, nil
		}
		return "ok", nil, true, f.goList(l)
	case rel == "/stop":
		for _, l := range f.lists {
			updates = append(updates, f.transport(l, "stop")...)
		}
		return "ok", nil, true, updates
	case strings.HasPrefix(rel, "/move/"):
		return f.move(strings.TrimPrefix(rel, "/move/"), m)
	case strings.HasPrefix(rel, "/delete_id/"):
		return f.remove(strings.TrimPrefix(rel, "/delete_id/"))
	case strings.HasPrefix(rel, "/cue_id/"):
		id, key, _ := strings.Cut(strings.TrimPrefix(rel, "/cue_id/"), "/")
		c, ok := f.byID[id]
		if !ok {
			return "error", nil, false, nil
		}
		return f.cue(c, key, m)
	}
	return "error", nil, false, nil
}

func idList(cs []*fakeCue) []map[string]string {
	out := make([]map[string]string, len(cs))
	for i, c := range cs {
		out[i] = map[string]string{"uniqueID": c.id}
	}
	return out
}

func (f *fakeQLab) summaries(cs []*fakeCue, deep bool) []map[string]any {
	out := make([]map[string]any, 0, len(cs))
	for _, c := range cs {
		s := map[string]any{"uniqueID": c.id, "number": c.p["number"], "name": c.p["name"],
			"listName": f.listName(c), "type": c.typ(), "colorName": c.p["colorName"],
			"colorName/live": c.p["colorName"], "flagged": c.p["flagged"], "armed": c.p["armed"]}
		if deep && c.container() {
			s["cues"] = f.summaries(c.kids, true)
		}
		out = append(out, s)
	}
	return out
}

func (f *fakeQLab) listName(c *fakeCue) string {
	if n := c.p["name"].(string); n != "" {
		return n
	}
	if id, _ := c.p["cueTargetID"].(string); f.byID[id] != nil && id != c.id {
		return strings.ToLower(c.typ()) + " " + f.listName(f.byID[id])
	}
	return strings.ToLower(c.typ())
}

// value computes a readable property.
func (f *fakeQLab) value(c *fakeCue, key string) (any, bool) {
	switch key {
	case "uniqueID":
		return c.id, true
	case "colorName/live":
		return c.p["colorName"], true
	case "listName":
		return f.listName(c), true
	case "parent":
		if c.parent == nil {
			return rootID, true
		}
		return c.parent.id, true
	case "playheadID", "playbackPositionID":
		if c.parent != nil {
			return nil, false
		}
		if p, _ := c.p["playheadID"].(string); p != "" {
			return p, true
		}
		return "none", true
	case "isRunning":
		p, ok := f.played[c.id]
		return ok && !p.paused, true
	case "isPaused":
		p, ok := f.played[c.id]
		return ok && p.paused, true
	case "preWaitElapsed", "actionElapsed":
		var since float64
		if p, ok := f.played[c.id]; ok {
			since = p.elapsed().Seconds()
		}
		pw, _ := c.p["preWait"].(float64)
		if key == "preWaitElapsed" {
			return min(since, pw), true
		}
		return max(since-pw, 0), true
	case "currentDuration":
		return f.value(c, "duration")
	case "duration":
		if c.typ() == "Group" { // as a timeline
			longest := 0.0
			for _, k := range c.kids {
				v, _ := f.value(k, "duration")
				d, _ := v.(float64)
				longest = max(longest, k.p["preWait"].(float64)+d)
			}
			return longest, true
		}
	}
	v, ok := c.p[key]
	return v, ok
}

var targeting = []string{"Fade", "Start", "Stop", "Pause", "Load", "Reset", "Devamp", "GoTo", "Target", "Arm", "Disarm"}

func (f *fakeQLab) cue(c *fakeCue, key string, m osc.Message) (string, any, bool, []string) {
	switch key {
	case "valuesForKeys":
		raw, _ := argString(m, 0)
		var keys []string
		if json.Unmarshal([]byte(raw), &keys) != nil {
			return "error", nil, false, nil
		}
		out := map[string]any{}
		for _, k := range keys {
			if v, ok := f.value(c, k); ok {
				out[k] = v
			}
		}
		return "ok", out, false, nil
	case "children/uniqueIDs/shallow":
		return "ok", idList(c.kids), false, nil
	case "playheadID":
		if c.parent != nil {
			return "error", nil, false, nil
		}
		if id, ok := argString(m, 0); ok {
			if c.typ() == "Cart" {
				return "error", nil, false, nil
			}
			switch id {
			case "none":
				id = ""
			case "next", "previous":
				id = f.step(c, id == "next")
			default:
				if t := f.byID[id]; t == nil || f.listOf(t) != c {
					return "error", nil, false, nil
				}
			}
			return "ok", nil, true, f.setPlayhead(c, id)
		}
	case "go":
		if c.typ() == "Cart" {
			return "error", nil, false, nil
		}
		l := f.listOf(c)
		if l.typ() == "Cart" {
			return "error", nil, false, nil
		}
		if c != l {
			l.p["playheadID"] = c.id
		}
		return "ok", nil, true, f.goList(l)
	case "start", "stop", "pause", "resume":
		return "ok", nil, true, f.transport(c, key)
	}
	if len(m.Args) == 0 {
		v, ok := f.value(c, key)
		if !ok {
			return "error", nil, false, nil
		}
		return "ok", v, false, nil
	}
	// Setters.
	cur, settable := c.p[key]
	if !settable || key == "type" {
		return "error", nil, false, nil
	}
	switch key {
	case "cueTargetID":
		id, _ := argString(m, 0)
		switch {
		case id == "" || id == "none":
			id = ""
		case f.byID[id] == nil || !slices.Contains(targeting, c.typ()):
			return "error", nil, false, nil
		}
		c.p[key] = id
	case "continueMode":
		n, ok := argNumber(m, 0)
		if !ok || n < 0 || n > 2 {
			return "error", nil, false, nil
		}
		c.p[key] = int(n)
	case "number":
		s, _ := argString(m, 0)
		for _, o := range f.byID {
			if o != c && s != "" && o.p["number"] == s {
				return "error", nil, false, nil
			}
		}
		c.p[key] = s
	default:
		switch cur.(type) {
		case string:
			s, _ := argString(m, 0)
			c.p[key] = s
		case bool:
			n, ok := argNumber(m, 0)
			if !ok {
				return "error", nil, false, nil
			}
			c.p[key] = n != 0
		case int:
			n, ok := argNumber(m, 0)
			if !ok {
				return "error", nil, false, nil
			}
			c.p[key] = int(n)
		default:
			n, ok := argNumber(m, 0)
			if !ok {
				return "error", nil, false, nil
			}
			c.p[key] = n
		}
	}
	if c.p[key] == cur {
		return "ok", nil, true, nil // QLab sends no update when nothing changed
	}
	return "ok", nil, true, []string{cueUpdate(c.id)}
}

// goList starts a list's standby cue and stands by the next one, as GO does
// (ignoring auto-continue). It returns the updates to send.
func (f *fakeQLab) goList(l *fakeCue) []string {
	id, _ := l.p["playheadID"].(string)
	if id == "" {
		return nil
	}
	return append(f.transport(f.byID[id], "start"), f.setPlayhead(l, f.step(l, true))...)
}

// step returns the cue after (or before) a list's playhead among its
// siblings, "" past either end.
func (f *fakeQLab) step(l *fakeCue, next bool) string {
	cur := f.byID[l.p["playheadID"].(string)]
	if cur == nil {
		if next && len(l.kids) > 0 {
			return l.kids[0].id
		}
		return ""
	}
	sibs := cur.parent.kids
	i := slices.Index(sibs, cur)
	if next {
		i++
	} else {
		i--
	}
	if i < 0 || i >= len(sibs) {
		return ""
	}
	return sibs[i].id
}

func (f *fakeQLab) setPlayhead(l *fakeCue, id string) []string {
	l.p["playheadID"] = id
	if id != "" {
		id = " " + id
	}
	return []string{"/cueList/" + l.id + "/playbackPosition" + id}
}

func (f *fakeQLab) listOf(c *fakeCue) *fakeCue {
	for c.parent != nil {
		c = c.parent
	}
	return c
}

func (f *fakeQLab) newID() string {
	f.seq++
	return fmt.Sprintf("CUE-%04d", f.seq)
}

func (f *fakeQLab) nextNumber() string {
	for n := 1; ; n++ {
		s := strconv.Itoa(n)
		taken := false
		for _, c := range f.byID {
			if c.p["number"] == s {
				taken = true
				break
			}
		}
		if !taken {
			return s
		}
	}
}

var typeNames = map[string]string{"audio": "Audio", "fade": "Fade", "group": "Group", "memo": "Memo", "list": "Cue List"}

// newCue builds a cue of a QLab type name ("Audio", "Cue List", ...) with
// QLab's defaults. It is not attached; see add.
func newCue(id, typ string) *fakeCue {
	c := &fakeCue{id: id, p: map[string]any{"type": typ, "number": "", "name": "", "notes": "",
		"colorName": "none", "flagged": false, "armed": true, "preWait": 0.0, "postWait": 0.0,
		"continueMode": 0, "isBroken": false, "isWarning": false}}
	switch typ {
	case "Audio":
		c.p["duration"], c.p["fileTarget"], c.p["rate"] = 0.0, "", 1.0
	case "Fade":
		c.p["duration"], c.p["cueTargetID"], c.p["targetMode"] = 5.0, "", 0
	case "Group", "Cue List":
		c.p["mode"] = 1
	}
	return c
}

// add attaches c under parent ("" for a new list or cart) at index (-1 to
// append), without sending updates. Use it to set up a workspace.
func (f *fakeQLab) add(parent string, index int, c *fakeCue) *fakeCue {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attach(parent, index, c)
	return c
}

func (f *fakeQLab) attach(parent string, index int, c *fakeCue) {
	f.byID[c.id] = c
	if parent == "" {
		c.parent = nil
		f.lists = insertAt(f.lists, index, c)
		if f.current == "" && c.typ() == "Cue List" {
			f.current = c.id
		}
		return
	}
	p := f.byID[parent]
	c.parent = p
	p.kids = insertAt(p.kids, index, c)
}

func insertAt(s []*fakeCue, i int, c *fakeCue) []*fakeCue {
	if i < 0 || i > len(s) {
		i = len(s)
	}
	return slices.Insert(s, i, c)
}

func (f *fakeQLab) detach(c *fakeCue) (parent string) {
	if c.parent == nil {
		f.lists = slices.DeleteFunc(f.lists, func(x *fakeCue) bool { return x == c })
		return ""
	}
	p := c.parent
	p.kids = slices.DeleteFunc(p.kids, func(x *fakeCue) bool { return x == c })
	return p.id
}

// edit runs fn with the workspace locked, then emits updates, as an operator
// editing in QLab would cause.
func (f *fakeQLab) edit(fn func(f *fakeQLab) []string) {
	f.mu.Lock()
	updates := fn(f)
	f.mu.Unlock()
	f.emit(updates...)
}

// lookup returns a cue by id while f.mu is held (inside edit).
func (f *fakeQLab) lookup(id string) *fakeCue { return f.byID[id] }

func (f *fakeQLab) create(m osc.Message) (string, any, bool, []string) {
	name, _ := argString(m, 0)
	typ, ok := typeNames[strings.ToLower(name)]
	if !ok {
		return "error", nil, false, nil
	}
	c := newCue(f.newID(), typ)
	if typ == "Cue List" || typ == "Cart" {
		f.attach("", -1, c)
		return "ok", c.id, false, []string{cueUpdate(c.id), cueUpdate(rootID), ""}
	}
	c.p["number"] = f.nextNumber()
	after, ok := argString(m, 1)
	if !ok {
		after = f.current // QLab inserts into the current list
	}
	ref := f.byID[after]
	if ref == nil {
		return "error", nil, false, nil
	}
	var parent *fakeCue
	index := -1
	if ref.parent == nil { // a list or cart: append into it
		parent = ref
	} else {
		parent = ref.parent
		index = slices.Index(parent.kids, ref) + 1
	}
	f.attach(parent.id, index, c)
	list := f.listOf(c)
	list.p["playheadID"] = c.id // the new cue is selected, and selection is playhead
	return "ok", c.id, false, []string{
		"/cueList/" + list.id + "/playbackPosition " + c.id,
		cueUpdate(parent.id), cueUpdate(rootID), cueUpdate(c.id)}
}

func (f *fakeQLab) move(id string, m osc.Message) (string, any, bool, []string) {
	c := f.byID[id]
	n, ok := argNumber(m, 0)
	if c == nil || !ok || c.parent == nil {
		return "error", nil, false, nil
	}
	dest := c.parent
	if pid, ok := argString(m, 1); ok {
		dest = f.byID[pid]
	}
	if dest == nil || !dest.container() {
		return "error", nil, false, nil
	}
	for a := dest; a != nil; a = a.parent {
		if a == c {
			return "error", nil, false, nil // into itself
		}
	}
	from := f.detach(c)
	f.attach(dest.id, int(n), c)
	idx := slices.Index(dest.kids, c)
	updates := []string{cueUpdate(dest.id)}
	if from != dest.id {
		updates = append(updates, cueUpdate(from))
	}
	// QLab's /move reply is the only one that answers with data under alwaysReply.
	return "ok", map[string]any{"index": idx, "parent_cue_id": dest.id}, false, updates
}

func (f *fakeQLab) remove(id string) (string, any, bool, []string) {
	c := f.byID[id]
	if c == nil {
		return "error", nil, false, nil
	}
	updates := []string{cueUpdate(c.id)}
	var drop func(*fakeCue)
	drop = func(x *fakeCue) {
		delete(f.byID, x.id)
		delete(f.played, x.id)
		for _, k := range x.kids {
			drop(k)
		}
	}
	from := f.detach(c)
	drop(c)
	// A list whose standby cue is gone stands by nothing.
	for _, l := range f.lists {
		if p, _ := l.p["playheadID"].(string); p != "" && f.byID[p] == nil {
			updates = append(updates, f.setPlayhead(l, "")...)
		}
	}
	for _, o := range f.byID {
		if t, _ := o.p["cueTargetID"].(string); t != "" && f.byID[t] == nil {
			o.p["cueTargetID"] = ""
			updates = append(updates, cueUpdate(o.id))
		}
	}
	if from == "" {
		updates = append(updates, cueUpdate(rootID), "")
	} else {
		updates = append(updates, cueUpdate(from))
	}
	return "ok", nil, true, updates
}

// vanish removes a cue without an update.
func (f *fakeQLab) vanish(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.detach(f.byID[id])
	delete(f.byID, id)
}
