// Package model keeps a live, in-memory copy of one QLab workspace.
package model

import (
	"bytes"
	"cmp"
	"encoding/json"
	"iter"
	"maps"
	"slices"
	"time"
)

// Cue is one cue, cue list or cart, as it was when its Snapshot was taken.
//
// In JSON it is {"id", "parent", "index", "props"}. props holds every loaded
// property by QLab's own key, such as "name" and "preWait", with QLab's own
// value: seconds, not a time.Duration. null means the cue doesn't have it.
type Cue struct {
	ID       string
	ParentID string // "" for lists and carts
	Index    int    // position among its siblings

	// props holds everything else as QLab sent it, by QLab's own key.
	props    map[string]json.RawMessage
	children []string
}

func (c Cue) Type() string   { v, _ := Get[string](c, "type"); return v }
func (c Cue) Number() string { v, _ := Get[string](c, "number"); return v }
func (c Cue) Name() string   { v, _ := Get[string](c, "name"); return v }
func (c Cue) Notes() string  { v, _ := Get[string](c, "notes"); return v }
func (c Cue) Armed() bool    { v, _ := Get[bool](c, "armed"); return v }
func (c Cue) Flagged() bool  { v, _ := Get[bool](c, "flagged"); return v }
func (c Cue) Broken() bool   { v, _ := Get[bool](c, "isBroken"); return v }

// These, Notes and Broken come with DefaultKeys, and are zero until loaded.
func (c Cue) PreWait() time.Duration  { return seconds(c, "preWait") }
func (c Cue) PostWait() time.Duration { return seconds(c, "postWait") }
func (c Cue) Duration() time.Duration { return seconds(c, "duration") }

func seconds(c Cue, key string) time.Duration {
	v, _ := Get[float64](c, key)
	return duration(v)
}

func duration(seconds float64) time.Duration {
	return time.Duration(seconds * float64(time.Second))
}

// DisplayName is what QLab's own cue list shows: the name, or a default one.
func (c Cue) DisplayName() string {
	v, _ := Get[string](c, "listName")
	return cmp.Or(v, c.Name())
}

// Get reads one property, such as "preWait". ok is false if it isn't loaded,
// the cue doesn't have it, or it isn't a T.
func Get[T any](c Cue, key string) (v T, ok bool) {
	raw, ok := c.props[key]
	if !ok || string(raw) == "null" {
		return v, false
	}
	if b, isBool := any(&v).(*bool); isBool {
		return v, (*flag)(b).UnmarshalJSON(raw) == nil
	}
	return v, json.Unmarshal(raw, &v) == nil
}

// flag is a bool that QLab may also send as 0 or 1.
type flag bool

func (f *flag) UnmarshalJSON(b []byte) error {
	switch string(b) {
	case "1":
		*f = true
		return nil
	case "0":
		*f = false
		return nil
	}
	return json.Unmarshal(b, (*bool)(f))
}

// cueJSON is what an app sees of a Cue in JSON.
type cueJSON struct {
	ID       string                     `json:"id"`
	ParentID string                     `json:"parent,omitempty"`
	Index    int                        `json:"index"`
	Props    map[string]json.RawMessage `json:"props"`
}

func (c Cue) MarshalJSON() ([]byte, error) {
	return json.Marshal(cueJSON{c.ID, c.ParentID, c.Index, c.props})
}

// UnmarshalJSON reads what MarshalJSON wrote.
func (c *Cue) UnmarshalJSON(b []byte) error {
	var j cueJSON
	if err := json.Unmarshal(b, &j); err != nil {
		return err
	}
	*c = Cue{ID: j.ID, ParentID: j.ParentID, Index: j.Index, props: j.Props}
	return nil
}

func (c *Cue) equal(o *Cue) bool {
	return c.ParentID == o.ParentID && c.Index == o.Index && slices.Equal(c.children, o.children) &&
		maps.EqualFunc(c.props, o.props, func(a, b json.RawMessage) bool { return bytes.Equal(a, b) })
}

// Status says how far a Snapshot can be trusted to match QLab.
type Status int

const (
	Offline Status = iota // not connected: reconnecting, ended, or read from disk
	Loading               // connected, with some properties still to be read
	Live                  // connected, and everything asked for has been read
)

func (s Status) String() string { return [...]string{"offline", "loading", "live"}[s] }

// MarshalText makes Status encode as its name in JSON.
func (s Status) MarshalText() ([]byte, error) { return []byte(s.String()), nil }

// Snapshot is the whole workspace at one moment. It never changes, so it may
// be kept and read from any goroutine.
type Snapshot struct {
	workspace string
	status    Status
	at        time.Time
	lists     []string
	cues      map[string]*Cue // never modified once published
	settings  map[string]json.RawMessage
	playing   map[string]Playing
}

func (s *Snapshot) WorkspaceID() string { return s.workspace }
func (s *Snapshot) Status() Status      { return s.status }
func (s *Snapshot) Time() time.Time     { return s.at }
func (s *Snapshot) Len() int            { return len(s.cues) }

// Cue finds a cue, list or cart by its uniqueID.
func (s *Snapshot) Cue(id string) (Cue, bool) {
	if c := s.cues[id]; c != nil {
		return *c, true
	}
	return Cue{}, false
}

// ByNumber finds a cue by its number. Numbers are unique in a workspace.
func (s *Snapshot) ByNumber(number string) (Cue, bool) {
	if number != "" {
		for c := range s.All() {
			if c.Number() == number {
				return c, true
			}
		}
	}
	return Cue{}, false
}

// Lists are the cue lists and carts, in sidebar order.
func (s *Snapshot) Lists() []Cue { return s.pick(s.lists) }

// Children are the cues directly inside a group, list or cart.
func (s *Snapshot) Children(id string) []Cue {
	if c := s.cues[id]; c != nil {
		return s.pick(c.children)
	}
	return nil
}

// Playhead is the cue a list is standing by.
func (s *Snapshot) Playhead(listID string) (Cue, bool) {
	c, _ := s.Cue(listID)
	id, _ := Get[string](c, "playheadID")
	return s.Cue(id)
}

// Target is the cue that a cue targets. A Fade or Reset cue can target a patch
// or a map instead; then there is none.
func (s *Snapshot) Target(id string) (Cue, bool) {
	c, _ := s.Cue(id)
	if mode, _ := Get[int](c, "targetMode"); mode != 0 {
		return Cue{}, false
	}
	to, _ := Get[string](c, "cueTargetID")
	return s.Cue(to)
}

// Setting reads one of Options.Settings.
func Setting[T any](s *Snapshot, address string) (v T, ok bool) {
	raw, ok := s.settings[address]
	return v, ok && json.Unmarshal(raw, &v) == nil
}

// Descendants walks everything inside a group, list or cart.
func (s *Snapshot) Descendants(id string) iter.Seq[Cue] {
	return func(yield func(Cue) bool) {
		if c := s.cues[id]; c != nil {
			s.walk(c.children, yield)
		}
	}
}

// All walks the workspace in show order, parents before their children.
func (s *Snapshot) All() iter.Seq[Cue] {
	return func(yield func(Cue) bool) { s.walk(s.lists, yield) }
}

func (s *Snapshot) walk(ids []string, yield func(Cue) bool) bool {
	for _, id := range ids {
		if c := s.cues[id]; !yield(*c) || !s.walk(c.children, yield) {
			return false
		}
	}
	return true
}

func (s *Snapshot) pick(ids []string) []Cue {
	out := make([]Cue, len(ids))
	for i, id := range ids {
		out[i] = *s.cues[id]
	}
	return out
}
