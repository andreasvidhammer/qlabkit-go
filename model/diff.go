package model

import (
	"bytes"
	"maps"
	"slices"
)

// Change is what happened to one cue between two snapshots.
type Change struct {
	Before, After *Cue     // Before is nil for a new cue, After for a deleted one
	Moved         bool     // to another parent, or past its siblings
	Keys          []string // properties whose value changed, sorted
	Loaded        bool     // After has properties that hadn't been read before
}

func copied(c *Cue) *Cue { n := *c; return &n }

// Diff lists what changed from a to b: first the new and changed cues in show
// order, then the deleted ones.
func Diff(a, b *Snapshot) []Change {
	var out []Change
	moved := movedSiblings(a.lists, b.lists)
	for id, n := range b.cues {
		if o := a.cues[id]; o != nil && o != n && !slices.Equal(o.children, n.children) {
			maps.Copy(moved, movedSiblings(o.children, n.children))
		}
	}
	for n := range b.All() {
		n, o := b.cues[n.ID], a.cues[n.ID]
		if o == n {
			continue
		}
		ch := Change{After: copied(n)}
		if o != nil {
			ch.Before = copied(o)
			ch.Moved = o.ParentID != n.ParentID || moved[n.ID]
			for k, v := range n.props {
				if old, ok := o.props[k]; !ok {
					ch.Loaded = true
				} else if !bytes.Equal(old, v) {
					ch.Keys = append(ch.Keys, k)
				}
			}
			slices.Sort(ch.Keys)
			if !ch.Moved && ch.Keys == nil && !ch.Loaded {
				continue // only shifted by its siblings
			}
		}
		out = append(out, ch)
	}
	for o := range a.All() {
		if b.cues[o.ID] == nil {
			out = append(out, Change{Before: &o})
		}
	}
	return out
}

// movedSiblings returns the ids in both orders that are not on their longest
// common subsequence. IDs are unique, so that is a longest increasing
// subsequence of old positions: n log n.
func movedSiblings(before, after []string) map[string]bool {
	moved := map[string]bool{}
	if slices.Equal(before, after) {
		return moved
	}
	pos := make(map[string]int, len(before))
	for i, id := range before {
		pos[id] = i
	}
	type node struct {
		at   int
		id   string
		prev *node
	}
	var tails []*node
	for _, id := range after {
		p, ok := pos[id]
		if !ok {
			continue
		}
		moved[id] = true
		i, _ := slices.BinarySearchFunc(tails, p, func(n *node, p int) int { return n.at - p })
		n := &node{at: p, id: id}
		if i > 0 {
			n.prev = tails[i-1]
		}
		if i == len(tails) {
			tails = append(tails, n)
		} else {
			tails[i] = n
		}
	}
	if len(tails) > 0 {
		for n := tails[len(tails)-1]; n != nil; n = n.prev {
			delete(moved, n.id)
		}
	}
	return moved
}

func changedSettings(a, b *Snapshot) (out []string) {
	for _, k := range slices.Sorted(maps.Keys(b.settings)) {
		if !bytes.Equal(a.settings[k], b.settings[k]) {
			out = append(out, k)
		}
	}
	return out
}
