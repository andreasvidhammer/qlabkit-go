package model

import (
	"encoding/json"
	"fmt"
	"time"
)

// file is the saved form of a Snapshot.
type file struct {
	Format    int                        `json:"format"`
	Workspace string                     `json:"workspace"`
	Time      time.Time                  `json:"time"`
	Cues      []savedCue                 `json:"cues"` // in show order
	Settings  map[string]json.RawMessage `json:"settings,omitempty"`
}

// savedCue looks like cueJSON, but is its own type: a change to what apps see
// must not change the files they have saved.
type savedCue struct {
	ID       string                     `json:"id"`
	ParentID string                     `json:"parent,omitempty"`
	Index    int                        `json:"index"`
	Props    map[string]json.RawMessage `json:"props"`
}

// MarshalJSON saves the snapshot, without what was playing. It holds the show's
// cue names, notes and file paths, so treat it as the show itself.
func (s *Snapshot) MarshalJSON() ([]byte, error) {
	f := file{Format: 1, Workspace: s.workspace, Time: s.at, Settings: s.settings}
	for c := range s.All() {
		f.Cues = append(f.Cues, savedCue{c.ID, c.ParentID, c.Index, c.props})
	}
	return json.Marshal(f)
}

// UnmarshalJSON reads what MarshalJSON wrote. The result is Offline.
func (s *Snapshot) UnmarshalJSON(b []byte) error {
	var f file
	if err := json.Unmarshal(b, &f); err != nil {
		return err
	}
	if f.Format != 1 {
		return fmt.Errorf("model: unknown snapshot format %d", f.Format)
	}
	*s = Snapshot{workspace: f.Workspace, at: f.Time, cues: map[string]*Cue{}, settings: f.Settings}
	for _, sc := range f.Cues {
		c := Cue{ID: sc.ID, ParentID: sc.ParentID, Index: sc.Index, props: sc.Props}
		if c.props == nil {
			c.props = map[string]json.RawMessage{}
		}
		s.cues[c.ID] = &c
		if c.ParentID == "" {
			s.lists = append(s.lists, c.ID)
		} else if p := s.cues[c.ParentID]; p != nil {
			p.children = append(p.children, c.ID)
		} else {
			return fmt.Errorf("model: cue %s comes before its parent", c.ID)
		}
	}
	return nil
}
