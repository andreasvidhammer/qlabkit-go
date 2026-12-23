package model

import (
	"context"
	"errors"
	"maps"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/qlabmsg"
)

// PlayState is what a playing cue is doing.
type PlayState int

const (
	Running PlayState = iota
	Paused
	Waiting // in its pre-wait
)

func (s PlayState) String() string {
	switch s {
	case Running:
		return "running"
	case Paused:
		return "paused"
	case Waiting:
		return "waiting"
	}
	return "unknown"
}

// MarshalText makes PlayState encode as its name in JSON.
func (s PlayState) MarshalText() ([]byte, error) { return []byte(s.String()), nil }

// Playing is one cue that is running, paused or in its pre-wait. It is a
// reading taken at At. The snapshot gets a new one only when QLab's clock and
// ours no longer agree, so a UI draws a moving progress bar with ElapsedAt.
type Playing struct {
	CueID    string
	State    PlayState
	Elapsed  time.Duration // into the action, or into the pre-wait while Waiting
	Duration time.Duration // of the same; 0 if it has none
	At       time.Time
}

// ElapsedAt is how far the cue is at t: Elapsed plus the time since, unless
// it is paused. It stops at Duration.
func (p Playing) ElapsedAt(t time.Time) time.Duration {
	if p.State == Paused || t.Before(p.At) {
		return p.Elapsed
	}
	e := p.Elapsed + t.Sub(p.At)
	if p.Duration > 0 {
		e = min(e, max(p.Elapsed, p.Duration))
	}
	return e
}

// Playing lists what is playing, in show order. It is empty without
// Options.Playback, and while Offline.
func (s *Snapshot) Playing() []Playing {
	if len(s.playing) == 0 {
		return nil
	}
	var out []Playing
	for c := range s.All() {
		if p, ok := s.playing[c.ID]; ok {
			out = append(out, p)
		}
	}
	return out
}

// PlayingCue is how a cue is playing, if it is.
func (s *Snapshot) PlayingCue(id string) (Playing, bool) {
	p, ok := s.playing[id]
	return p, ok
}

func samePlaying(a, b *Snapshot) bool { return maps.Equal(a.playing, b.playing) }

// playSlack is how far a reading may be from what ElapsedAt says before it
// replaces the last one.
const playSlack = 250 * time.Millisecond

// playGap is the least time between two readings, when updates pour in.
const playGap = 50 * time.Millisecond

// followPlayback asks QLab what is playing every Options.Playback, and at
// once when an update hints that it changed. QLab 5.6.6 sends one when a cue
// starts, pauses or stops, but the dictionary doesn't promise it, and none
// comes when a pre-wait ends.
func (m *Model) followPlayback(ctx context.Context) {
	tick := time.NewTicker(m.opts.Playback)
	defer tick.Stop()
	for {
		// What is unanswered or half answered is asked again on the next tick.
		if now, err := m.readPlaying(ctx); err == nil {
			m.publish(func(s *Snapshot) bool {
				if s.status == Offline {
					return false
				}
				for id, p := range now {
					if was, ok := s.playing[id]; ok && was.agrees(p) {
						now[id] = was
					}
				}
				if maps.Equal(s.playing, now) {
					return false
				}
				s.playing = now
				return true
			})
		}
		select {
		case <-time.After(playGap):
		case <-ctx.Done():
			return
		}
		select {
		case <-tick.C:
		case <-m.poll:
		case <-ctx.Done():
			return
		}
	}
}

// agrees reports whether p, read later, is only what was would be by then.
func (was Playing) agrees(p Playing) bool {
	return was.State == p.State && was.Duration == p.Duration &&
		(p.Elapsed-was.ElapsedAt(p.At)).Abs() < playSlack
}

func (m *Model) readPlaying(ctx context.Context) (map[string]Playing, error) {
	var cues []struct{ UniqueID string }
	if err := m.read(ctx, &cues, "/runningOrPausedCues/uniqueIDs/shallow"); err != nil {
		return nil, err
	}
	out := make(map[string]Playing, len(cues))
	for _, c := range cues {
		var v struct {
			IsRunning, IsPaused       flag
			PreWait, PreWaitElapsed   float64
			ActionElapsed             float64
			Duration, CurrentDuration float64
		}
		before := time.Now()
		err := m.read(ctx, &v, "/cue_id/"+c.UniqueID+"/valuesForKeys",
			`["isRunning","isPaused","preWait","preWaitElapsed","actionElapsed","duration","currentDuration"]`)
		if errors.Is(err, qlabmsg.ErrFailed) {
			continue // deleted meanwhile
		}
		if err != nil {
			return nil, err
		}
		if !v.IsRunning && !v.IsPaused {
			continue // stopped meanwhile
		}
		p := Playing{CueID: c.UniqueID, At: before.Add(time.Since(before) / 2)}
		waiting := v.ActionElapsed == 0 && v.PreWaitElapsed < v.PreWait
		switch {
		case waiting:
			p.Elapsed, p.Duration = duration(v.PreWaitElapsed), duration(v.PreWait)
		case v.CurrentDuration > 0:
			p.Elapsed, p.Duration = duration(v.ActionElapsed), duration(v.CurrentDuration)
		default:
			p.Elapsed, p.Duration = duration(v.ActionElapsed), duration(v.Duration)
		}
		switch {
		case bool(v.IsPaused):
			p.State = Paused
		case waiting:
			p.State = Waiting
		}
		out[c.UniqueID] = p
	}
	return out, nil
}
