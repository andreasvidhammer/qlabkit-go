package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/model"
	"github.com/andreasvidhammer/qlabkit-go/qlab"
)

// follow logs every update of a Model, then compares it with a second one
// that reads the whole workspace afresh. They should be equal.
func follow(ctx context.Context, t qlab.Target, q qlab.Options) error {
	o := model.Options{Playback: *every,
		Settings: []string{"/settings/audio/patchList", "/settings/video/stages"}}
	start := time.Now()
	since := func() string { return time.Since(start).Round(time.Millisecond).String() }
	m, err := model.Open(ctx, t, q, o)
	if err != nil {
		return err
	}
	defer m.Close()
	fmt.Printf("tree of %d cues after %s\n", m.Snapshot().Len(), since())
	if err := m.Wait(ctx); err != nil {
		return err
	}
	fmt.Printf("everything after %s\n\nFollowing for %s. Please edit, move and play a few cues.\n\n", since(), *duration)

	listen, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()
	for u := range m.Updates(listen, m.Snapshot()) {
		fmt.Printf("%8.3f  %s", time.Since(start).Seconds(), u.Snapshot.Status())
		if len(u.Settings) > 0 {
			fmt.Print("  settings ", u.Settings)
		}
		if u.Playing {
			fmt.Print("  playing")
			for _, p := range u.Snapshot.Playing() {
				c, _ := u.Snapshot.Cue(p.CueID)
				fmt.Printf(" %s:%s:%.1f/%.1f", c.Type(), p.State, p.ElapsedAt(time.Now()).Seconds(), p.Duration.Seconds())
			}
		}
		fmt.Println()
		printChanges(u.Changes)
	}
	if ctx.Err() != nil || m.Err() != nil {
		return m.Err()
	}

	fresh, err := model.Open(ctx, t, q, o)
	if err != nil {
		return err
	}
	defer fresh.Close()
	if err := fresh.Wait(ctx); err != nil {
		return err
	}
	if err := m.Wait(ctx); err != nil {
		return err
	}
	diff := model.Diff(m.Snapshot(), fresh.Snapshot())
	fmt.Printf("\n%d cues, %d differ from a fresh read\n", m.Snapshot().Len(), len(diff))
	printChanges(diff)
	return nil
}

// printChanges shows types and property names, but no values.
func printChanges(cs []model.Change) {
	const most = 20
	for _, c := range cs[:min(most, len(cs))] {
		switch {
		case c.Before == nil:
			fmt.Println("          + ", c.After.Type())
		case c.After == nil:
			fmt.Println("          - ", c.Before.Type())
		default:
			what := slices.Clone(c.Keys)
			if c.Moved {
				what = append(what, "moved")
			}
			if c.Loaded {
				what = append(what, "loaded more")
			}
			fmt.Printf("            %s: %s\n", c.After.Type(), strings.Join(what, ", "))
		}
	}
	if len(cs) > most {
		fmt.Printf("            and %d more\n", len(cs)-most)
	}
}
