// Command qlabprobe logs what QLab sends while someone starts, pauses and
// stops cues by hand, next to what polling sees. It only reads: it never
// starts, stops or changes anything. It prints cue types, but no
// numbers, names, notes or file paths.
//
//	qlabprobe                                       # the only QLab on the network, for 2 minutes
//	qlabprobe -target 10.0.1.20:53000 -passcode 1234 -for 5m
//	qlabprobe -model                                # what package model makes of it instead
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"slices"
	"strings"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/cmd/internal/pick"
	"github.com/andreasvidhammer/qlabkit-go/osc"
	"github.com/andreasvidhammer/qlabkit-go/qlab"
	"github.com/andreasvidhammer/qlabkit-go/qlabmsg"
)

var (
	target   = flag.String("target", "", "QLab's address; empty looks for it on the network")
	scope    = flag.String("workspace", "", "workspace ID; empty means the front one")
	passcode = flag.String("passcode", "", "")
	duration = flag.Duration("for", 2*time.Minute, "how long to listen")
	useModel = flag.Bool("model", false, "follow the workspace with package model, and check the result against a fresh read")
	every    = flag.Duration("poll", 250*time.Millisecond, "how often to ask what is playing")
)

// playKeys are what QLab's dictionary offers about a playing cue.
const playKeys = `["isRunning","isPaused","isLoaded","isPanicking","isTailingOut","isActionRunning",` +
	`"preWaitElapsed","actionElapsed","postWaitElapsed","percentActionElapsed","duration","currentDuration"]`

type probe struct {
	sess   *qlab.Session
	ws     string
	start  time.Time
	labels map[string]string // cue ID -> what to print instead
}

func main() {
	log.SetFlags(0)
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	t, err := pick.Target(ctx, *target)
	if err != nil {
		return err
	}
	opts := qlab.Options{Passcode: *passcode, Require: qlab.Access{View: true}}
	if *scope != "" {
		opts.Scope = qlab.WorkspaceID(*scope)
	}
	if *useModel {
		return follow(ctx, t, opts)
	}
	p := &probe{start: time.Now(), labels: map[string]string{}}
	updates := make(chan osc.Message, 10000)
	opts.OnMessage = func(_ *qlab.Session, m osc.Message) { updates <- m }
	opts.OnState = func(_ *qlab.Session, st qlab.State, err error) {
		if st != qlab.Connected {
			p.logf("STATE  %s %v", st, err)
		}
	}
	if p.sess, err = qlab.Open(ctx, t, opts); err != nil {
		return err
	}
	defer p.sess.Close()
	p.ws = p.sess.Grants()[0].WorkspaceID

	version, err := p.sess.Version(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("QLab %s, access %s\n", version, p.sess.Grants()[0].Access)
	if err := p.measure(ctx); err != nil {
		return err
	}
	if err := p.sess.Send("/updates", 1); err != nil {
		return err
	}
	fmt.Printf("\nListening for %s. Please start, pause, resume and stop a few cues,\n"+
		"and let at least one finish by itself. Ctrl-C ends early.\n\n", *duration)

	ctx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()
	tick := time.NewTicker(*every)
	defer tick.Stop()
	var was []string
	for {
		select {
		case m := <-updates:
			p.logf("UPDATE %s", p.describe(ctx, m))
			continue
		case <-tick.C:
		case <-p.sess.Done():
			return p.sess.Err()
		case <-ctx.Done():
			fmt.Println("\nDone.")
			return nil
		}
		var cues []struct{ UniqueID string }
		if err := p.ask(ctx, &cues, "/runningOrPausedCues/uniqueIDs/shallow"); err != nil {
			if ctx.Err() == nil {
				p.logf("POLL   failed: %v", err)
			}
			continue
		}
		var now []string
		for _, c := range cues {
			now = append(now, c.UniqueID)
		}
		slices.Sort(now)
		if !slices.Equal(was, now) {
			p.logf("POLL   %d playing, %s", len(now), p.nested(ctx))
			for _, id := range now {
				p.logf("       %s %s", p.label(ctx, id), p.playing(ctx, id))
			}
			for _, id := range was {
				if !slices.Contains(now, id) {
					p.logf("       %s no longer: %s", p.label(ctx, id), p.playing(ctx, id))
				}
			}
			was = now
		}
	}
}

// nested tells whether QLab lists the children of a playing group by
// themselves, inside the group, or both.
func (p *probe) nested(ctx context.Context) string {
	type node struct {
		UniqueID string
		Cues     []node
	}
	var deep []node
	if err := p.ask(ctx, &deep, "/runningOrPausedCues/uniqueIDs"); err != nil {
		return err.Error()
	}
	inside := 0
	var walk func([]node)
	walk = func(ns []node) {
		for _, n := range ns {
			inside += len(n.Cues)
			walk(n.Cues)
		}
	}
	walk(deep)
	return fmt.Sprintf("or %d with %d nested inside them", len(deep), inside)
}

// measure times the requests a state model would lean on.
func (p *probe) measure(ctx context.Context) error {
	type node struct {
		UniqueID, Type string
		Cues           []node
	}
	for _, path := range []string{"/cueLists", "/cueLists/uniqueIDs"} {
		at := time.Now()
		var raw json.RawMessage
		if err := p.ask(ctx, &raw, path); err != nil {
			fmt.Printf("%s: %v\n", path, err)
			continue
		}
		took := time.Since(at)
		var lists []node
		if err := json.Unmarshal(raw, &lists); err != nil {
			return err
		}
		var ids []string
		var walk func([]node)
		walk = func(ns []node) {
			for _, n := range ns {
				ids = append(ids, n.UniqueID)
				walk(n.Cues)
			}
		}
		walk(lists)
		fmt.Printf("%s: %d cues, %d bytes, %s\n", path, len(ids), len(raw), took.Round(100*time.Microsecond))
		if path != "/cueLists" || len(ids) == 0 {
			continue
		}
		ids = ids[:min(50, len(ids))]
		at = time.Now()
		keys := map[string]int{}
		for _, id := range ids {
			var v map[string]json.RawMessage
			if err := p.ask(ctx, &v, "/cue_id/"+id+"/valuesForKeys", `["name","colorName/live","playheadID","targetMode","preWait"]`); err != nil {
				return err
			}
			for k := range v {
				keys[k]++
			}
		}
		fmt.Printf("valuesForKeys: %s each; of %d cues, answered %v\n",
			(time.Since(at) / time.Duration(len(ids))).Round(10*time.Microsecond), len(ids), keys)
	}
	for _, path := range []string{"/settings/audio/patchList", "/settings/video/stages", "/settings/audio/maps"} {
		var raw json.RawMessage
		if err := p.ask(ctx, &raw, path); err != nil {
			fmt.Printf("%s: %v\n", path, err)
		} else {
			fmt.Printf("%s: ok, %d bytes\n", path, len(raw))
		}
	}
	return nil
}

func (p *probe) logf(format string, args ...any) {
	fmt.Printf("%8.3f  %s\n", time.Since(p.start).Seconds(), fmt.Sprintf(format, args...))
}

// describe prints an update with IDs replaced by labels, and for a cue also
// how it is playing now.
func (p *probe) describe(ctx context.Context, m osc.Message) string {
	rest := strings.TrimPrefix(m.Address, "/update/workspace/"+p.ws)
	var b strings.Builder
	var cue string
	for i, part := range strings.Split(rest, "/") {
		if i > 0 {
			b.WriteByte('/')
		}
		if len(part) == 36 && strings.Count(part, "-") == 4 {
			cue, part = part, p.label(ctx, part)
		}
		b.WriteString(part)
	}
	out := cmp.Or(b.String(), "(the workspace itself)")
	for _, a := range m.Args {
		if id, ok := a.(string); ok && len(id) == 36 {
			out += " " + p.label(ctx, id)
		} else {
			out += fmt.Sprintf(" (%T argument)", a)
		}
	}
	if strings.HasPrefix(rest, "/cue_id/") && cue != "" {
		out += "  " + p.playing(ctx, cue)
	}
	return out
}

// playing lists a cue's playback properties, leaving out false and zero.
func (p *probe) playing(ctx context.Context, id string) string {
	var v map[string]any
	if err := p.ask(ctx, &v, "/cue_id/"+id+"/valuesForKeys", playKeys); err != nil {
		return err.Error()
	}
	var out []string
	for k, x := range v {
		switch x := x.(type) {
		case bool:
			if x {
				out = append(out, k)
			}
		case float64:
			if x != 0 {
				out = append(out, fmt.Sprintf("%s=%.3g", k, x))
			}
		}
	}
	slices.Sort(out)
	return "{" + strings.Join(out, " ") + "}"
}

// label is a stand-in for a cue ID, such as "Audio#3".
func (p *probe) label(ctx context.Context, id string) string {
	if l, ok := p.labels[id]; ok {
		return l
	}
	var typ string
	if err := p.ask(ctx, &typ, "/cue_id/"+id+"/type"); err != nil {
		typ = "?"
	}
	p.labels[id] = fmt.Sprintf("%s#%d", typ, len(p.labels)+1)
	return p.labels[id]
}

func (p *probe) ask(ctx context.Context, v any, path string, args ...any) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	m, err := p.sess.Request(ctx, "/workspace/"+p.ws+path, args...)
	if err != nil {
		return err
	}
	r, err := qlabmsg.ParseReply(m)
	if err != nil {
		return err
	}
	if err := r.Err(); err != nil {
		return err
	}
	if len(r.Data) == 0 {
		return errors.New("empty reply")
	}
	return r.Decode(v)
}
