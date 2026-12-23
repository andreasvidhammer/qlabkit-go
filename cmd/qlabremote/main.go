// Command qlabremote shows a cue list live in the terminal, and works as a
// simple remote. It is also the example of how to use package model.
//
//	qlabremote                                   # the only QLab on the network, view only
//	qlabremote -target 10.0.1.20:53000 -passcode 1234 -control
//
// With -control, Enter is GO and s Enter stops everything.
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/cmd/internal/pick"
	"github.com/andreasvidhammer/qlabkit-go/model"
	"github.com/andreasvidhammer/qlabkit-go/qlab"
)

var (
	target   = flag.String("target", "", "QLab's address; empty looks for it on the network")
	passcode = flag.String("passcode", "", "")
	control  = flag.Bool("control", false, "let the keyboard start and stop cues")
	rows     = flag.Int("rows", 30, "how many cues to show")
)

func main() {
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	t, err := pick.Target(ctx, *target)
	if err != nil {
		return err
	}
	m, err := model.Open(ctx, t,
		qlab.Options{Passcode: *passcode, Require: qlab.Access{Control: *control}},
		model.Options{Playback: 250 * time.Millisecond})
	if err != nil {
		return err
	}
	defer m.Close()
	list := m.Snapshot().Lists()[0].ID // a real app lets the user choose
	if *control {
		go keys(ctx, m, m.Handle(list))
	}

	changed := make(chan struct{}, 1)
	go func() {
		defer close(changed)
		for range m.Updates(ctx, nil) {
			select {
			case changed <- struct{}{}:
			default: // a redraw is waiting already
			}
		}
	}()
	for {
		s := m.Snapshot()
		draw(s, list)
		var tick <-chan time.Time
		if len(s.Playing()) > 0 {
			tick = time.After(100 * time.Millisecond) // the bars move between updates
		}
		select {
		case <-tick:
		case _, ok := <-changed:
			if !ok {
				return m.Err() // the workspace closed, or QLab is gone
			}
		}
	}
}

func keys(ctx context.Context, m *model.Model, list model.Handle) {
	for in := bufio.NewScanner(os.Stdin); in.Scan(); {
		var err error
		switch in.Text() {
		case "":
			err = list.Go(ctx)
		case "s":
			_, err = m.Do(ctx, "/stop")
		}
		if err != nil {
			log.Print(err)
		}
	}
}

// draw shows the list from a little above the playhead.
func draw(s *model.Snapshot, list string) {
	var lines []string
	next, _ := s.Playhead(list)
	from := 0
	for cue := range s.Descendants(list) {
		mark := " "
		if cue.ID == next.ID {
			mark, from = ">", max(0, len(lines)-*rows/3)
		}
		line := fmt.Sprintf("%s %-6s %-40s", mark, cue.Number(), cue.DisplayName())
		if p, ok := s.PlayingCue(cue.ID); ok {
			line += fmt.Sprintf(" %s %s %s", p.State, bar(p), p.ElapsedAt(time.Now()).Round(100*time.Millisecond))
		}
		lines = append(lines, line)
	}
	lines = lines[from:min(len(lines), from+*rows)]
	fmt.Printf("\033[H\033[2J%s, %d cues\n%s\n", s.Status(), s.Len(), strings.Join(lines, "\n"))
}

func bar(p model.Playing) string {
	const width = 20
	n := 0
	if p.Duration > 0 {
		n = min(width, int(width*p.ElapsedAt(time.Now())/p.Duration))
	}
	return "[" + strings.Repeat("#", n) + strings.Repeat(" ", width-n) + "]"
}
