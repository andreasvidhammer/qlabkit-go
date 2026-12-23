package model

import (
	"context"

	"github.com/andreasvidhammer/qlabkit-go/qlabmsg"
)

// Handle is a cue in a live Model, by its uniqueID. It holds nothing else, so
// it is never out of date: every read goes to the latest Snapshot.
type Handle struct {
	m  *Model
	id string
}

// Handle makes a Handle. It doesn't check that the cue exists.
func (m *Model) Handle(id string) Handle { return Handle{m, id} }

func (h Handle) ID() string { return h.id }

// Cue is the cue as of now; ok is false once it is deleted.
func (h Handle) Cue() (c Cue, ok bool) { return h.m.Snapshot().Cue(h.id) }

// Set changes one property: see Model.Set.
func (h Handle) Set(ctx context.Context, key string, args ...any) error {
	return h.m.Set(ctx, h.id, key, args...)
}

// Do sends the cue a message, such as "pause": see Model.Do.
func (h Handle) Do(ctx context.Context, action string, args ...any) (qlabmsg.Reply, error) {
	return h.m.Do(ctx, "/cue_id/"+h.id+"/"+action, args...)
}

func (h Handle) SetName(ctx context.Context, name string) error { return h.Set(ctx, "name", name) }

func (h Handle) SetNumber(ctx context.Context, number string) error {
	return h.Set(ctx, "number", number)
}

func (h Handle) SetNotes(ctx context.Context, notes string) error { return h.Set(ctx, "notes", notes) }

// act is Do for the messages whose reply says nothing more.
func (h Handle) act(ctx context.Context, action string, args ...any) error {
	_, err := h.Do(ctx, action, args...)
	return err
}

// Go starts what a cue list is standing by and moves its playhead on. On a
// cue, it moves the playhead there first.
func (h Handle) Go(ctx context.Context) error { return h.act(ctx, "go") }

func (h Handle) Start(ctx context.Context) error  { return h.act(ctx, "start") }
func (h Handle) Stop(ctx context.Context) error   { return h.act(ctx, "stop") }
func (h Handle) Pause(ctx context.Context) error  { return h.act(ctx, "pause") }
func (h Handle) Resume(ctx context.Context) error { return h.act(ctx, "resume") }

// SetPlayhead makes a cue list stand by one of its cues; "" for none.
func (h Handle) SetPlayhead(ctx context.Context, cueID string) error {
	if cueID == "" {
		cueID = "none"
	}
	return h.act(ctx, "playheadID", cueID)
}
