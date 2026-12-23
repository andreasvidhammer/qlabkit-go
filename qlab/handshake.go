package qlab

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/andreasvidhammer/qlabkit-go/osc"
)

var (
	ErrBadPasscode        = errors.New("qlab: bad passcode")
	ErrNoAccess           = errors.New("qlab: connected, but no permissions granted (passcode required?)")
	ErrInsufficientAccess = errors.New("qlab: connected, but without the required permissions")
	ErrNoWorkspace        = errors.New("qlab: workspace does not exist or is not open")
	ErrDenied             = errors.New("qlab: denied (not connected, or insufficient access)")
	ErrFailed             = errors.New("qlab: request failed")
	ErrReplyPortBusy      = errors.New("qlab: UDP reply port is in use by another process (use TCP)")
	ErrNotConnected       = errors.New("qlab: not connected")
	ErrClosed             = errors.New("qlab: connection closed")

	errForgotten = errors.New("qlab: QLab no longer knows this UDP client")
)

// definite reports whether err is QLab's actual answer, which retrying will
// not change, rather than a transport failure that it might.
func definite(err error) bool {
	answers := []error{ErrBadPasscode, ErrNoAccess, ErrInsufficientAccess, ErrNoWorkspace, ErrDenied, ErrReplyPortBusy}
	return slices.ContainsFunc(answers, func(e error) bool { return errors.Is(err, e) })
}

// envelope is the JSON body of a QLab /reply. The handshake keeps its own
// minimal copy so that this package stays independent of qlabmsg.
type envelope struct {
	Address     string          `json:"address"`
	Status      string          `json:"status"`
	WorkspaceID string          `json:"workspace_id"`
	Data        json.RawMessage `json:"data"`
}

func parseEnvelope(m osc.Message) (envelope, bool) {
	var e envelope
	if len(m.Args) != 1 {
		return e, false
	}
	s, ok := m.Args[0].(string)
	return e, ok && json.Unmarshal([]byte(s), &e) == nil
}

// call is a request whose reply status must be "ok".
func (c *client) call(ctx context.Context, address string, args ...any) (envelope, error) {
	m, err := c.request(ctx, address, args...)
	if err != nil {
		return envelope{}, err
	}
	e, ok := parseEnvelope(m)
	switch {
	case !ok:
		return e, fmt.Errorf("qlab: unreadable reply to %s: %s", address, m)
	case e.Status == "ok":
		return e, nil
	case e.Status == "denied":
		return e, fmt.Errorf("%w: %s", ErrDenied, address)
	default:
		return e, fmt.Errorf("%w: %s: %s %s", ErrFailed, address, e.Status, e.Data)
	}
}

// query is a call whose reply data is a T.
func query[T any](ctx context.Context, c *client, address string, args ...any) (T, error) {
	var data T
	e, err := c.call(ctx, address, args...)
	if err == nil {
		err = json.Unmarshal(e.Data, &data)
	}
	return data, err
}

func (c *client) version(ctx context.Context) (string, error) {
	return query[string](ctx, c, "/version")
}

func (c *client) workspaces(ctx context.Context) ([]Workspace, error) {
	return query[[]Workspace](ctx, c, "/workspaces")
}

// Workspace is one open workspace, as listed by /workspaces.
type Workspace struct {
	ID           string `json:"uniqueID"`
	Name         string `json:"displayName"`
	Version      string `json:"version"`
	Port         int    `json:"port"`
	UDPReplyPort int    `json:"udpReplyPort"`
}

// Access is what a workspace connection was granted.
type Access struct {
	View, Edit, Control bool
	Raw                 string // the reply's data string, e.g. "ok:view|edit|control"
}

func (a Access) String() string {
	var granted []string
	if a.View {
		granted = append(granted, "view")
	}
	if a.Edit {
		granted = append(granted, "edit")
	}
	if a.Control {
		granted = append(granted, "control")
	}
	return cmp.Or(strings.Join(granted, "|"), a.Raw)
}

// covers reports whether a grants everything req asks for. A bare "ok"
// lists nothing, so it can't be shown to cover any requirement.
func (a Access) covers(req Access) bool {
	return (!req.View || a.View) && (!req.Edit || a.Edit) && (!req.Control || a.Control)
}

// Grant is one workspace a Session connected to, and what it was granted.
type Grant struct {
	WorkspaceID string
	Access      Access
}

// handshake connects to the workspaces in scope and returns what each granted.
func (s *Session) handshake(ctx context.Context, c *client) ([]Grant, error) {
	ids := []string{cmp.Or(s.opts.Scope.id, s.front)} // empty for the front workspace
	switch s.opts.Scope {
	case NoWorkspace:
		_, err := c.version(ctx) // UDP "dials" never fail, so prove something answers
		return nil, err
	case AllWorkspaces:
		open, err := c.workspaces(ctx)
		if err != nil {
			return nil, err
		}
		if len(open) == 0 {
			return nil, ErrNoWorkspace
		}
		ids = nil
		for _, w := range open {
			ids = append(ids, w.ID)
		}
	}
	var grants []Grant
	for _, id := range ids {
		g, err := c.connect(ctx, id, s.opts.Passcode)
		if err != nil && id != "" {
			err = fmt.Errorf("workspace %s: %w", id, err)
		}
		if err != nil {
			return nil, err
		}
		if !g.Access.covers(s.opts.Require) {
			return nil, fmt.Errorf("%w: workspace %s granted %q, need %s",
				ErrInsufficientAccess, g.WorkspaceID, g.Access.Raw, s.opts.Require)
		}
		grants = append(grants, g)
	}
	if s.udp() {
		// Opt out of QLab's 61s UDP idle disconnect; only accepted once connected.
		return grants, c.send(ctx, "/udpKeepAlive", true)
	}
	return grants, nil
}

// connect authenticates to workspaceID, or to the front workspace when it is
// empty (a bare /connect). An empty passcode sends no argument at all: QLab
// treats `/connect ""` as a different, wrong passcode.
//
// The reply's data is "ok:<granted subset of view|edit|control>", "badpass"
// or "error". "ok:" with an empty list means accepted with nothing granted,
// which is what a protected workspace answers when no passcode is sent. A bare
// "ok" (the documented form) is accepted with permissions unknown.
func (c *client) connect(ctx context.Context, workspaceID, passcode string) (Grant, error) {
	address := "/connect"
	if workspaceID != "" {
		address = "/workspace/" + workspaceID + "/connect"
	}
	var args []any
	if passcode != "" {
		args = append(args, passcode)
	}
	e, err := c.call(ctx, address, args...)
	if err != nil {
		return Grant{}, err
	}
	var data string
	if json.Unmarshal(e.Data, &data) != nil {
		return Grant{}, fmt.Errorf("qlab: unexpected connect reply %s", e.Data)
	}
	status, list, listed := strings.Cut(data, ":")
	switch status {
	case "ok":
	case "badpass":
		return Grant{}, ErrBadPasscode
	case "error":
		return Grant{}, ErrNoWorkspace
	default:
		return Grant{}, fmt.Errorf("qlab: unexpected connect reply %q", data)
	}
	granted := strings.Split(list, "|")
	access := Access{
		View:    slices.Contains(granted, "view"),
		Edit:    slices.Contains(granted, "edit"),
		Control: slices.Contains(granted, "control"),
		Raw:     data,
	}
	if listed && !access.View && !access.Edit && !access.Control {
		return Grant{}, ErrNoAccess
	}
	id := cmp.Or(e.WorkspaceID, workspaceID)
	if id == "" {
		return Grant{}, errors.New("qlab: connect reply named no workspace")
	}
	return Grant{WorkspaceID: id, Access: access}, nil
}
