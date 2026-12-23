package qlab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
)

// reconnectable reports whether a reconnect should try again after err. That
// is every failure Open would retry, plus ErrNoWorkspace: a restarted QLab
// answers before it has reopened the workspace.
func reconnectable(err error) bool {
	return !definite(err) || errors.Is(err, ErrNoWorkspace)
}

// definite reports whether err is QLab's actual answer, which retrying will
// not change, rather than a transport failure that it might.
func definite(err error) bool {
	for _, e := range []error{ErrBadPasscode, ErrNoAccess, ErrInsufficientAccess, ErrNoWorkspace, ErrDenied, ErrReplyPortBusy} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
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

func (c *client) version(ctx context.Context) (string, error) {
	e, err := c.call(ctx, "/version")
	if err != nil {
		return "", err
	}
	var v string
	return v, json.Unmarshal(e.Data, &v)
}

// Workspace is one open workspace, as listed by /workspaces.
type Workspace struct {
	ID           string `json:"uniqueID"`
	Name         string `json:"displayName"`
	Version      string `json:"version"`
	Port         int    `json:"port"`
	UDPReplyPort int    `json:"udpReplyPort"`
}

func (c *client) workspaces(ctx context.Context) ([]Workspace, error) {
	e, err := c.call(ctx, "/workspaces")
	if err != nil {
		return nil, err
	}
	var ws []Workspace
	return ws, json.Unmarshal(e.Data, &ws)
}

func (c *client) thump(ctx context.Context, workspaceID string) error {
	_, err := c.call(ctx, "/workspace/"+workspaceID+"/thump")
	return err
}

// Access is what a workspace connection was granted.
type Access struct {
	View, Edit, Control bool
	Raw                 string // the reply's data string, e.g. "ok:view|edit|control"
}

func (a Access) String() string {
	var p []string
	for _, x := range []struct {
		on   bool
		name string
	}{{a.View, "view"}, {a.Edit, "edit"}, {a.Control, "control"}} {
		if x.on {
			p = append(p, x.name)
		}
	}
	if len(p) == 0 {
		return a.Raw
	}
	return strings.Join(p, "|")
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
	if err := json.Unmarshal(e.Data, &data); err != nil {
		return Grant{}, fmt.Errorf("qlab: unexpected connect reply %s", e.Data)
	}
	a := Access{Raw: data}
	status, perms, listed := strings.Cut(data, ":")
	switch status {
	case "ok":
	case "badpass":
		return Grant{}, ErrBadPasscode
	case "error":
		return Grant{}, ErrNoWorkspace
	default:
		return Grant{}, fmt.Errorf("qlab: unexpected connect reply %q", data)
	}
	for _, p := range strings.Split(perms, "|") {
		switch p {
		case "view":
			a.View = true
		case "edit":
			a.Edit = true
		case "control":
			a.Control = true
		}
	}
	if listed && !a.View && !a.Edit && !a.Control {
		return Grant{}, ErrNoAccess
	}
	id := e.WorkspaceID
	if id == "" {
		id = workspaceID
	}
	if id == "" {
		return Grant{}, errors.New("qlab: connect reply named no workspace")
	}
	return Grant{WorkspaceID: id, Access: a}, nil
}
