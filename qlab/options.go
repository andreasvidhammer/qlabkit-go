package qlab

import (
	"cmp"
	"log/slog"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/osc"
)

// Scope selects which workspaces the handshake connects to.
type Scope struct {
	kind string // "" for the front workspace
	id   string
}

var (
	// FrontWorkspace sends a bare /connect, which leaves the choice to QLab. It
	// is the zero Scope. If several workspaces are open on the port, there is no
	// telling which one it picks, and it need not be the one in front: use
	// WorkspaceID then. A Session stays with the workspace it got, and
	// reconnects to that one.
	FrontWorkspace = Scope{}
	// AllWorkspaces connects to every workspace /workspaces lists, with the
	// same passcode. Every one must succeed.
	AllWorkspaces = Scope{kind: "all workspaces"}
	// NoWorkspace skips /connect: the session is a bare transport to the QLab
	// application, proven alive with /version.
	NoWorkspace = Scope{kind: "no workspace"}
)

// WorkspaceID connects to one workspace by its uniqueID.
func WorkspaceID(id string) Scope { return Scope{kind: "workspace", id: id} }

func (s Scope) String() string {
	switch {
	case s == FrontWorkspace:
		return "front workspace"
	case s.id != "":
		return s.kind + " " + s.id
	default:
		return s.kind
	}
}

// Options configures Open. The zero value connects to the front workspace
// without a passcode, with a 20s heartbeat, 3 attempts to open, and 2 minutes
// of reconnecting after a loss.
//
// The callbacks run one at a time, in order, on a goroutine of their own. They
// may block and may call any Session method, Request and Close included; the
// only cost is that later callbacks of the same Session wait. They are passed
// the Session because the first ones can run before Open has returned it.
type Options struct {
	Scope    Scope
	Passcode string // empty: send /connect without one
	// Require fails the handshake with ErrInsufficientAccess unless every
	// connected workspace grants these permissions. Zero requires nothing.
	Require Access

	Timeout   time.Duration // per attempt: dial plus handshake; also bounds a heartbeat and a TCP write (default 4s)
	Attempts  int           // for Open; QLab's own rejections are never retried (default 3)
	Heartbeat time.Duration // liveness check interval (default 20s; negative disables)
	// ReconnectFor is how long to keep trying after a connection is lost
	// (default 2m, enough for a QLab restart; negative ends the session on the
	// first loss). QLab's own rejections end it early, except
	// ErrNoWorkspace: a restarted QLab may not have reopened it yet. A session
	// that subscribed to /updates also reconnects when QLab says that its
	// workspace was closed.
	ReconnectFor time.Duration

	UDPReplyPort int // where QLab sends UDP replies (default 53001)

	// OnState reports every state change, with the cause when the connection
	// was lost or failed. Disconnected is always the last callback; it may run
	// after Close has returned.
	OnState func(*Session, State, error)
	// OnMessage receives every incoming message that is not the reply to a
	// pending Request: updates, replies to messages sent with Send, and replies
	// that came after their Request gave up. Messages queue up in memory while
	// it is busy.
	OnMessage func(*Session, osc.Message)
	// Trace sees every packet in both directions, Request replies included.
	Trace func(Packet)

	Logger *slog.Logger
}

func (o Options) withDefaults() Options {
	o.Timeout = cmp.Or(max(o.Timeout, 0), 4*time.Second)
	o.Attempts = cmp.Or(max(o.Attempts, 0), 3)
	o.Heartbeat = cmp.Or(o.Heartbeat, 20*time.Second)
	o.ReconnectFor = cmp.Or(o.ReconnectFor, 2*time.Minute)
	o.UDPReplyPort = cmp.Or(o.UDPReplyPort, DefaultUDPReplyPort)
	o.Logger = cmp.Or(o.Logger, slog.New(slog.DiscardHandler))
	return o
}

// State is a Session's connection state.
type State int32

const (
	Disconnected State = iota
	Connecting
	Connected
)

func (s State) String() string {
	switch s {
	case Connecting:
		return "connecting"
	case Connected:
		return "connected"
	default:
		return "disconnected"
	}
}

// MarshalText makes State encode as its name in JSON.
func (s State) MarshalText() ([]byte, error) { return []byte(s.String()), nil }
