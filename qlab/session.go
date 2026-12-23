package qlab

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/osc"
)

// Scope selects which workspaces the handshake connects to.
type Scope struct {
	kind scopeKind
	id   string
}

type scopeKind int

const (
	scopeFront scopeKind = iota
	scopeWorkspace
	scopeAll
	scopeNone
)

var (
	// FrontWorkspace sends a bare /connect, which QLab applies to its front
	// workspace. It is the zero Scope.
	FrontWorkspace = Scope{}
	// AllWorkspaces connects to every workspace /workspaces lists, with the
	// same passcode. Every one must succeed.
	AllWorkspaces = Scope{kind: scopeAll}
	// NoWorkspace skips /connect: the session is a bare transport to the QLab
	// application, proven alive with /version.
	NoWorkspace = Scope{kind: scopeNone}
)

// WorkspaceID connects to one workspace by its uniqueID.
func WorkspaceID(id string) Scope { return Scope{kind: scopeWorkspace, id: id} }

func (s Scope) String() string {
	switch s.kind {
	case scopeWorkspace:
		return "workspace " + s.id
	case scopeAll:
		return "all workspaces"
	case scopeNone:
		return "no workspace"
	default:
		return "front workspace"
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
	// ErrNoWorkspace: a restarted QLab may not have reopened it yet.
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
	if o.Timeout <= 0 {
		o.Timeout = 4 * time.Second
	}
	if o.Attempts <= 0 {
		o.Attempts = 3
	}
	if o.Heartbeat == 0 {
		o.Heartbeat = 20 * time.Second
	}
	if o.ReconnectFor == 0 {
		o.ReconnectFor = 2 * time.Minute
	}
	if o.UDPReplyPort == 0 {
		o.UDPReplyPort = DefaultUDPReplyPort
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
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

// Session is a managed connection to one QLab application: it dials, runs
// the handshake, checks liveness, and on loss redials and repeats the
// handshake for up to Options.ReconnectFor. A Session runs once. When it ends,
// on its own or by Close, Done closes and Err says why; to try again, Open a
// new one.
//
// It says nothing about what to send. Anything an app sets up after
// connecting, such as /updates, it should redo on every OnState(Connected).
type Session struct {
	target Target
	opts   Options
	log    *slog.Logger

	link  atomic.Pointer[link] // nil while reconnecting
	state atomic.Int32

	callbacks dispatcher

	ctx     context.Context // ends when Close is called
	cancel  context.CancelFunc
	runDone chan struct{} // closed once nothing but Close touches the link

	done    chan struct{}
	err     error
	endOnce sync.Once
}

// link is one live client and what its handshake granted.
type link struct {
	c      *client
	grants []Grant
}

// Open connects to t and returns once the handshake has succeeded, or with
// the reason it failed. ctx bounds only the opening; the Session lives until
// Close or until it fails for good.
func Open(ctx context.Context, t Target, o Options) (*Session, error) {
	o = o.withDefaults()
	if err := validate(t, o); err != nil {
		return nil, err
	}
	s := &Session{
		target:  t,
		opts:    o,
		log:     o.Logger.With("target", t.String()),
		runDone: make(chan struct{}),
		done:    make(chan struct{}),
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	// A callback has the Session already, so it can Close it while it opens.
	octx, stop := context.WithCancel(ctx)
	defer stop()
	defer context.AfterFunc(s.ctx, stop)()

	s.setState(Connecting, nil)
	l, err := s.establish(octx)
	if err != nil {
		if s.ctx.Err() != nil {
			err = ErrClosed
		}
		s.cancel()
		s.end(err)
		close(s.runDone)
		return nil, err
	}
	s.link.Store(l)
	s.setState(Connected, nil)
	go s.run(s.ctx)
	return s, nil
}

func validate(t Target, o Options) error {
	if t.Network != "tcp" && t.Network != "udp" {
		return fmt.Errorf("qlab: unsupported network %q", t.Network)
	}
	if len(t.Addrs) == 0 {
		return fmt.Errorf("qlab: %s has no %s address", t.Name, t.Network)
	}
	if o.Scope.kind == scopeWorkspace && o.Scope.id == "" {
		return errors.New("qlab: empty workspace ID")
	}
	if o.Scope.kind == scopeNone && (o.Passcode != "" || o.Require != (Access{})) {
		return errors.New("qlab: Passcode and Require need a workspace scope")
	}
	return nil
}

const (
	// retryDelay separates rounds of attempts, so a refused TCP connection does
	// not burn through every attempt at once. Reconnecting doubles it each
	// round, up to maxRetryDelay.
	retryDelay    = time.Second
	maxRetryDelay = 5 * time.Second

	// heartbeatTries is how many unanswered checks in a row mean a UDP
	// connection is lost: one lost packet must not. TCP resends by itself.
	heartbeatTries = 3

	// goodbyeTimeout bounds Close when the peer has stopped reading.
	goodbyeTimeout = 500 * time.Millisecond
)

// establish opens the first link, in up to Attempts rounds. QLab's own
// rejections end it at once.
func (s *Session) establish(ctx context.Context) (*link, error) {
	for attempt := 1; ; attempt++ {
		l, err := s.round(ctx)
		switch {
		case err == nil:
			return l, nil
		case ctx.Err() != nil:
			return nil, ctx.Err()
		case definite(err) || attempt >= s.opts.Attempts:
			return nil, err
		}
		if !sleep(ctx, retryDelay) {
			return nil, ctx.Err()
		}
	}
}

// reestablish replaces a lost link, trying for up to ReconnectFor.
func (s *Session) reestablish(ctx context.Context, cause error) (*link, error) {
	if s.opts.ReconnectFor < 0 {
		return nil, cause
	}
	wctx, cancel := context.WithTimeout(ctx, s.opts.ReconnectFor)
	defer cancel()
	last := cause
	for delay := retryDelay; ; delay = min(2*delay, maxRetryDelay) {
		l, err := s.round(wctx)
		if err == nil {
			return l, nil
		}
		if wctx.Err() == nil { // else it was cut short, and says less than the last one
			if !reconnectable(err) {
				return nil, err
			}
			last = err
		}
		if !sleep(wctx, delay) {
			return nil, fmt.Errorf("qlab: gave up reconnecting after %s: %w", s.opts.ReconnectFor, last)
		}
	}
}

// sleep waits for d, or reports false when ctx ends first.
func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-time.After(d):
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}

// round dials and handshakes once with each address in turn, until one
// works or QLab itself rejects it.
func (s *Session) round(ctx context.Context) (*link, error) {
	var errs []error
	for _, addr := range s.target.Addrs {
		actx, cancel := context.WithTimeout(ctx, s.opts.Timeout)
		l, err := s.attempt(actx, addr)
		cancel()
		if err == nil {
			return l, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		s.log.Warn("connect attempt failed", "addr", addr, "error", err)
		if definite(err) {
			return nil, err
		}
		errs = append(errs, fmt.Errorf("%s: %w", addr, err))
	}
	return nil, errors.Join(errs...)
}

func (s *Session) attempt(ctx context.Context, addr string) (*link, error) {
	h := hooks{log: s.log}
	if f := s.opts.OnMessage; f != nil {
		h.onMessage = func(m osc.Message) { s.callbacks.post(func() { f(s, m) }) }
	}
	if f := s.opts.Trace; f != nil {
		h.trace = func(p Packet) { s.callbacks.post(func() { f(p) }) }
	}
	c, err := dial(ctx, s.target.Network, addr, s.opts.UDPReplyPort, s.opts.Timeout, h)
	if err != nil {
		return nil, err
	}
	grants, err := s.handshake(ctx, c)
	if err != nil {
		c.close()
		return nil, err
	}
	return &link{c: c, grants: grants}, nil
}

func (s *Session) handshake(ctx context.Context, c *client) ([]Grant, error) {
	var ids []string
	switch s.opts.Scope.kind {
	case scopeNone:
		// UDP "dials" never fail, so prove something answers.
		_, err := c.version(ctx)
		return nil, err
	case scopeFront:
		ids = []string{""}
	case scopeWorkspace:
		ids = []string{s.opts.Scope.id}
	case scopeAll:
		ws, err := c.workspaces(ctx)
		if err != nil {
			return nil, err
		}
		if len(ws) == 0 {
			return nil, ErrNoWorkspace
		}
		for _, w := range ws {
			ids = append(ids, w.ID)
		}
	}
	var grants []Grant
	for _, id := range ids {
		g, err := c.connect(ctx, id, s.opts.Passcode)
		if err != nil {
			if id != "" {
				err = fmt.Errorf("workspace %s: %w", id, err)
			}
			return nil, err
		}
		if !g.Access.covers(s.opts.Require) {
			return nil, fmt.Errorf("%w: workspace %s granted %q, need %s",
				ErrInsufficientAccess, g.WorkspaceID, g.Access.Raw, s.opts.Require)
		}
		grants = append(grants, g)
	}
	if !c.tcp {
		// Opt out of QLab's 61s UDP idle disconnect; only accepted once connected.
		if err := c.send(ctx, "/udpKeepAlive", true); err != nil {
			return nil, err
		}
	}
	return grants, nil
}

// run watches the live link until it is lost, then re-establishes it, until
// that fails or Close cancels ctx.
func (s *Session) run(ctx context.Context) {
	defer close(s.runDone)
	var tick <-chan time.Time
	if s.opts.Heartbeat > 0 {
		t := time.NewTicker(s.opts.Heartbeat)
		defer t.Stop()
		tick = t.C
	}
	for {
		l := s.link.Load()
		var cause error
		select {
		case <-ctx.Done():
			return
		case <-l.c.done:
			cause = l.c.err
		case <-tick:
			err := s.heartbeat(ctx, l)
			if err == nil || ctx.Err() != nil {
				continue
			}
			cause = fmt.Errorf("heartbeat: %w", err)
		}

		s.log.Warn("connection lost, reconnecting", "error", cause)
		s.link.Store(nil)
		l.c.close()
		s.setState(Connecting, cause)
		nl, err := s.reestablish(ctx, cause)
		if ctx.Err() != nil {
			if nl != nil {
				nl.c.close()
			}
			return
		}
		if err != nil {
			s.log.Error("reconnect failed", "error", err)
			s.end(err)
			return
		}
		s.link.Store(nl)
		s.setState(Connected, nil)
	}
}

// checks are the requests that together prove l alive: a thump for every
// connected workspace, or /version when there is none.
func (l *link) checks() []func(context.Context) error {
	if len(l.grants) == 0 {
		return []func(context.Context) error{func(ctx context.Context) error {
			_, err := l.c.version(ctx)
			return err
		}}
	}
	var out []func(context.Context) error
	for _, g := range l.grants {
		out = append(out, func(ctx context.Context) error { return l.c.thump(ctx, g.WorkspaceID) })
	}
	return out
}

// ping runs every check once and returns the round-trip time.
func (l *link) ping(ctx context.Context) (time.Duration, error) {
	start := time.Now()
	for _, check := range l.checks() {
		if err := check(ctx); err != nil {
			return 0, err
		}
	}
	return time.Since(start), nil
}

// heartbeat runs every check, repeating one that goes unanswered over UDP.
// An answer from QLab, even a refusal, is final.
func (s *Session) heartbeat(ctx context.Context, l *link) error {
	tries, wait := 1, s.opts.Timeout
	if !l.c.tcp {
		tries, wait = heartbeatTries, s.opts.Timeout/2
	}
	for _, check := range l.checks() {
		for try := 1; ; try++ {
			cctx, cancel := context.WithTimeout(ctx, wait)
			err := check(cctx)
			unanswered := cctx.Err() != nil && ctx.Err() == nil
			cancel()
			if err == nil {
				break
			}
			if !unanswered || try >= tries {
				return err
			}
			s.log.Debug("heartbeat unanswered, trying again", "try", try)
		}
	}
	return nil
}

// end finishes the session once: Err, the Disconnected state, then Done.
func (s *Session) end(err error) {
	s.endOnce.Do(func() {
		s.err = err
		cause := err
		if errors.Is(err, ErrClosed) {
			cause = nil // closed on request: nothing went wrong
		}
		s.setState(Disconnected, cause)
		close(s.done)
	})
}

func (s *Session) setState(st State, cause error) {
	if State(s.state.Swap(int32(st))) == st && cause == nil {
		return
	}
	s.log.Info("state", "state", st.String(), "cause", cause)
	if s.opts.OnState != nil {
		s.callbacks.post(func() { s.opts.OnState(s, st, cause) })
	}
}

// Close says goodbye to QLab (/disconnect, and over UDP withdraws the
// keep-alive), closes the connection and ends the session with ErrClosed. It
// doesn't wait for callbacks, so they may call it.
func (s *Session) Close() error {
	s.cancel()
	<-s.runDone
	if l := s.link.Swap(nil); l != nil {
		if len(l.grants) > 0 {
			ctx, cancel := context.WithTimeout(context.Background(), goodbyeTimeout)
			if !l.c.tcp {
				l.c.send(ctx, "/udpKeepAlive", false)
			}
			l.c.send(ctx, "/disconnect")
			cancel()
		}
		l.c.close()
	}
	s.end(ErrClosed)
	return nil
}

func (s *Session) current() (*link, error) {
	if l := s.link.Load(); l != nil {
		return l, nil
	}
	select {
	case <-s.done:
		return nil, s.err
	default:
		return nil, ErrNotConnected
	}
}

// Send transmits a message without waiting for a reply. See osc.Encode for
// the argument types; plain Go numbers work. A message identical to the previous one is
// sent anyway, and QLab ignores it if it arrives within ~100ms.
func (s *Session) Send(address string, args ...any) error {
	l, err := s.current()
	if err != nil {
		return err
	}
	return l.c.send(context.Background(), address, args...)
}

// SendRaw transmits an already-encoded OSC packet (unframed; it is SLIP-framed
// over TCP), for relaying traffic without decoding it.
func (s *Session) SendRaw(pkt []byte) error {
	l, err := s.current()
	if err != nil {
		return err
	}
	return l.c.sendRaw(context.Background(), pkt)
}

// Request sends a message and returns QLab's /reply to it, uninterpreted:
// qlabmsg.ParseReply reads its JSON. Only messages that return something
// get a reply, so for an action like /go it waits until ctx ends. Unlike
// Send, it first waits out QLab's duplicate window, so a repeated query is
// never swallowed.
//
// QLab's replies don't say which request they answer. After a Request has
// given up, the next one to the same address may therefore take up to 250ms
// longer while it makes sure it isn't getting the earlier one's late reply.
func (s *Session) Request(ctx context.Context, address string, args ...any) (osc.Message, error) {
	l, err := s.current()
	if err != nil {
		return osc.Message{}, err
	}
	return l.c.request(ctx, address, args...)
}

// Version asks QLab for its version, e.g. "5.6.2".
func (s *Session) Version(ctx context.Context) (string, error) {
	l, err := s.current()
	if err != nil {
		return "", err
	}
	return l.c.version(ctx)
}

// Workspaces lists the open workspaces. It needs no passcode, so a
// NoWorkspace session can use it to choose one.
func (s *Session) Workspaces(ctx context.Context) ([]Workspace, error) {
	l, err := s.current()
	if err != nil {
		return nil, err
	}
	return l.c.workspaces(ctx)
}

// Ping runs the heartbeat check once, now, and returns its round-trip time.
// Over UDP a single lost packet makes it fail, unlike the heartbeat itself.
func (s *Session) Ping(ctx context.Context) (time.Duration, error) {
	l, err := s.current()
	if err != nil {
		return 0, err
	}
	return l.ping(ctx)
}

// Grants lists the workspaces the current connection was granted; empty for
// NoWorkspace, and while reconnecting.
func (s *Session) Grants() []Grant {
	if l := s.link.Load(); l != nil {
		return append([]Grant(nil), l.grants...)
	}
	return nil
}

// RemoteAddr is the address actually connected to, or "" while reconnecting.
func (s *Session) RemoteAddr() string {
	if l := s.link.Load(); l != nil {
		return l.c.remote
	}
	return ""
}

func (s *Session) Target() Target        { return s.target }
func (s *Session) State() State          { return State(s.state.Load()) }
func (s *Session) Done() <-chan struct{} { return s.done }

// Err is nil while the session lives, then why it ended: ErrClosed after
// Close, otherwise the last reconnect's failure.
func (s *Session) Err() error {
	select {
	case <-s.done:
		return s.err
	default:
		return nil
	}
}
