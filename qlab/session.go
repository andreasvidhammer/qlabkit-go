package qlab

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/osc"
)

// Session is a managed connection to one QLab application: it dials, runs
// the handshake, checks liveness, and on loss redials and repeats the
// handshake for up to Options.ReconnectFor. A Session runs once. When it ends,
// on its own or by Close, Done closes and Err says why; to try again, Open a
// new one.
//
// It says nothing about what to send. Anything an app sets up after
// connecting, such as /updates, it should redo on every OnState(Connected).
type Session struct {
	target    Target
	opts      Options
	log       *slog.Logger
	callbacks dispatcher

	front string // the workspace FrontWorkspace turned out to be, once connected

	client atomic.Pointer[client] // nil while reconnecting
	state  atomic.Int32

	ctx     context.Context // ends when Close is called
	cancel  context.CancelFunc
	runDone chan struct{} // closed once nothing but Close touches the client

	ended  context.Context // ends with the session; its Cause is Err
	finish context.CancelCauseFunc
}

// Open connects to t and returns once the handshake has succeeded, or with
// the reason it failed. ctx bounds only the opening; the Session lives until
// Close or until it fails for good.
func Open(ctx context.Context, t Target, o Options) (*Session, error) {
	o = o.withDefaults()
	if err := validate(t, o); err != nil {
		return nil, err
	}
	s := &Session{target: t, opts: o, log: o.Logger.With("target", t.String()), runDone: make(chan struct{})}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.ended, s.finish = context.WithCancelCause(context.Background())
	// A callback has the Session already, so it can Close it while it opens.
	opening, stop := context.WithCancel(ctx)
	defer stop()
	defer context.AfterFunc(s.ctx, stop)()

	s.setState(Connecting, nil)
	c, err := s.establish(opening)
	if err != nil {
		if s.ctx.Err() != nil {
			err = ErrClosed
		}
		s.cancel()
		s.end(err)
		close(s.runDone)
		return nil, err
	}
	s.client.Store(c)
	s.setState(Connected, nil)
	go s.run()
	return s, nil
}

func validate(t Target, o Options) error {
	switch {
	case t.Network != "tcp" && t.Network != "udp":
		return fmt.Errorf("qlab: unsupported network %q", t.Network)
	case len(t.Addrs) == 0:
		return fmt.Errorf("qlab: %s has no %s address", t.Name, t.Network)
	case o.Scope == WorkspaceID(""):
		return errors.New("qlab: empty workspace ID")
	case o.Scope == NoWorkspace && (o.Passcode != "" || o.Require != Access{}):
		return errors.New("qlab: Passcode and Require need a workspace scope")
	}
	return nil
}

func (s *Session) udp() bool { return s.target.Network == "udp" }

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

// establish opens the first client, in up to Attempts rounds. QLab's own
// rejections end it at once.
func (s *Session) establish(ctx context.Context) (*client, error) {
	for attempt := 1; ; attempt++ {
		c, err := s.round(ctx)
		if err == nil || definite(err) || attempt >= s.opts.Attempts {
			return c, err
		}
		if !sleep(ctx, retryDelay) {
			return nil, ctx.Err()
		}
	}
}

// reestablish replaces a client lost to cause, trying for up to ReconnectFor.
// QLab's own rejections end it early, except ErrNoWorkspace: a restarted QLab
// answers before it has reopened the workspace.
func (s *Session) reestablish(cause error) (*client, error) {
	if s.opts.ReconnectFor < 0 {
		return nil, cause
	}
	ctx, cancel := context.WithTimeout(s.ctx, s.opts.ReconnectFor)
	defer cancel()
	if errors.Is(cause, ErrNoWorkspace) && !sleep(ctx, retryDelay) { // still closing
		return nil, cause
	}
	for delay := retryDelay; ; delay = min(2*delay, maxRetryDelay) {
		c, err := s.round(ctx)
		if err == nil {
			return c, nil
		}
		if ctx.Err() == nil { // else it was cut short, and says less than the last one
			if definite(err) && !errors.Is(err, ErrNoWorkspace) {
				return nil, err
			}
			cause = err
		}
		if !sleep(ctx, delay) {
			return nil, fmt.Errorf("qlab: gave up reconnecting after %s: %w", s.opts.ReconnectFor, cause)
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
func (s *Session) round(ctx context.Context) (*client, error) {
	var errs []error
	for _, addr := range s.target.Addrs {
		c, err := s.attempt(ctx, addr)
		if err == nil {
			return c, nil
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

func (s *Session) attempt(ctx context.Context, addr string) (*client, error) {
	ctx, cancel := context.WithTimeout(ctx, s.opts.Timeout)
	defer cancel()
	c, err := s.dial(ctx, addr)
	if err != nil {
		return nil, err
	}
	if c.grants, err = s.handshake(ctx, c); err != nil {
		c.close()
		return nil, err
	}
	if s.opts.Scope == FrontWorkspace {
		s.front = c.grants[0].WorkspaceID
	}
	return c, nil
}

// run watches the live client until it is lost, then replaces it, until that
// fails or Close is called.
func (s *Session) run() {
	defer close(s.runDone)
	for {
		c := s.client.Load()
		cause := s.watch(c)
		if s.ctx.Err() != nil {
			return
		}
		s.log.Warn("connection lost, reconnecting", "error", cause)
		s.client.Store(nil)
		c.close()
		s.setState(Connecting, cause)

		c, err := s.reestablish(cause)
		if err != nil {
			if s.ctx.Err() == nil {
				s.log.Error("reconnect failed", "error", err)
				s.end(err)
			}
			return
		}
		s.client.Store(c)
		if s.ctx.Err() != nil {
			return // Close says goodbye to it
		}
		s.setState(Connected, nil)
	}
}

// watch runs heartbeats until c is lost, and returns why, or until Close.
func (s *Session) watch(c *client) error {
	var tick <-chan time.Time // never, without a heartbeat
	if s.opts.Heartbeat > 0 {
		t := time.NewTicker(s.opts.Heartbeat)
		defer t.Stop()
		tick = t.C
	}
	for {
		select {
		case <-s.ctx.Done():
			return s.ctx.Err()
		case <-c.ctx.Done():
			return context.Cause(c.ctx)
		case <-tick:
			if err := s.heartbeat(c); err != nil {
				c.failShared(fmt.Errorf("heartbeat: %w", err))
				return context.Cause(c.ctx)
			}
		}
	}
}

// heartbeat makes every check, repeating one that goes unanswered over UDP.
// An answer from QLab, even a refusal, is final.
func (s *Session) heartbeat(c *client) error {
	tries, wait := 1, s.opts.Timeout
	if s.udp() {
		tries, wait = heartbeatTries, s.opts.Timeout/2
	}
	for _, address := range c.checks() {
		for try := 1; ; try++ {
			ctx, cancel := context.WithTimeout(s.ctx, wait)
			_, err := c.call(ctx, address)
			cancel()
			if err == nil {
				break
			}
			if try == tries || !errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			s.log.Debug("heartbeat unanswered, trying again", "try", try)
		}
	}
	if s.udp() && len(c.grants) > 0 {
		ctx, cancel := context.WithTimeout(s.ctx, wait)
		defer cancel()
		return c.checkRemembered(ctx)
	}
	return nil
}

// checkRemembered fails if QLab no longer counts us as connected, over UDP:
// it restarted between two heartbeats, or another session on our reply port
// said goodbye. A thump doesn't tell, since QLab answers it for anyone, but
// the keep-alive the handshake turned on is then off. No answer proves
// nothing; the next heartbeat asks again.
func (c *client) checkRemembered(ctx context.Context) error {
	kept, err := query[bool](ctx, c, "/udpKeepAlive")
	if err == nil && !kept || errors.Is(err, ErrDenied) {
		return errForgotten
	}
	return nil
}

// checks are the requests that together prove c alive: a thump for every
// connected workspace, or /version when there is none.
func (c *client) checks() []string {
	if len(c.grants) == 0 {
		return []string{"/version"}
	}
	var out []string
	for _, g := range c.grants {
		out = append(out, "/workspace/"+g.WorkspaceID+"/thump")
	}
	return out
}

// end finishes the session: the Disconnected state, then Err and Done. Only
// the first call counts.
func (s *Session) end(err error) {
	cause := err
	if errors.Is(err, ErrClosed) {
		cause = nil // closed on request: nothing went wrong
	}
	if s.ended.Err() == nil {
		s.setState(Disconnected, cause)
	}
	s.finish(err)
}

func (s *Session) setState(st State, cause error) {
	if State(s.state.Swap(int32(st))) == st && cause == nil {
		return
	}
	s.log.Info("state", "state", st.String(), "cause", cause)
	if s.opts.OnState != nil {
		s.callbacks.post(func() { s.opts.OnState(s, st, cause) }, st == Disconnected)
	}
}

func (s *Session) onMessage(m osc.Message) {
	if s.opts.OnMessage != nil {
		s.callbacks.post(func() { s.opts.OnMessage(s, m) }, false)
	}
}

func (s *Session) onPacket(p Packet) {
	s.callbacks.post(func() { s.opts.Trace(p) }, false)
}

// Close says goodbye to QLab (/disconnect, and over UDP withdraws the
// keep-alive), closes the connection and ends the session with ErrClosed. It
// doesn't wait for callbacks, so they may call it.
func (s *Session) Close() error {
	s.cancel()
	<-s.runDone
	if c := s.client.Swap(nil); c != nil {
		if len(c.grants) > 0 {
			ctx, cancel := context.WithTimeout(context.Background(), goodbyeTimeout)
			defer cancel()
			if s.udp() {
				c.send(ctx, "/udpKeepAlive", false)
			}
			c.send(ctx, "/disconnect")
		}
		c.close()
	}
	s.end(ErrClosed)
	return nil
}

// current is the live client. While there is none, it is a stand-in on which
// every send fails with the reason.
func (s *Session) current() *client {
	if c := s.client.Load(); c != nil {
		return c
	}
	err := cmp.Or(s.Err(), ErrNotConnected)
	return &client{session: s, ctx: s.ended, out: newSender(func([]byte) error { return err })}
}

// Send transmits a message without waiting for a reply. See osc.Encode for
// the argument types; plain Go numbers work. A message identical to the
// previous one is sent anyway, and QLab ignores it if it arrives within
// ~100ms.
func (s *Session) Send(address string, args ...any) error {
	return s.current().send(context.Background(), address, args...)
}

// SendRaw transmits an already-encoded OSC packet (unframed; it is SLIP-framed
// over TCP), for relaying traffic without decoding it.
func (s *Session) SendRaw(pkt []byte) error {
	return s.current().sendRaw(context.Background(), pkt)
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
	return s.current().request(ctx, address, args...)
}

// Version asks QLab for its version, e.g. "5.6.2".
func (s *Session) Version(ctx context.Context) (string, error) {
	return s.current().version(ctx)
}

// Workspaces lists the open workspaces. It needs no passcode, so a
// NoWorkspace session can use it to choose one.
func (s *Session) Workspaces(ctx context.Context) ([]Workspace, error) {
	return s.current().workspaces(ctx)
}

// Ping checks once, now, that QLab answers, and returns the round-trip time.
// Over UDP a single lost packet makes it fail, unlike the heartbeat.
func (s *Session) Ping(ctx context.Context) (time.Duration, error) {
	c, start := s.current(), time.Now()
	for _, address := range c.checks() {
		if _, err := c.call(ctx, address); err != nil {
			return 0, err
		}
	}
	return time.Since(start), nil
}

// Grants lists the workspaces the current connection was granted; empty for
// NoWorkspace, and while reconnecting.
func (s *Session) Grants() []Grant { return slices.Clone(s.current().grants) }

// RemoteAddr is the address actually connected to, or "" while reconnecting.
func (s *Session) RemoteAddr() string { return s.current().remote }

func (s *Session) Target() Target        { return s.target }
func (s *Session) State() State          { return State(s.state.Load()) }
func (s *Session) Done() <-chan struct{} { return s.ended.Done() }

// Err is nil while the session lives, then why it ended: ErrClosed after
// Close, otherwise the last reconnect's failure.
func (s *Session) Err() error { return context.Cause(s.ended) }
