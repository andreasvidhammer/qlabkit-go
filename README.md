# qlabkit-go

An open-soruce Go library, for **discovery, handshake and connection management** with QLab 5 over its **public** OSC API.
Not a port of Figure 53's F53OSC or QLabKit.objc, although it covers a lot of similar ground. It doesn't include QLabKit's cue and workspace model, or encrypted connections.

Not affiliated with or endorsed by Figure 53 LLC.

Find QLab 5 on the local network via Bonjour (mDNS/DNS-SD) or by typed-in
address, run QLab's connect handshake, and keep the connection alive, over
QLab's public OSC API. Pure Go, no cgo.

```
go get github.com/andreasvidhammer/qlabkit-go
```

```
osc/            OSC 1.0 codec, SLIP framing, console-line parsing; no QLab knowledge
qlab/           discovery, handshake and connection management (imports osc)
qlabmsg/        QLab payloads: the /reply JSON envelope, pretty-printing (imports osc)
internal/mdns/  minimal RFC 6762 browser used by qlab
cmd/qlabscan/   CLI: list servers + workspaces, optionally /connect
```

`qlab` and `qlabmsg` don't import each other: an app can use discovery and
connections without any JSON handling, or format QLab messages it got from
anywhere without opening a connection. Neither holds app logic. What to send
after connecting, including `/updates`, is up to the app.

## Usage

```go
// Discovered: onChange gets the full sorted list on every change.
go qlab.Browse(ctx, func(servers []qlab.Server) { ... })
t := server.Target("tcp")                       // or "udp"

// Or each server with the workspaces it has open, which Bonjour doesn't
// advertise: listed over OSC when a server appears, then every Poll (5 s),
// on one connection per server.
go qlab.BrowseWorkspaces(ctx, qlab.BrowseOptions{}, func(ls []qlab.Listing) {
	// ls[i].Server, ls[i].Workspaces (each with its QLab version), ls[i].Err
})

// Or typed in: "tcp://host:port", "udp://host", "host:port", "host".
t, err := qlab.ParseTarget("udp://10.0.1.20")

// Either way, Open dials, runs the handshake and returns a live Session.
s, err := qlab.Open(ctx, t, qlab.Options{
	Scope:     qlab.FrontWorkspace,             // or WorkspaceID(id), AllWorkspaces, NoWorkspace
	Passcode:  "1234",                          // optional
	Require:   qlab.Access{Control: true},      // optional
	OnState:   func(s *qlab.Session, st qlab.State, cause error) { ... },
	OnMessage: func(s *qlab.Session, m osc.Message) { ... }, // everything not claimed by a Request
	Trace:     func(p qlab.Packet) { ... },     // every packet, both directions
})
defer s.Close()

s.Send("/go")                                   // fire and forget
s.Send("/cue/1/preWait", 0.5)                   // plain Go numbers work
s.SendRaw(pkt)                                  // relay pre-encoded OSC
m, err := s.Request(ctx, "/cue/1/name")         // raw osc.Message reply

// Reading the reply is qlabmsg's job.
r, err := qlabmsg.ParseReply(m)                 // r.Status, r.WorkspaceID, r.Data
err = r.Err()                                   // nil, ErrDenied or ErrFailed
```

A `Session` heartbeats every 20 s (`/workspace/{id}/thump`, or `/version`
with `NoWorkspace`). Over UDP it takes three unanswered heartbeats in a row to
call the connection lost, so one dropped packet doesn't matter. After a loss it
redials and repeats the handshake for up to `ReconnectFor` (default 2 minutes,
enough for a QLab restart). QLab's own rejections, such as a bad passcode, are
never retried. The one exception is a missing workspace while reconnecting,
since a restarted QLab may not have reopened it yet. If reconnecting fails, the
session ends: `Done()` closes and `Err()` says why. A session runs only once,
so to try again you `Open` a new one. `Attempts` (default 3) applies to `Open`.

**Callbacks** run one at a time, in order, on a goroutine of their own per
session. They may block and may call any `Session` method, including `Request`
and `Close`. They are passed the session because the first `Connected` can
arrive before `Open` has returned. Set up anything the app needs after
connecting there, and it is redone after every reconnect:

```go
OnState: func(s *qlab.Session, st qlab.State, cause error) {
	if st == qlab.Connected {
		s.Send("/updates", true)
	}
},
```

`Close` doesn't wait for callbacks. `Disconnected` is always the last one.

**OSC arguments:** `int` and `int32` are sent as `i`, `float64` and `float32`
as `f`, and `string`, `[]byte`, `bool`, `nil`, `int64` (`h`), `osc.TimeTag` and
`osc.Impulse` as their own types. A received message with an argument type
this package doesn't know is discarded, as the OSC spec asks, and logged.

```bash
go run ./cmd/qlabscan                                    # browse 3s, query each
go run ./cmd/qlabscan -watch                             # live list
go run ./cmd/qlabscan -target udp://10.0.1.20            # manual address
go run ./cmd/qlabscan -connect <workspace-id|front|all> -passcode 1234 [-net udp]
go test -race ./...
```

## What QLab advertises (observed on 5.6.2 / 5.6.3)

| Service type        | Port  | Notes |
|---------------------|-------|-------|
| `_qlab._tcp`        | 53000 | OSC over TCP (SLIP-framed) |
| `_qlab._udp`        | 53000 | OSC over UDP |
| `_qlab_state._tcp`  | 54000 | Not in the public OSC dictionary; deliberately ignored |

- **One instance per OSC port, not per workspace.** Usually that is one per
  running QLab app. But a workspace set to its own port makes the app advertise
  a second instance, with the same `uid`, and `/workspaces` lists that workspace
  only on that port (seen on 5.6.6). The instance name
  is the Mac's computer name (macOS may suffix it, e.g. `(2)`). Workspaces are
  listed with `/workspaces` over OSC, which needs no passcode.
- **TXT records** (identical on all three types):
  - `uid=AB12C-DEF-GH345`: opaque per-installation ID, stable across renames.
    `Server.Key()` combines it with the port.
  - `version=` followed by **8 raw bytes**, a little-endian integer equal to
    QLab's `CFBundleVersion` (`E2 15 00 00 00 00 00 00` = 5602 for 5.6.2). It's
    binary, so DNS tools show it as `\DDD` escapes. Use `/version` for the
    display string.
- QLab answers on loopback (127.0.0.1) as well as the LAN interface, so
  address caching is per interface (RFC 6762 cache-flush is interface-scoped).

## OSC behaviours worth knowing

These were measured against live instances. Each is handled in package `qlab`.

1. **QLab drops a message that is byte-identical to the previous one if it
   arrives within ~80–100 ms**, over both TCP and UDP. A different message in
   between resets this. `Send` leaves it alone (it de-duplicates double-fired
   actions), but `Request` waits out the window, timed from the previous
   reply's arrival. Otherwise a repeated query hangs until its timeout.
2. **UDP replies go to port 53001, from a random source port.** `/udpReplyPort`
   can move them, but QLab may answer it with `denied` until a workspace
   `/connect` has succeeded, and both that answer and the connect's reply go to
   53001. So every UDP session in a process shares one socket bound to 53001
   and routes replies by source IP. If another process holds 53001, `Open`
   fails with `ErrReplyPortBusy`: use TCP there.
3. **`/workspace/{id}/connect` reply data:** `ok:view|edit|control` (the
   granted subset), `badpass`, or `error`. **`ok:` with an empty list** means
   "accepted, nothing granted". This is what a passcode-protected workspace
   returns when no passcode is sent. The handshake reports it as `ErrNoAccess`,
   and later messages get `denied`. A bare `/connect` goes to the front
   workspace, and its reply (`/reply/connect`) names it in `workspace_id`.
   No passcode is sent as no argument at all: `/connect ""` is a different
   message on the wire.
4. **`/updates` is application-level** in QLab 5. `/workspace/{id}/updates`
   replies `error`.
5. UDP clients are forgotten after 61 s of silence unless `/udpKeepAlive true`
   is sent. The handshake sends it over UDP after a successful connect;
   `Close` withdraws it and sends `/disconnect`.
6. **QLab accepts several clients at once** (5.6.3: three TCP connections, and
   three UDP sessions sharing 53001, each with its own heartbeat).
7. **Replies carry no ID**, only the address they answer, so they are matched
   to requests in the order sent. When a `Request` has timed out, its reply may
   still come. For 5 s after that, the next `Request` to the same address
   holds a reply for up to 250 ms to see whether a second one follows, and if
   so takes that one. This makes a mix-up unlikely, not impossible: a reply
   later than that can still be taken for the next one's.

## mDNS browser notes

- It binds 224.0.0.251:5353 with SO_REUSEPORT to share the port with
  mDNSResponder. If that fails, it falls back to RFC 6762 §6.7 "legacy
  unicast" queries.
- Queries go out at 1, 2, 4, 8 and 16 s, then every 30 s. An instance that
  misses 3 refreshes is dropped, so a crashed or unplugged Mac disappears in
  about 90 s instead of after its 75-minute PTR TTL. Goodbye packets (TTL 0)
  remove it immediately.
- Network interfaces are listed again every 2 s. A new one, or one with a new
  address, is queried at once, and addresses learnt on one that is gone are
  dropped. Starting without a network is not an error. A socket that fails
  is replaced.
- IPv4 transport only; AAAA records are still collected.
- **macOS Local Network privacy:** a GUI app needs `NSLocalNetworkUsageDescription`
  and `NSBonjourServices` in its Info.plist. The first launch triggers the
  system prompt.

```xml
<key>NSLocalNetworkUsageDescription</key>
<string>Finds QLab on your local network and connects to it over OSC.</string>
<key>NSBonjourServices</key>
<array>
    <string>_qlab._tcp</string>
    <string>_qlab._udp</string>
</array>
```

## License

[MIT](LICENSE)
