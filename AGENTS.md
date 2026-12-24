# AGENTS.md

This file provides guidance to coding agents working in this repository.

## What this is

`qlabkit-go` (module `github.com/andreasvidhammer/qlabkit-go`) is a reusable, open-source Go
library for **discovery, handshake and connection management** with QLab 5 over its **public** OSC
API, with an optional **live model** of a workspace on top. It is verified against live QLab 5.6.2 to 5.6.6. It is meant as a foundation for any Go app that talks to QLab, with discovered and typed-in addresses supported equally.

**Scope rule:** `qlab`, `qlabmsg` and `osc` are not opinionated about OSC after the connection is made. They
support every connection flavour equally (TCP/UDP, discovered/manual, with or without a
passcode, any workspace scope). App logic, such as subscribing to `/updates`, whitelists,
routing, counters or UI, stays in the apps. `model` is the one exception: it subscribes to
`/updates` and knows what a cue is, and only apps that import it get that. Nothing else may import
`model`, and UI, databases, change logs and wrapped editing (creating, moving, deleting cues) stay
out of it.

**Ground rule:** everything here is built around the public OSC dictionary
(https://qlab.app/docs/v5/scripting/osc-dictionary-v5) and what QLab openly advertises over mDNS.
Undocumented messages may be used as a hint to read something again, never relied on. Figure 53's
open-source QLabKit.objc may inform design, but no code is copied from it.

[README.md](README.md) is a short, human-readable introduction with basic usage. Protocol findings
and internals belong here, under [QLab protocol findings](#qlab-protocol-findings). Keep that
section current when you learn something new about QLab.

## Commands

One Go module, at the repo root.

```bash
go test -race ./...                       # library tests (no QLab or network needed)
go test ./qlab -run TestScopes -v         # single test
go test ./osc -run '^$' -fuzz FuzzDecode -fuzztime 30s   # Decode must never panic
go vet ./... && gofmt -l .

go run ./cmd/qlabscan                     # live: browse 3s, then /version + /workspaces on each server
go run ./cmd/qlabscan -watch              # live discovery list, prints on every change
go run ./cmd/qlabscan -target udp://10.0.1.20               # manual address instead of Bonjour
go run ./cmd/qlabscan -connect <workspace-id|front|all> -passcode <code> [-net udp]   # handshake + ping + /updates

go run ./cmd/qlabremote [-control]        # live: a cue list in the terminal; -control lets it GO and stop
go run ./cmd/qlabprobe                    # live, read-only: log updates while someone plays cues by hand
go run ./cmd/qlabprobe -model             # live, read-only: log what model makes of them, then compare with a fresh read
```

`qlabremote` and `qlabprobe` look for QLab on the network, or take `-target host:port`. The port
matters: a workspace can have its own. `qlabprobe` prints no names, numbers, notes or paths.

Run `qlabscan` against real QLab instances to check any change to discovery or the connection
code. The unit tests encode observed behaviour, but only a live run can confirm it.

## Architecture

Packages: `osc` (codec, no QLab knowledge) is imported by both `qlab` (discovery, handshake,
connection management) and `qlabmsg` (QLab payloads: the `/reply` JSON envelope,
pretty-printing). **`qlab` and `qlabmsg` must not import each other**, so an app can use either
alone. `qlab` exports no payload types: `Request` returns the raw `osc.Message`. The handshake
keeps its own unexported copy of the reply envelope (`handshake.go`) rather than importing
`qlabmsg`. `model` uses all three and is imported by none of them. `internal/mdns` is used only by `qlab`. `cmd/qlabscan` is a diagnostic CLI built on the
public API. The library must never import a GUI or app framework.

### `internal/mdns/`: a browser written for this project instead of a library dependency

It replaces `brutella/dnssd`, which sends only one query, never reports TXT changes, and only
expires records while packets are arriving. The design rests on a **derive-and-diff loop**:
`cache.go` keeps the raw records (PTR, SRV, TXT, addresses). Each time a packet arrives or the
1-second tick fires, `run` (`browser.go`) derives a sorted `[]Instance` list from them and calls
`OnChange` only if it differs from the last one. Add, update and remove all fall out of that one
comparison, so don't add separate event paths. On every tick, `maintain` replaces a socket that
failed, lists the network interfaces (`updateIfaces`: join new ones, forget addresses from lost
ones) and sends the browse query when it is due.

Non-obvious rules the tests lock in:
- **Addresses are cached by (interface index, host).** The cache-flush bit applies per
  interface, and QLab answers on `lo0` (127.0.0.1) as well as on the LAN interface. A single
  shared set would flap.
- **An instance is dropped after 3 missed refreshes** (`3 × Refresh`, about 90 s by default),
  not when its 75-minute PTR TTL runs out: `ingest` caps the PTR's expiry at that. This only works
  because our queries carry no known answers, so responders always reply.
- **`miekg/dns` gives back names and TXT strings in presentation format.** Run them through
  `unescape()` to get raw bytes (`\032`, `\DDD`). QLab's TXT `version` is binary.
- The socket binds `224.0.0.251:5353`, not `0.0.0.0`, so Go sets SO_REUSEPORT and can share
  the port with mDNSResponder. If that fails, it falls back to legacy unicast. That mode stretches
  TTLs, because unicast answers cap them at 10 s.
- Queries go out at 1, 2, 4, 8 and 16 s, then every 30 s. Goodbye packets (TTL 0) remove an
  instance at once.
- **A new interface, or one with a new address, is queried at once.** Starting without a network is
  not an error.
- IPv4 transport only; AAAA records are still collected.
- Only responses are ingested. Other hosts' queries carry known-answer lists that look like
  answers.

### `qlab/`

- **`discovery.go`:** merges the `_qlab._tcp` and `_qlab._udp` registrations by (name, host)
  into one `Server` per advertised OSC port, and re-sorts the union of their addresses (`mdns.SortAddrs`):
  each instance is sorted, but the `_tcp` record can resolve only on `lo0` while `_udp` already
  has the LAN address, which put `fe80::1%lo0` first. Workspaces are not advertised; list them
  with `/workspaces` over OSC. `Server.Key()` is TXT `uid` plus the port: a workspace
  with its own port makes one app advertise two instances with the same `uid`. `Build` is QLab's
  `CFBundleVersion`; take the display version from `/version`, or from a workspace's `version`
  field in the `/workspaces` reply (it is the QLab version, e.g. `5.6.2`).
- **`workspaces.go`:** `BrowseWorkspaces` is `Browse` plus each server's open workspaces, for
  apps that show a flat workspace list. `watchWorkspaces` runs one `poller` goroutine per server,
  which asks at once and every `Poll` (5 s) after that, because opening or closing a workspace
  changes no Bonjour record. A poller keeps one `NoWorkspace` TCP session and replaces it when a
  query on it fails. A server without TCP gets a short-lived UDP session instead, so the reply port
  isn't held between polls. It uses the same derive-and-diff idea as `internal/mdns`: `onChange`
  fires only when the combined list differs, and a server appears once its first query finishes.
- **`target.go`:** `Target` is what `Open` takes, from `ParseTarget` (manual) or
  `Server.Target` (discovered). Both are dialled the same way.
- **`client.go`:** unexported `client`, one transport connection of a Session, TCP or UDP. It lives
  until `fail`, whose first reason becomes the cause of `client.ctx`. `receive` handles an incoming
  packet: anything that matches no request goes to `Options.OnMessage`. `Trace` sees every packet.
- **`sender.go`:** per QLab endpoint, the only way out. One packet is written at a time (`writing`),
  in a goroutine of its own, so a peer that stops reading can't block `Close`, a heartbeat or a
  `Request` past its context; over TCP a write deadline then ends the client. It also holds the
  duplicate window and the FIFO of pending requests by address. A request is queued while it holds
  `writing`, so queue order is send order. Neither `writing` nor the lock is held while waiting out
  the window, or a repeated `Request` would delay a `/go`. `deliver` matches `"/reply"+address`,
  falling back to the JSON `address` field. An abandoned request stays queued for `lateWindow` to
  absorb its late reply; see the comment on `request` before touching this.
- **`dispatcher.go`:** the per-session callback queue. Callbacks never run on a goroutine that reads
  a socket, so they may call `Request`, and a slow one can't delay another session.
  Nothing posted after `Disconnected` runs.
- **`udp.go`:** `udpMux`, one socket per process on the UDP reply port, shared by every UDP
  client and routed by source IP (`IP.Equal`: the socket is dual-stack). Clients aimed at the
  same QLab share one `sender`, so the duplicate window and reply order span them.
- **`handshake.go`:** `/connect`, `/workspaces`, `/version`, `/thump`, and the error values.
  `definite()` marks QLab's own answers, which are never retried, except `ErrNoWorkspace` while
  reconnecting (`reestablish`): a restarted QLab answers before its workspace is open. A
  `FrontWorkspace` session reconnects to the workspace it first got (`Session.front`), by ID.
- **A closing workspace ends the client** (`checkClosed`), if the app has subscribed to `/updates`, so that
  the session reconnects and redoes its setup. Waiting for a heartbeat isn't enough: if the workspace is
  open again by then, a thump looks fine.
- **`options.go`:** `Scope`, `Options` with their defaults, and `State`.
- **`session.go`:** `Open` returns a connected `Session`. One goroutine (`run`) heartbeats,
  and on loss redials and repeats the handshake for up to `ReconnectFor`, then ends (`Attempts`
  is for `Open`). Over UDP, `heartbeatTries` unanswered thumps in a row count as a loss, and so does
  `/udpKeepAlive` reading false (`checkRemembered`), but not a missing answer to it. A UDP loss
  found by the heartbeat ends every client sharing the `sender` (`failShared`), so that each redoes its setup. A Session
  runs once, with no restart: to try again, `Open` a new one. That rules out
  restart-after-failure bugs. Callbacks get the Session as an argument, because they can run
  before `Open` returns, and may call `Close`, so `Close` must never wait for them.

### `model/`

A live, read-only copy of one workspace over TCP. `Snapshot`s are immutable and swapped in whole;
`Updates` is derive-and-diff again, comparing each loop's last snapshot with the newest.

- **`model.go`:** `Open`, the methods apps call, and `onMessage`, which only puts work on a to-do
  set (`work`). QLab's updates say where to look, not what changed.
- **`sync.go`:** `run` is the one goroutine that takes the to-do set and reads (`batch`). It
  publishes with `publish`, which edits a copy of the current snapshot under `mu`, because
  `followPlayback` publishes too. Cues are shared between snapshots and copied before a change
  (`draft.edit`). Never modify a published `Cue`.
  - The tree is always read whole, with one `/cueLists`, so a moved cue is never in two places or
    in none. For a touched group or list, its child IDs are compared first (`reshaped`).
  - `Open` returns after the tree. The rest (`fill`) is read 32 cues at a time, and each batch also
    takes whatever was asked for or updated meanwhile.
  - A cue that QLab refuses in the middle of a batch is probably gone: the tree is read again, and
    the rest of the batch still lands. Any other error puts the batch back and re-reads everything.
  - A lost connection sets `down` until the next one has sent `/updates 1`. Subscribing before
    reading is what makes sure nothing is missed.
  - Playheads from updates are applied before a batch reads, since what is read then is newer. An
    update from before a lost connection must not overwrite it.
  - `readProps` waits for its workers even when one fails: they read `m.extra`, which belongs to `run`.
  - A property that was asked for but is missing from the reply is stored as `null`, so that it is
    seen to appear and disappear later. `/cueLists`' own properties are kept instead.
- **`playback.go`:** polls `/runningOrPausedCues`, because QLab says nothing when a pre-wait ends. A
  cue update or playhead update triggers a poll at once. A `Playing` is replaced only when it no
  longer predicts the clock within `playSlack`, so a progress bar costs no updates.
- **`diff.go`:** "moved" among siblings means not on the longest common subsequence, so moving one
  cue doesn't report the ones it passed.
- **`save.go`:** a snapshot as JSON. It looks like a `Cue`'s own JSON (`cueJSON`) but has its own
  type, so that changing one leaves the other alone. Bump `Format` if its shape changes.
- **`handle.go`:** a cue ID plus a `Model`, no state.

`fakeQLab` in `model/fake_test.go` is a second fake, with an editable workspace and the updates QLab
sends for each edit. It is TCP only and doesn't cover the connection quirks. `TestFuzzConverges`
makes random edits, half the time losing the connection too, and compares the result with a fresh read.

### macOS Local Network privacy

Any macOS GUI app built on this library needs `NSLocalNetworkUsageDescription` and
`NSBonjourServices` (`_qlab._tcp`, `_qlab._udp`) in its Info.plist. The README has the snippet.

## QLab protocol findings

All found by live measurement on 5.6.2, 5.6.3 and 5.6.6. The client depends on them.

### What QLab advertises

| Service type | Usual port | Notes |
|--------------|------------|-------|
| `_qlab._tcp` | 53000      | OSC over TCP (SLIP-framed) |
| `_qlab._udp` | 53000      | OSC over UDP |

- **One instance per OSC port, not per workspace.** Usually that is one per running QLab app. But a
  workspace set to its own port makes the app advertise a second instance, with the same `uid`, and
  `/workspaces` lists that workspace only on that port (seen on 5.6.6). The instance name is the
  Mac's computer name (macOS may suffix it, e.g. `(2)`). `/workspaces` needs no passcode.
- **TXT records** (identical on both types):
  - `uid=AB12C-DEF-GH345`: opaque per-installation ID, stable across renames.
  - `version=` followed by **8 raw bytes**, a little-endian integer equal to QLab's
    `CFBundleVersion` (`E2 15 00 00 00 00 00 00` = 5602 for 5.6.2). It's binary, so DNS tools show
    it as `\DDD` escapes. Use `/version` for the display string.
- QLab answers on loopback (127.0.0.1) as well as the LAN interface.

### OSC behaviours

- **QLab ignores a message byte-identical to the previous one if it arrives within ~80–100 ms**,
  over TCP and UDP. A different message in between resets this, so `sender` remembers only the last
  packet (confirmed again on 5.6.6: A, B, A sent back to back all get replies). The window is per
  TCP connection: two sending the same message together each got all their replies (5.6.6).
  `Request` waits the window out, timed from the previous reply's *arrival*: QLab's clock starts
  when it receives the message, which on Wi-Fi is well after we send it. Otherwise a repeated query
  hangs until its timeout. `Send` deliberately doesn't wait, so double-fired actions stay
  de-duplicated. `TestRepeatedRequestsAllAnswered` fails if the guard is removed.
- **UDP replies go to the fixed port 53001, from random source ports.** `/udpReplyPort` can move
  them, but it is `denied` until a workspace connect succeeds, and both that answer and the connect
  reply go to 53001. So UDP binds 53001 (shared via `udpMux`) and filters by source IP only. If
  another process holds 53001, `Open` fails with `ErrReplyPortBusy`. There is no ephemeral-port
  fallback, since QLab would send the `/udpReplyPort` answer to the busy port anyway.
- **The `/workspace/{id}/connect` reply data is `ok:<view|edit|control subset>`, `badpass` or
  `error`.** `ok:` with an *empty* list means accepted with nothing granted: a protected
  workspace without its passcode. That maps to `ErrNoAccess`, and later messages get `denied`. A
  bare `ok` (the documented form) is accepted with unknown permissions, but never satisfies
  `Options.Require`.
- **A bare `/connect` leaves the choice of workspace to QLab.** With two open on one port, 5.6.6
  picks the first in the `/workspaces` list. That list follows neither the order of opening nor
  which one is in front. Its `/reply/connect` names it in `workspace_id`. That ID is then used for the
  `/workspace/{id}/thump` heartbeat. Without a passcode, `/connect` takes no argument at all:
  `/connect ""` is a different message on the wire.
- **`/updates` is application-level.** `/workspace/{id}/updates` replies `error`.
- **UDP clients are forgotten after 61 s of silence** unless `/udpKeepAlive true` is sent. The
  handshake sends it only after a successful UDP connect, because QLab ignores it before then.
  `Close` withdraws it and sends `/disconnect`.
- **A thump doesn't prove we are still connected.** QLab answers it for clients that never connected
  (5.6.6, TCP and UDP). After a quick QLab restart a UDP session therefore looked alive but got no
  updates. `/udpKeepAlive` without an argument reads back `true` only while the client is known.
- **QLab sees all our UDP sessions as one client**, so when one says goodbye, `/udpKeepAlive` and
  `/updates` turn off for the others too. They notice at their next heartbeat and reconnect.
- **QLab accepts several clients at once**: 3 TCP connections, or 3 UDP sessions sharing 53001,
  each with its own heartbeat (live on 5.6.3).
- **Replies carry no ID**, only the address they answer, so they are matched to requests in the
  order sent. When a `Request` has timed out, its reply may still come. For 5 s after that, the next
  `Request` to the same address holds a reply for up to 250 ms to see whether a second one follows,
  and if so takes that one. This makes a mix-up unlikely, not impossible: a reply later than that
  can still be taken for the next one's.

### Workspace behaviours

What `model` depends on. Measured on 5.6.2 for `qlab-mcp`, except where noted.

- `/cueLists` returns the whole tree with each cue's type, number, name, list name, colours,
  `flagged` and `armed`. 111 cues are 24 kB and took 4 ms on the same Mac (5.6.6).
- `valuesForKeys` leaves out keys a cue doesn't have, so one list of keys works for every type. It
  took 0.3 ms per cue on the same Mac (5.6.6), and it answers `colorName/live`.
- An edit sends updates 50 to 100 ms later, often twice. A setter that changes nothing sends none, and
  neither does an Audio cue's level. A moved cue gets no update; its old and new parents do.
- Deleting a cue sends an update for every cue that targeted it. The children of a deleted group get
  none.
- An update may name a cue that is already gone, which then answers `error` (5.6.6).
- `/update/workspace/{id}/cue_id/__root__` (undocumented) comes when the set of cue lists changed, but
  also whenever a cue starts, pauses or stops (5.6.6). So `model` compares the list IDs before it reads
  the tree again.
- A cue that starts, pauses, resumes, stops or ends sends an update for itself and its cue list,
  about 50 ms after a start and often again 100 ms later (5.6.6, Wait cues and a timeline group).
  Nothing comes when a pre-wait ends and the action begins. The dictionary doesn't promise any of
  this, so `model` polls too.
- A setter such as `/cue_id/{id}/name` gets no reply unless `/alwaysReply` is on (5.6.6).
- Renaming an audio patch in QLab's window sends `/update/workspace/{id}/settings/audio` (undocumented).
  Renaming it over OSC sends nothing (5.6.6). `model` reads its settings again after its own `Do` of a
  `/settings/` message. For another client's, the app has to call `Refresh`.
- `patchList` gives an audio patch's name with the device appended, while
  `/settings/audio/patchID/{id}/name` sets only the part before that. Writing back what was read
  doubles the device (5.6.6).
- `/runningOrPausedCues` includes cues in their pre-wait. Such a cue has `isRunning` true,
  `actionElapsed` 0 and `preWaitElapsed` below `preWait`. A paused cue has `isRunning` false.
  `/shallow` lists a playing group's children beside the group itself (5.6.6).
- **Closing a workspace or quitting QLab sends `/update/workspace/{id}/disconnect`** to subscribers of
  `/updates` (5.6.6). After a close, the TCP connection stays up and a thump answers `error`. A
  reopened workspace keeps its ID.
- **Edits that change what another cue shows are announced only for the edited cue** (5.6.6):
  renaming the target of an unnamed cue (its `listName` is "fade " and the target's), or the
  pre-wait of a cue in a timeline group (the group's `duration`). `moveCartCue` announces only the
  cart, not the cue whose `cartPosition` changed. `dependents` in `model/sync.go` reads these too.
- **Deleting a cue list opens a dialog in QLab, and until someone closes it, QLab answers no OSC**
  (5.6.6). Sessions lose their connection at the next heartbeat. Never send it from tools.
- A new workspace can have a passcode from the start: connecting without it gives `ok:` with nothing
  granted (5.6.6).
- Not measured yet: whether renaming a video stage sends an update.

`fakeQLab` in `fake_test.go` reproduces these quirks over TCP and UDP. If real QLab turns out to behave
differently, change the fake to match it and confirm with `qlabscan` against real QLab.

## Conventions

- Pure Go, no cgo, and few dependencies. Python is fine for throwaway network probes, but keep
  them out of the repo.
- The exported API is public: apps outside this repo depend on it, so avoid needless breaking
  changes.
- Retry policy: bounded attempts or time, no retry on a definite rejection, terminal disconnect
  with a cause.
- Use made-up names, UIDs, workspace IDs and passcodes in tests and docs, never values captured
  from a real machine.
