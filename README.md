# qlabkit-go

An open-source Go library for **discovery, handshake and connection management** with QLab 5 over its **public** OSC API.
Not a port of Figure 53's F53OSC or QLabKit.objc, although it covers a lot of similar ground. It doesn't include encrypted connections.

Not affiliated with or endorsed by Figure 53 LLC.

It finds QLab 5 on the local network via Bonjour, or takes a typed-in address,
runs QLab's connect handshake, and keeps the connection alive. Pure Go, no cgo.

```
go get github.com/andreasvidhammer/qlabkit-go
```

| Package   | What it does |
|-----------|--------------|
| `qlab`    | Discovery, handshake and connection management |
| `qlabmsg` | Reads QLab's JSON replies |
| `model`   | Optional: a live copy of a workspace's cues in memory, and what changed in it |
| `osc`     | Encodes and decodes OSC; knows nothing about QLab |

You can use `qlab` and `qlabmsg` separately. What you send once connected,
including `/updates`, is up to your app.

## Usage

**Find QLab**, or use an address you already have:

```go
// Called with the full list on every change.
go qlab.Browse(ctx, func(servers []qlab.Server) { ... })
target := server.Target("tcp") // or "udp"

// The same, with the workspaces each server has open.
go qlab.BrowseWorkspaces(ctx, qlab.BrowseOptions{}, func(list []qlab.Listing) { ... })

// Typed in: "tcp://host:port", "udp://host", "host:port" or "host".
target, err := qlab.ParseTarget("udp://10.0.1.20")
```

**Connect.** `Open` returns once the handshake has succeeded:

```go
s, err := qlab.Open(ctx, target, qlab.Options{
	Scope:    qlab.FrontWorkspace, // or WorkspaceID(id), AllWorkspaces, NoWorkspace
	Passcode: "1234",              // optional
	OnState: func(s *qlab.Session, st qlab.State, cause error) {
		if st == qlab.Connected {
			s.Send("/updates", true) // runs again after every reconnect
		}
	},
	OnMessage: func(s *qlab.Session, m osc.Message) { ... },
})
defer s.Close()
```

**Send messages and read replies:**

```go
s.Send("/go")                           // doesn't wait for a reply
s.Send("/cue/1/preWait", 0.5)           // plain Go numbers work

m, err := s.Request(ctx, "/cue/1/name") // waits for QLab's reply
r, err := qlabmsg.ParseReply(m)         // r.Status, r.WorkspaceID, r.Data
```

**Follow a whole workspace**, with package `model`:

```go
m, err := model.Open(ctx, target, qlab.Options{Passcode: "1234"},
	model.Options{Playback: 250 * time.Millisecond}) // leave out if you don't need what is playing
defer m.Close()

for u := range m.Updates(ctx, nil) { // the whole show first, then every change
	next, _ := u.Snapshot.Playhead(listID)
	for cue := range u.Snapshot.All() {
		fmt.Println(cue.Number(), cue.DisplayName(), cue.PreWait(), cue.ID == next.ID)
	}
	for _, c := range u.Changes { ... } // which cues were added, deleted, moved or edited
}
err = m.Err() // the connection is gone for good
```

Loops like that can run side by side, one per window, and any goroutine may also do this meanwhile:

```go
_, err = m.Do(ctx, "/go")                   // these return an error if QLab refuses
r, err := m.Do(ctx, "/new", "memo")         // the reply: r.Decode(&id) gives the new cue's ID
err = m.Set(ctx, id, "preWait", 1.5)
err = m.Load(ctx, []string{id}, "rate")     // any other property, kept up to date from now on
cue, ok := m.Snapshot().Cue(id)             // the cue as of now
rate, ok := model.Get[float64](cue, "rate")
```

`Snapshot` never changes once you have it, so any goroutine can read it. It can be saved as JSON and
passed to the next `Open`. A single `Cue` works as JSON too, such as for a web front end: its
properties are under `props`, by QLab's own names. `model` needs TCP. See [`cmd/qlabremote`](cmd/qlabremote/main.go) for a
complete remote in the terminal.

**Good to know**

- If the connection is lost, the session reconnects by itself for up to
  2 minutes (`ReconnectFor`), enough for a QLab restart. If that fails, `Done()`
  closes and `Err()` says why. To try again, `Open` a new session.
- `FrontWorkspace` leaves the choice to QLab. With several workspaces open on one
  port, QLab 5.6.6 picks the one opened first, not the one in front, so use
  `WorkspaceID` then. Reconnecting always goes back to the same workspace.
- A wrong passcode is never retried.
- Callbacks run one at a time, away from the network code. They may block, and
  may call `Request` or `Close`.
- Only messages that return something get a reply, so use `Send` for actions
  like `/go`.
- UDP needs port 53001 to be free on your machine. If it isn't, use TCP.

### macOS apps

A GUI app needs this in its Info.plist, or macOS won't let it find QLab:

```xml
<key>NSLocalNetworkUsageDescription</key>
<string>Finds QLab on your local network and connects to it over OSC.</string>
<key>NSBonjourServices</key>
<array>
    <string>_qlab._tcp</string>
    <string>_qlab._udp</string>
</array>
```

## Try it

`qlabscan` lists the QLab instances on your network and their workspaces:

```bash
go run ./cmd/qlabscan                          # look for 3 s, then query each
go run ./cmd/qlabscan -watch                   # keep looking, print changes
go run ./cmd/qlabscan -target udp://10.0.1.20  # a known address
go run ./cmd/qlabscan -connect front -passcode 1234
```

What we've learnt about QLab's protocol, and how the library is built, is in
[AGENTS.md](AGENTS.md).

## License

[MIT](LICENSE)
