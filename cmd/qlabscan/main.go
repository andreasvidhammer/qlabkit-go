// Command qlabscan lists QLab instances found via Bonjour, or one given by
// address, and the workspaces each one has open.
//
//	qlabscan                          # browse 3s, then query each server over TCP
//	qlabscan -net udp                 # same, over UDP
//	qlabscan -target udp://10.0.1.20  # skip Bonjour, query this address
//	qlabscan -watch                   # print the server list on every change
//	qlabscan -connect <workspace-id|front|all> [-passcode 1234]
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/qlab"
	"github.com/andreasvidhammer/qlabkit-go/qlabmsg"
)

func main() {
	wait := flag.Duration("t", 3*time.Second, "how long to browse before querying")
	network := flag.String("net", "tcp", "OSC transport for discovered servers: tcp or udp")
	target := flag.String("target", "", "query this address instead of browsing, e.g. udp://10.0.1.20:53000")
	watch := flag.Bool("watch", false, "keep browsing and print changes")
	connect := flag.String("connect", "", `workspace ID to /connect to, or "front" or "all"`)
	passcode := flag.String("passcode", "", "passcode for -connect")
	debug := flag.Bool("debug", false, "log mDNS and connection internals")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var logger *slog.Logger
	if *debug {
		logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}

	if *target != "" {
		t, err := qlab.ParseTarget(*target)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(t)
		query(ctx, t, *connect, *passcode, logger)
		return
	}

	if *watch {
		err := qlab.BrowseWith(ctx, qlab.BrowseOptions{Logger: logger}, func(ss []qlab.Server) {
			fmt.Printf("--- %s: %d server(s)\n", time.Now().Format("15:04:05"), len(ss))
			for _, s := range ss {
				printServer(s)
			}
		})
		if err != nil && ctx.Err() == nil {
			log.Fatal(err)
		}
		return
	}

	servers, err := qlab.Discover(ctx, *wait)
	if err != nil {
		log.Fatal(err)
	}
	if len(servers) == 0 {
		fmt.Println("no QLab instances found")
		return
	}
	for _, s := range servers {
		printServer(s)
		query(ctx, s.Target(*network), *connect, *passcode, logger)
		fmt.Println()
	}
}

func printServer(s qlab.Server) {
	addrs := make([]string, len(s.Addrs))
	for i, a := range s.Addrs {
		addrs[i] = a.String()
	}
	fmt.Printf("%s\n  host  %s  [%s]\n  ports tcp=%d udp=%d\n  uid   %s  build %d\n",
		s.Name, s.Host, strings.Join(addrs, ", "), s.TCPPort, s.UDPPort, s.UID, s.Build)
}

// query lists the workspaces over a NoWorkspace session, then, with
// -connect, opens a second session that runs the handshake.
func query(ctx context.Context, t qlab.Target, connect, passcode string, logger *slog.Logger) {
	qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	s, err := qlab.Open(qctx, t, qlab.Options{Scope: qlab.NoWorkspace, Logger: logger})
	if err != nil {
		fmt.Println("  open:", err)
		return
	}
	v, err := s.Version(qctx)
	if err != nil {
		fmt.Println("  /version:", err)
	}
	fmt.Printf("  osc   %s via %s, QLab %s\n", t.Network, s.RemoteAddr(), v)
	ws, err := s.Workspaces(qctx)
	s.Close()
	if err != nil {
		fmt.Println("  /workspaces:", err)
		return
	}
	for _, w := range ws {
		fmt.Printf("  workspace %q  id=%s\n", w.Name, w.ID)
	}
	if connect == "" {
		return
	}

	scope := qlab.WorkspaceID(connect)
	switch connect {
	case "front":
		scope = qlab.FrontWorkspace
	case "all":
		scope = qlab.AllWorkspaces
	}
	s, err = qlab.Open(qctx, t, qlab.Options{Scope: scope, Passcode: passcode, Logger: logger})
	if err != nil {
		fmt.Printf("  connect %s: %v\n", scope, err)
		return
	}
	defer s.Close()
	for _, g := range s.Grants() {
		fmt.Printf("  connected to %s: %s\n", g.WorkspaceID, g.Access)
	}
	if rtt, err := s.Ping(qctx); err != nil {
		fmt.Println("  ping:", err)
	} else {
		fmt.Println("  ping", rtt.Round(time.Millisecond))
	}
	// Subscribing is the app's business, not the library's; shown here as a
	// live check that /updates is application-level.
	s.Send("/updates", true)
	m, err := s.Request(qctx, "/updates")
	if err != nil {
		fmt.Println("  /updates:", err)
		return
	}
	if r, err := qlabmsg.ParseReply(m); err != nil {
		fmt.Println("  /updates:", err)
	} else {
		fmt.Printf("  updates subscribed: %s %s\n", r.Status, r.Data)
	}
}
