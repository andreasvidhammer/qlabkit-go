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

var (
	wait     = flag.Duration("t", 3*time.Second, "how long to browse before querying")
	network  = flag.String("net", "tcp", "OSC transport for discovered servers: tcp or udp")
	target   = flag.String("target", "", "query this address instead of browsing, e.g. udp://10.0.1.20:53000")
	watch    = flag.Bool("watch", false, "keep browsing and print changes")
	connect  = flag.String("connect", "", `workspace ID to /connect to, or "front" or "all"`)
	passcode = flag.String("passcode", "", "passcode for -connect")
	debug    = flag.Bool("debug", false, "log mDNS and connection internals")

	logger *slog.Logger // nil without -debug
)

func main() {
	flag.Parse()
	if *debug {
		logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var err error
	switch {
	case *target != "":
		var t qlab.Target
		if t, err = qlab.ParseTarget(*target); err == nil {
			fmt.Println(t)
			report(query(ctx, t))
		}
	case *watch:
		err = qlab.BrowseWith(ctx, qlab.BrowseOptions{Logger: logger}, func(ss []qlab.Server) {
			fmt.Printf("--- %s: %d server(s)\n", time.Now().Format("15:04:05"), len(ss))
			for _, s := range ss {
				printServer(s)
			}
		})
		if ctx.Err() != nil {
			return // interrupted
		}
	default:
		err = scan(ctx)
	}
	if err != nil {
		log.Fatal(err)
	}
}

func scan(ctx context.Context) error {
	servers, err := qlab.Discover(ctx, *wait)
	if err != nil {
		return err
	}
	if len(servers) == 0 {
		fmt.Println("no QLab instances found")
	}
	for _, s := range servers {
		printServer(s)
		report(query(ctx, s.Target(*network)))
		fmt.Println()
	}
	return nil
}

func printServer(s qlab.Server) {
	addrs := strings.Join(strings.Fields(strings.Trim(fmt.Sprint(s.Addrs), "[]")), ", ")
	fmt.Printf("%s\n  host  %s  [%s]\n  ports tcp=%d udp=%d\n  uid   %s  build %d\n",
		s.Name, s.Host, addrs, s.TCPPort, s.UDPPort, s.UID, s.Build)
}

// report prints what stopped a query, if anything did.
func report(err error) {
	if err != nil {
		fmt.Println(" ", err)
	}
}

// query lists the workspaces over a NoWorkspace session, then, with
// -connect, opens a second session that runs the handshake.
func query(ctx context.Context, t qlab.Target) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	s, err := qlab.Open(ctx, t, qlab.Options{Scope: qlab.NoWorkspace, Logger: logger})
	if err != nil {
		return fmt.Errorf("open: %w", err)
	}
	defer s.Close()
	version, err := s.Version(ctx)
	if err != nil {
		return fmt.Errorf("/version: %w", err)
	}
	fmt.Printf("  osc   %s via %s, QLab %s\n", t.Network, s.RemoteAddr(), version)
	workspaces, err := s.Workspaces(ctx)
	if err != nil {
		return fmt.Errorf("/workspaces: %w", err)
	}
	for _, w := range workspaces {
		fmt.Printf("  workspace %q  id=%s\n", w.Name, w.ID)
	}

	switch *connect {
	case "":
		return nil
	case "front":
		return handshake(ctx, t, qlab.FrontWorkspace)
	case "all":
		return handshake(ctx, t, qlab.AllWorkspaces)
	default:
		return handshake(ctx, t, qlab.WorkspaceID(*connect))
	}
}

func handshake(ctx context.Context, t qlab.Target, scope qlab.Scope) error {
	s, err := qlab.Open(ctx, t, qlab.Options{Scope: scope, Passcode: *passcode, Logger: logger})
	if err != nil {
		return fmt.Errorf("connect %s: %w", scope, err)
	}
	defer s.Close()
	for _, g := range s.Grants() {
		fmt.Printf("  connected to %s: %s\n", g.WorkspaceID, g.Access)
	}
	rtt, err := s.Ping(ctx)
	if err != nil {
		return fmt.Errorf("ping: %w", err)
	}
	fmt.Println("  ping", rtt.Round(time.Millisecond))

	// Subscribing is the app's business, not the library's; shown here as a
	// live check that /updates is application-level.
	s.Send("/updates", true)
	m, err := s.Request(ctx, "/updates")
	if err != nil {
		return fmt.Errorf("/updates: %w", err)
	}
	r, err := qlabmsg.ParseReply(m)
	if err != nil {
		return fmt.Errorf("/updates: %w", err)
	}
	fmt.Printf("  updates subscribed: %s %s\n", r.Status, r.Data)
	return nil
}
