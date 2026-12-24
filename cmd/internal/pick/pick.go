// Package pick finds the QLab a command should connect to.
package pick

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/andreasvidhammer/qlabkit-go/qlab"
)

// Target is address if there is one, else the only QLab on the network. A
// workspace set to a port of its own is advertised separately, so one Mac can
// count as several.
func Target(ctx context.Context, address string) (qlab.Target, error) {
	if address != "" {
		return qlab.ParseTarget(address)
	}
	servers, err := qlab.Discover(ctx, 3*time.Second)
	if err != nil {
		return qlab.Target{}, err
	}
	var found []string
	var t qlab.Target
	for _, s := range servers {
		if tcp := s.Target("tcp"); len(tcp.Addrs) > 0 {
			t = tcp
			found = append(found, fmt.Sprintf("  %s: -target %s", s.Name, tcp.Addrs[0]))
		}
	}
	switch len(found) {
	case 0:
		return t, errors.New("no QLab found on the network: give its address with -target")
	case 1:
		return t, nil
	}
	return t, fmt.Errorf("found several, choose one:\n%s", strings.Join(found, "\n"))
}
