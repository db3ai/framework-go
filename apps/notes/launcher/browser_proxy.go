package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"

	"github.com/db3ai/framework-go/network"
)

// runBrowserProxy starts a local transport for the caller's isolated Notes browser session.
func runBrowserProxy(args []string) error {
	local := len(args) == 1 && args[0] == "--allow-private"
	if len(args) != 0 && !local {
		return errors.New("use notes:browser-proxy [--allow-private]")
	}
	proxy, err := network.StartBrowserProxy(context.Background(), network.BrowserProxyOptions{AllowPrivate: local})
	if err != nil {
		return err
	}
	defer proxy.Close()
	if err := json.NewEncoder(os.Stdout).Encode(proxy.Settings()); err != nil {
		return err
	}
	_, err = io.Copy(io.Discard, os.Stdin)
	return err
}
