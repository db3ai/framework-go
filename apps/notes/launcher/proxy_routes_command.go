package launcher

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/db3ai/framework-go/network"
)

// inspectProxyRoutes prints the route inventory of configuration text supplied on standard input.
func inspectProxyRoutes(args []string) error {
	if len(args) == 1 && args[0] == "--help" {
		_, err := fmt.Fprintln(os.Stdout, "notes:proxy-routes < nginx.conf")
		return err
	}
	if len(args) != 0 {
		return errors.New("supply the Nginx configuration on standard input")
	}
	config, err := io.ReadAll(os.Stdin)
	if err != nil {
		return err
	}
	routes := network.ParseNginxRoutes(string(config))
	roles := make(map[string]network.NginxUpstreamRole, len(routes.Upstreams))
	for name := range routes.Upstreams {
		roles[name] = network.UpstreamRole(name)
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		Routes network.NginxRoutes                  `json:"routes"`
		Roles  map[string]network.NginxUpstreamRole `json:"roles"`
	}{Routes: routes, Roles: roles})
}
