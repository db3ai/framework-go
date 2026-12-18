# Guarded outbound HTTP

Use `network.StartBrowserProxy` for an owned Chromium context. Pass `Settings()`
to the browser worker and call `Close()` after the context closes. Browser
and proxy transport share the public-address policy.
[Browser transport contract](../contracts/README.md#guard-browser-traffic)

Use `network.Client` for a destination supplied by a user, document or redirect.
Create one client for each trusted policy and reuse its transport. The default
policy accepts HTTP and HTTPS public destinations. Each connection uses a
checked DNS address and preserves the original host for TLS verification.
Each redirect has its own destination check.

```go
import "github.com/db3ai/framework-go/network"

client, err := network.NewClient(network.Options{})
if err != nil {
	return err
}
response, err := client.Open(ctx, network.Request{URL: sourceURL})
if err != nil {
	return err
}
defer response.Body.Close()
```

Use `response.StatusCode` and `response.Header` to decide whether to consume
the source. The body implements `io.ReadCloser`. Read into a buffer or stream
into a destination that respects the application's own write deadline.
`Body.Limit` can tighten the byte ceiling after reading headers. Closing the
body releases the response and its request deadline.

The zero-value options allow four redirects, 30 seconds across the transfer,
and 8 MiB of decoded body data. `MaxRedirects` can override the hop count.
`ManualRedirects` exposes the response and location for app-controlled
navigation. A redirect that switches from POST to GET clears the body,
and a hop across origins clears authorization and cookie headers.

The client negotiates gzip through the Go transport and bounds decoded reads.
It receives identity responses as ordinary bytes. [Go HTTP transport](https://pkg.go.dev/net/http#Transport)

Applications may set `AllowedOrigin` to restrict the first destination and
all redirects. Set `AllowPrivate` only for a trusted configuration such as an
isolated local fixture. It leaves TLS verification active. Policy failures,
deadline expiry and body exhaustion have stable sentinel errors.

Run `go test ./network` for a local transport check. The shared durable runner
also imports the same source and checks refusal cases through each Notes app.
[Shared import contract](../contracts/README.md#import-a-linked-note)

## Inspect reverse proxy routes

`network.ParseNginxRoutes` reads upstream hosts and server locations from a
configuration snapshot. `network.UpstreamRole` reads the release suffix of
an upstream name. The helpers take configuration text and return route data.
[Shared proxy route contract](../contracts/README.md#inspect-reverse-proxy-routes)
