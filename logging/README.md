# Logging

`logging.Open` configures stdout, an append-only file and the bounded Devtools
event sender. Give the returned `*slog.Logger` to web and application services
and derive children with `With`. Call `Close(ctx)` after the host drains. It
releases the file and drains Devtools without closing the caller's console.

```go
log, err := logging.Open(logging.Options{Source: "notes-api"})
if err != nil {
	return err
}
requestLogger := log.Logger().With("component", "notes")
requestLogger.Info("Notes service ready")
return log.Close(ctx)
```

The process settings are `PLATFORM_LOG_LEVEL`, `PLATFORM_LOG_SOURCE`,
`PLATFORM_LOG_FORMAT`, `PLATFORM_LOG_FILE` and `PLATFORM_LOG_DEVTOOLS`.
The file and console JSON include numeric severity, epoch milliseconds and
application fields. `SetLevel` updates the minimum shared by existing children.
Common credentials and custom `Redact` paths are removed before fan-out.

Set `Options.Transports` to a slice of `TransportOptions` with a `Kind` and
optional `Level`. An empty slice disables output. A nil slice uses the process
defaults. A custom `Create` function returns a new `Transport` whose `Write`
accepts a redacted JSON record. Keep writes brief and drain buffered output
in `Flush`. The logger also invokes `Close(context.Context) error` when present.
For `EmailTransport`, supply `EmailOptions.To` and `ResolveMail`. The default
threshold is error. Propagate the send context through provider logs with
`ErrorContext` to suppress recursive notifications.

Use `server.WithRequestLogging` for the same request identifier across lifecycle
and error records. Development exchanges include bounded previews. Enable
request-only capture in other environments with `RequestBodies`. Exclude
private routes with `Exclude`. Streaming and upgrade bodies stay with their
original transport.

For a described action with private input, set `RouteContract.SecretInput`
and mount the handler through `route.WithInputPrivacy`. Ordinary handlers
can call `server.HideRequestBody`. The capture records a hidden body marker
and keeps its request correlation.
