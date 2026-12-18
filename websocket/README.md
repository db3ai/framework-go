# WebSockets

Mount `Hub.Handler` on `net/http` with an exact path and allowed browser origins.
For signed-in browsers, use a `Session` endpoint and resolve the existing
session cookie. The hub verifies identity and applies the endpoint policy before
each application delivery. Call `Hub.Close` during host shutdown.

## Browser subscriptions

Serve `BrowserClientSource()` with a JavaScript content type and import its
`WebSocketClient` class from the browser. This module uses the native
WebSocket API. Notes serves it at `/notes/websocket-client.mjs`.
[Shared browser client contract](../contracts/README.md#connect-a-browser-client)

Use `DefineChannel` for resource patterns such as `note:{id}`. The application
checks ownership using `ChannelAccess` at subscription and delivery. Call
`Hub.Publish(ctx, name, event, data)` after committing a change. The client
restores subscriptions one at a time after reconnect. Reload the authorized
HTTP snapshot in `onSubscribed`.

## Presence and local subscriptions

`Hub.Presence(path)` counts ready, authenticated connections by user on one
exact endpoint in the current process. Tabs and devices count separately.
Subscribe with `Hub.OnPresence(socket.Context(), path)` before reading the first
snapshot. Each signal means the snapshot may have changed. The channel closes
when its context ends or the hub shuts down. Applications decide whose counts
to disclose. Query strings share the endpoint count.

`socket.Join(name)` lets an accepted socket's controller select a local group.
Join using trusted account or room identity. The returned leave function is
idempotent, and disconnect removes membership. Browser commands operate on
their own subscriptions. `Hub.PublishMembers(ctx, name, data)` rechecks the
recipient's current endpoint access before each send. The count describes
accepted writes. Store durable changes before publishing an invalidation.

[Notes implementation](../apps/notes/realtime.go) · [Shared Notes examples](../contracts/README.md#notes-realtime)

## Push from separate workers

Mount `Hub.PublishReceiver(path, token)` on the private API and use
`websocket.NewPublisher(url, token)` in the worker. Publish after saving the
authoritative result. The origin-free HTTP request uses a dedicated service
bearer token. An empty `204` acknowledges the publication, and browser
delivery checks fresh resource access. Reload saved state after reconnect.
[Shared worker relay contract](../contracts/README.md#push-results-from-a-separate-worker)

## Machine and service clients

Set `Endpoint.Mode` to `Token`. `Endpoint.Authenticate` receives the explicit
bearer and original request and resolves a `Principal`. Return `nil` for a
revoked bearer. Use `Verify` if your endpoint needs only the principal ID.
Both actions and guards get fresh claims in `Access.Principal`. `Access.UserID`
is empty and `Closed.PrincipalID` identifies the machine for cleanup.

Services may omit Origin. Any supplied Origin must match an allowed origin.
Every action, send and heartbeat rechecks the token and the stable principal ID.
Keep browser channel definitions on session endpoints.
[Notes machine implementation](../apps/notes/machine.go)
