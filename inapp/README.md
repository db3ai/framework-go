# Durable in-app inbox

Apply the Auth service's `Migrations()` and `inapp.Migrations()` in that
order. Open the inbox with `inapp.New(pool, options)` on Auth's MariaDB pool.
Set `options.ResolveRecipient = users.ResolveRecipient` when `users` is your
configured Auth service. This locks the account in its configured table inside
the inbox transaction. The default resolver uses the default Auth table.

## Send from trusted application code

```go
receipts, err := inbox.Send(ctx, []string{recipientID}, inapp.Message{
	Title:        "Report ready",
	Body:         "Open your workspace to review the report.",
	Context:      map[string]string{"app": "reports"},
	Presentation: "banner",
}, inapp.SendOptions{
	Scope:   inapp.Account(),
	Type:    "report.ready",
	Key:     reportID,
	Subject: "report:" + reportID,
})
```

Send to up to 100 input IDs. Repeated identities share one receipt in
first-input order. A key identifies one occurrence per recipient, scope and
type. A retry returns the existing ID and preserves its state. A different
message for the same key returns `ErrConflict` and rolls back the batch.
Supply `AuthorizeScope` to enforce current access to a named scope on
receive, read and update. When set, the callback also governs account scope.

Call `SendInTransaction` to include the batch in an outer SQL transaction.
It uses a savepoint so a failed batch can roll back while the caller keeps
its own writes. Call `PublishCommitted` on its receipt handle after the
outer commit. `Send` commits and publishes itself. An optional `OnChanged`
callback receives newly changed account IDs. Attach an authorized WebSocket
invalidation here and use `OnDeliveryError` to record failed callbacks.

## Read and update the inbox

Pass the authenticated identity from the host to `Inbox`, `Update`,
`ReadSubject` and `ReadAll`. Go receives an explicit identity argument.
Source this argument from your session middleware. Use `InboxQuery`
with an explicit scope and select `inbox`, `banners` or `unread`.
The scoped result includes a whole-inbox unread count and a page position.
`ReadSubject` marks matching items read and `ReadAll` clears the unread
state of unarchived items within the scope. Trusted jobs can check a
receipt directly through `IsUnread`.

Display the plain-text body by default. Sanitize optional `BodyHTML` with
your application's markup policy before rendering it. An item carries
presentation intent and up to eight short context labels.
[Shared inbox contract](../contracts/README.md#read-and-update-the-inbox)
