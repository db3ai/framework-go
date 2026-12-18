# Notification delivery

Apply the Auth, inbox, queue, and notification migrations on the same
MariaDB database. Configure `notifications.New` with the migrated pool,
Auth, inbox and channel drivers. `Options.Channels` limits shared channels.
`Options.Types` sets the channels for an individual notification type.
Each driver resolves a recipient address and sends the notification's JSON.
The file mail setup in Notes uses [the Go Mail service](../mail/README.md).

## Deliver while a notice is unread

Build a `Notification` with a stable type and a `Select` function. Select
the scope, business key, subject, inbox copy and channel renderers using the
resolved account. Set `Content.Important` to reach users who chose important
notices. `SetLevel` saves the current user's choice and `Level` reads it.
The worker gets only the channels the app permits, the recipient can use,
and the preference permits.

```go
notice := notifications.Notification{
	Type: "report.ready",
	Select: func(user auth.User) notifications.Content {
		return notifications.Content{
			Key: reportID, Subject: "report:" + reportID,
			InApp: &inapp.Message{Title: "Report ready", Body: "Open the report."},
			Channels: []notifications.Channel{{Name: "mail", Hold: time.Minute,
				Render: func(_ notifications.InboxContext) (json.RawMessage, error) {
					return notifications.RenderMail("report.ready", reportID, user.ID, mail.Message{
						To: []string{user.Email}, Subject: "Report ready", Text: "Open the report.",
					})
				}}},
		}
	},
}
receipts, err := service.Send(ctx, []string{recipientID}, notice)
```

With an inbox item, each external channel stores a held row and a queue job
in one transaction. A worker takes the row while its inbox item remains
unread. Reading or archiving first skips mail. A direct notice selecting
only external channels submits immediately. `WorkOne` uses the normal SQL
queue worker. `WorkLocal` wakes on jobs committed in the same process and
on their next stored deadline. Separate long-running roles need a shared
wakeup mechanism for prompt admission of jobs written after they become idle.

`History` reads bounded, recipient-owned records for a type. Use an explicit
projection when exposing history to a browser. `WithoutContent` and a
driver's `Store` set what history retains. The queue still stores the
rendered payload in its job record. `Prune` removes completed history before an app-owned
cutoff. A returned provider failure puts a held row back in the queue's retry
path. If a worker exits during provider submission, a record can stay
`sending`. Check the provider outcome before retrying uncertain delivery.
[Shared Notes notification contract](../contracts/README.md#deliver-while-a-notice-is-unread)

## Record an immediate notification

Use `SendRecord` with a `ComposedNotification` for an authorized one-off
message. The app supplies the account, type, channel and rendered message.
The driver resolves the destination unless you supply a trusted address.
This path bypasses inbox preferences and persists the attempt before
submitting it. The returned record ID can be used to locate its result in
`History`. Give provider retries their own stable request identity in the
rendered message. Repeated submissions create separate audit rows.
