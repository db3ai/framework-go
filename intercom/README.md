# Intercom notifications

Use `github.com/db3ai/framework-go/intercom` from server code. The client uses
Go's HTTP transport and the framework's existing browser URL parser.

```go
client, err := intercom.New(intercom.Options{AccessToken: token, AdminID: sender})
if err != nil {
	return err
}
return client.Send(ctx, userID, "note_review_ready", intercom.Metadata{"review_count": 2})
```

`SendMessage` accepts `intercom.Message` with plain text and an optional
`intercom.Action`. It returns `intercom.Acceptance` with the provider message
ID and requires a teammate sender ID. Each delivery uses the caller's context
and one total deadline. HTTP refusals can be inspected with `errors.As` and
`*intercom.DeliveryError`.
[Shared Intercom contract](../contracts/README.md#send-an-intercom-notification)
