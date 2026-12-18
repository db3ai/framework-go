# Mail

Create a `mail.Service` with `NewFromEnv` or pass an explicit transport to
`New`. Use `TransportFromEnv` when the application chooses its own sender.
Call `Send` with recipient address strings and a text or HTML body. It
validates the message and returns the transport's acceptance of one request.
The application or the [notification coordinator](../notifications/README.md)
owns retries.

`OpenFileTransport(directory)` uses a private capability-rooted directory
and puts one JSON file in place after the complete message is written.
Close the transport during application shutdown. To integrate another
provider, implement `Transport.Send` and return its acceptance ID and
recipient results.

## Send transactional mail

For Resend, construct `NewResendTransport(apiKey, baseURL)` and pass it to
`mail.New(from, transport)`. An empty base URL selects the standard endpoint.
Use `Message.IdempotencyKey` to give the provider a stable request identity.
Message headers and the retry key travel in separate parts of the request.
[Resend idempotency keys](https://resend.com/docs/dashboard/emails/idempotency-keys)

For Mailgun, construct `NewMailgunTransport(apiKey, sendingDomain, baseURL)`.
Use an explicit regional base when needed. The Go adapter sends multipart
form fields with a separate entry for each recipient.
[Mailgun send API](https://documentation.mailgun.com/docs/mailgun/api-reference/send/mailgun/messages/post-v3--domain-name--messages)

Both HTTP providers send one request with a bounded response and a
15-second deadline. Provider refusals can be inspected with `errors.As`
and `*mail.ProviderError`. It carries the provider, status and any valid
code and retry time. `Delivery.Accepted` lists addresses on the provider
receipt. Use provider events to establish delivery to a mailbox.
[Environment settings](../contracts/README.md#configure-a-mail-transport) ·
[Shared Notes provider contract](../contracts/README.md#send-transactional-mail)
