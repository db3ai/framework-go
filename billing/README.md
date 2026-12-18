# Metered billing usage

Apply `billing.Migrations()` through the host's existing migration runner.
Read `db3/billing.json` using `billing.ParsePricing` and pass the result and
the host's database pool to `billing.NewUsage`.

Call `Start(ctx, owner, resource, price, at)` when an owned resource begins
running or changes price. `Stop(ctx, owner, resource, at)` closes its span.
Call `Record(ctx, owner, billing.Use{Key: receipt, Price: price, Quantity: count, At: at})`
for a counted event. Generate a globally unique receipt key in the trusted
producer and retain it on retry.

Call `Preview(ctx, owner, end)` to read an owner's period, lines and total
in minor units. The owner comes from the application's authorization policy.
For independently supplied intervals, use `Pricing.Preview` with an explicit
period. [Shared metering contract](../contracts/README.md#preview-metered-usage)

## Collect metered invoices

Apply `InvoiceMigrations()` and compose `NewInvoicing(usage, provider)`.
Use `SetCustomer` after the host verifies a provider customer and `History`
with the authorized owner. `InvoicePeriod` saves one itemized invoice per
owner and UTC start month and then calls `InvoiceProvider` outside the
transaction. The adapter must keep the payment object stable across retries
and pass authenticated account-scoped outcomes to `ApplyVerifiedPayment`.
[Notes invoice example](../contracts/README.md#collect-metered-invoices)

## Check billing standing and spend

Use `Standing` for account display, `HasBilling` for card and standing
checks, and `CheckSpend` for a signed monthly cost change. Apply trusted
spend overrides through `SetSpendLimit`. Supply provider-confirmed card
display data to `SaveVerifiedCard` and `RemoveVerifiedCard`. Use
`ApplyVerifiedAdjustment` for refunds, disputes and fraud warnings.
[Shared billing policy](../contracts/README.md#check-billing-standing-and-spend)

## Open Stripe billing

Create a client with `NewStripeAPI(key, "")` and pass it to `NewInvoicing`.
Use `CardSetupURL`, `PortalURL`, and `InvoicePeriod`. Billing binds the
draft before adding items or requesting payment.
[Shared Stripe contract](../contracts/README.md#open-stripe-billing)

## Buy a credit pack with Stripe

Pass the authorized owner, pack and wallet in `PackCheckoutOptions` to
`PackCheckoutURL`. Apply the invoice and credit migrations before handling
the signed callback. Read `CreditPurchases` for the owner's purchase history.
[Shared pack contract](../contracts/README.md#buy-a-credit-pack-with-stripe)

## Buy a pack with a saved card

Use `BuyPack` with an authorized `Wallet`, a configured pack and a stable
purchase key. It returns the latest payment status and any hosted payment
page. `CreditPurchases` includes pending and declined purchases.
[Shared saved-card contract](../contracts/README.md#buy-a-pack-with-a-saved-card)

## Start a billing plan

Call `SetPlan` with a `PlanSelection` for the authorized owner. Set
`BillFrom` to defer metering or use an empty plan to cancel. Read the active
selection with `Plan`. For an upfront month, use `PlanCheckoutURL`.
`WithPlanStarted` registers an idempotent listener for the committed payment.
[Shared plan contract](../contracts/README.md#start-a-billing-plan)

## Receive signed invoice events

Apply `InvoiceMigrations()` and pass the unmodified body and signature to
`HandleWebhook`. Use `NewStripeInvoiceWebhook` for paid and failed Stripe
invoice snapshots. Create `NewStripeAPI` with the server API key and pass
the client to `verifier.WithAPI(api)` for Checkout, saved cards and reversals. The
client uses the standard HTTP package. `ReplayWebhook` retries a saved
event without another provider lookup.
[Webhook contract](../contracts/README.md#receive-signed-invoice-events)

## Prepaid wallets

Apply `CreditMigrations()` and pass the database and parsed billing file to
`NewCredits`. Pass an authorized `Wallet` to `Grant`, `Balance`, `Hold`,
`Spend` and `Settle`. Use a globally unique work key for the hold and its
debit. `Pricing.CreditsForCost` converts measured minor units into credits.
`Release` and `Refund` take the original trusted receipt key.
[Credit contract](../contracts/README.md#spend-ai-credits)

Install `InvoiceMigrations()` and call `WithBillingAccounts()` on the credit
service to apply standing to `CanStart` and `SpendForAdmission`. The latter
accepts a saved receipt for an already approved operation. Use `Settle` for
work already dispatched, including after an account hold.
[Admission contract](../contracts/README.md#check-the-account-allowance)

Use `SetAllowance`, `PauseAllowance` and `ResumeAllowance` for monthly credits.
Pass nil to `SetAllowance` to end refills. Grant issuance and its period
receipt commit under the wallet lock on first access.
[Allowance contract](../contracts/README.md#refill-a-monthly-allowance)

Use `WithPackPayments` and `SetAutoTopUp` to refill an opted-in wallet after
a credit operation. Inspect `AutoTopUps` or pass nil to clear a selection.
A refused operation can report `ErrCreditTopUpStarted`.
[Shared top-up contract](../contracts/README.md#refill-a-wallet-automatically)

Pass `&ai.QueuedCredits{Credits: credits, Wallet: walletForScope}` in
`ai.QueuedAgentOptions.Credits` on both web and workers. The wallet selector
receives trusted conversation scope. Return false for agents that should
run without a wallet. Set `MaxPerRun` to bound the quote for a run. Managed HTTP
calls hold credits before dispatch unless the provider has its own budget.
Failed and stopped deliveries charge the saved subtotal. Queue recovery
retries pending debits using the same receipt.
[Queued credit contract](../contracts/README.md#charge-a-queued-agent-run)

Set `AgentCredits.StartsWithoutCredits` for trusted cleanup agents that should
skip prepaid admission and holds. Recorded usage still settles against the
selected payer and can create debt.
[Handoff contract](../contracts/README.md#finish-cleanup-with-an-empty-wallet)

Use the same `AgentCredits` as `Agent.Credits` for calls through
`ConversationStore.Run` and `Stream`. Paid results carry `CreditCost` after
settlement. A failed debit leaves the saved output available.
[Direct credit contract](../contracts/README.md#charge-a-direct-agent-run)
