# Serialize durable work in Go

Use `github.com/db3ai/framework-go/serialization` to hand constructor state
to a worker. Create one `Serializer` per application and call
`serialization.Register(&serializer.Registry, name, constructor)` at boot
in every process. The constructor accepts `any` and returns the concrete
root type and an error. The root implements `ConstructorState() (any, error)`.
Register every referenced `*db.Model` with `Registry.RegisterModel`.

Names identify the exact Go type or model. Registration trims surrounding
ECMAScript whitespace and accepts 1–200 ASCII letters, digits or characters
from `@._:/-`. Repeated registration of the same pair keeps the first
constructor. Conflicting pairs fail. Saved envelopes and references resolve
names exactly. Migrate persisted data before renaming a registration.

```go
envelope, err := serializer.Serialize(request)
if err != nil {
	return err
}
payload, err := json.Marshal(envelope)
if err != nil {
	return err
}
restored, err := serializer.Deserialize(ctx, payload, pool)
```

State supports JSON scalars, dense `[]any`, `map[string]any` and registered
`*db.Record` values. The serializer checks that numbers survive the JSON
boundary and checks the depth, value count, UTF-16 text and reference limits.
Saved numbers restore as `float64` with binary64 rounding. A native integer
that would lose precision fails serialization. Use a decimal string when
every digit must survive. Negative zero and non-finite numbers fail.
An overflowing exponent in saved JSON fails at its field path.
The depth check keeps the identity fields of a record reference at depth 63.
A clean, persisted record contributes its stable model name and string or
safe-integer ID. Every occurrence of the same typed identity shares one
fresh lookup during restoration. A `*sql.DB` pool admits up to eight distinct
lookups at once. Transactions and other dedicated connections use serial reads
under their original live-row query scope.

Restore validates all state before any SQL lookup and runs the registered
constructor once after every read succeeds. A `*serialization.Error` carries
the operation, code and path. Public responses can use the safe fields and keep underlying
database or constructor errors in private diagnostics.
Go constructor maps visit numeric array indices first, then other keys in
lexical order. Saved objects visit numeric array indices first and other keys
in document order. The error path retains up to 500 UTF-16 code units.

Notes registers the same request in the web and preview worker roles. The
worker validates the restored note against the queued owner and scope before
rendering the current title and excerpt.
[Notes example](../apps/notes/preview_serialization.go) ·
[Shared wire cases](../contracts/fixtures/serialization-v1.json) ·
[Diagnostic cases](../contracts/fixtures/serialization-diagnostics-v1.json) ·
[Number cases](../contracts/fixtures/serialization-numbers-v1.json) ·
[Overflow cases](../contracts/fixtures/serialization-overflow-v1.json) ·
[Depth cases](../contracts/fixtures/serialization-depth-v1.json)
