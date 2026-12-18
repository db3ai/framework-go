# Validate request data in Go

Import `github.com/db3ai/framework-go/validation`. Pass a decoded JSON object
or a `map[string]any` with request values to `Validate`. Read the input from
`Result.Data`, the field failures from `Result.Errors` and the outcome from
`Result.Valid()`. `AssertValid` returns the same data on success and a
`*validation.Error` with its failures on rejection. Each failure exposes
`field`, `rule` and `message` for a public response. Use explicit writable
fields and the authenticated owner before assigning any values.

| Checks | Go rules |
| --- | --- |
| Presence | `Required` rejects missing, null, empty text and empty arrays. `Nullable` skips checks for empty optional text. |
| Types and formats | `String`, `Number`, `Integer`, `Boolean`, `Email`, `URL`, `Array`, `Object`, `ULID` and `UUID` |
| Bounds | `Min` and `Max` prefer a finite number, then array or text length. `MinLength` and `MaxLength` count elements or UTF-16 units. |
| Choices and patterns | `In` compares JSON values by their string form. `Matches` uses a compiled Go regex. |

For checks without arguments use `Rule{Name: validation.Required}` and
the other named rules. `Parse` compiles shorthand such as `maxLength:120`,
`in:draft,published` and `regex:/^[a-z]+$/i`. Use `WithMessage` to override
the public message. Slash-delimited regexes support `i`, `m`, `s` and `u`
with Go's regular expression syntax. The URL check uses Go's URL parser
and requires an HTTP or HTTPS scheme and a dotted hostname. Use the network
package's guarded client for outbound requests.

`model.ValidationRules()` copies rules for the model's request-fillable,
visible fields. Custom fields can define rules with `Field.WithValidation`.
Rules check original values. Each bound field applies its own normalization and
storage constraints. For partial updates, validate the subset that was supplied.
[Notes example](../apps/notes/http.go) ·
[Versioned cases](../contracts/fixtures/request-validation-v1.json)
