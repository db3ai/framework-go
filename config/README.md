# Application configuration in Go

Build typed settings at startup. Own their defaults and range validation in
the application. `ProcessEnv()` reads the inherited environment.
`NewEnv(map)` and `EnvFromSource(lookup)` let callers inject another source.

```go
func notesSettings(env config.Env) (config.Config, error) {
	size, present, err := env.Integer("NOTES_PAGE_SIZE")
	if err != nil {
		return config.Config{}, err
	}
	if !present {
		size = 20
	}
	if size < 1 || size > 100 {
		return config.Config{}, errors.New("NOTES_PAGE_SIZE must be between 1 and 100")
	}
	return config.New(config.Values{
		"notes": config.Values{"pageSize": size},
	}), nil
}
```

Import `errors` and `github.com/db3ai/framework-go/config`. Call
`notesSettings(config.ProcessEnv())` at boot and supply
`config.NewEnv(testValues)` in tests. `String` keeps raw values.
`Required` checks for a nonempty raw string. `Boolean`, `Number`, `Integer`,
`Array` and `JSON` distinguish blank input from usable values. `Integer`
uses signed 64-bit values. `IntegerNumber` uses finite double precision for
the TypeScript numeric contract.

`settings.Lookup(path)` returns a value and a presence flag.
`settings.Get(path, fallback)` uses the fallback for missing paths and
`settings.Has(path)` checks presence. Keep nested settings in
`config.Values` maps. Treat the application-owned map returned by
`settings.All()` as read-only after startup.

Notes captures its upload setting at boot and validates it before serving.
[Shared configuration contract](../contracts/README.md#read-application-configuration)
