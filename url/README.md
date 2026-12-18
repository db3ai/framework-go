# Application URLs

Create a generator at app startup and share it with web handlers and workers.
`url.New` reads the process environment. Use `url.FromEnv` to pass your own
configuration source.

```go
import "github.com/db3ai/framework-go/url"

links, err := url.New(url.Options{BaseURL: "https://example.test/workspace"})
if err != nil {
	return err
}
link, err := links.To("notes")
// https://example.test/workspace/notes
```

`links.To("/notes")` starts at the origin. Authorize destinations in the app
before passing resolved links to redirects or outbound requests.
[Shared URL contract](../contracts/README.md#build-application-links)
