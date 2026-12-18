<!-- @db3.ai/app:start -->
## db3 Framework for Go

Read the [installed framework instructions](framework-preview/agent-instructions.md)
before changing framework usage. For an application installed through Go
modules, run `go run github.com/db3ai/framework-go/cmd/db3-agents --instructions`.

Keep product routes, models, jobs and policy in the application. Use public Go
packages from the installed module and follow the app's runtime profile.

## Model definitions

Define models and field transformations in their owning app, then update the
model registry and commit the reviewed migration. Apply it through the app's
migration command before starting web or worker roles.

## Human and agent collaboration

Read the project's README and verify changes with its focused Go tests and
normal build. Report what ran and what still needs verification.
<!-- @db3.ai/app:end -->
