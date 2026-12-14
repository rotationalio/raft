# Project Overview & Stack

Implements an embeddable Raft consensus algorithm that can be used by Rotational 
services for strongly consistent replication of data.

- Language: Go 1.27+ (see `go.mod` for exact toolchain)
- Architecture: library code meant to be used by other applications
- Interfaces based configuration allows Raft to be customized while its internal core
  functionality remains an internal black box.

## Commands

- Test all: `go test -race ./...`
- Lint & format: `staticcheck ./...`, `go vet ./...`, and `gofmt -s -w .`
- Tidy modules: `go mod tidy`
- Spellcheck: `cspell`, or `npx cspell <files>` to check only the files you changed
  (a full run reports words that are already in the repository).

## Go Conventions

- Always pass `context.Context` as the first parameter in I/O or network functions.
- Use `any` instead of `interface{}`.
- Do not use `errors.New` inside of functions, instead define errors as variables in an 
  `errors.go` file and return the variable.
- Check errors by assigning in the `if` statement rather than with `:=` on the line
  before it. Declare the variables first (with `var`, or as named results), then
  assign them in the condition:

  ```go
  var idx *metadata.Index
  if idx, err = c.Index(identifier); err != nil {
  	return err
  }
  ```
- Update this file when project conventions change.

## Testing Rules

- Find the CI plan in the .github/workflows folder.
- Co-locate unit tests (`*_test.go`) next to implementation files.
- Tests in white-box: they use the package under test (no `_test` packages).
- Prefer table-driven tests using `t.Run` subtests.
- Add a regression test for every bug fix when practical.
- For appropriate exported methods include an Example test for documentation.

## Documentation

- Use `cspell` to ensure spelling is correct; maintain the `cspell.json` file for
  correct spellings of words or variable names that `cspell` does not recognize.
- Lists in `cspell.json` should be ordered alphabetically.
- Use the `readable-prose` skill for creating documentation.
- All exported methods and constants should have a docstring
- Developer documentation with usage and contributing instructions should be in `README.md`.

# PR Instructions

- We use Shortcut for project management; Shortcut stories are referred to as SC-XXXX
  where XXXX is the story number.
- If working on a Shortcut story make sure the branch is sc-XXXX/feature where XXXX is
  the story number and feature is a slugified short description of the feature.
- If working on a Shortcut story add "FIXES SC-XXXX" to the body of the git commit
  message.
- When working on a story, make sure it is added to the current sprint, assigned an
  owner if not already assigned, and moved to the "Working on it" state.
- Ensure all stories being worked on have an effort estimate of 1, 2, 3, 5, or 8 points.
- Start commit subjects and PR titles with a bracket prefix for the type of change:
  [FEAT] for features, [FIX] for bug fixes, or [CHORE], [DOCS], [STYLE],
  [REFACTOR], [PERF], or [TEST] where appropriate. This is not the `feat:` style of
  conventional commits.
- Fill PR descriptions from `.github/pull_request_template.md`.
- Always run `staticcheck ./...` and `go test -race ./...` before committing.

### Git and attribution

- Don't stage or commit anything unless I explicitly ask you to. Saying "next step",
  or running a skill whose purpose is to commit, counts as asking.
- Never add attribution to commits, pull requests, or drafted text. That means no
  "Generated with ..." footers and no Co-Authored-By trailers.
- Never commit secrets such as `.env` files or local `*.db` databases.
- All git commits must be signed; prompt the user to unlock the gpg agent if needed.

# Improve these instructions

Suggest improvements only when a task reveals a concrete, reusable gap or conflict.
Explain the proposed change and ask before editing unless already requested. Otherwise
stay silent: do not announce "no improvements," invent suggestions, or repeat guidance
already captured here. Keep this general so that any local or remote agent can use it
as a reference, no matter the provider.
