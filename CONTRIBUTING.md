# Contributing to Triegraph

Thanks for your interest in contributing! This guide covers how to set up a development environment, run the checks, and submit a change.

## Development environment

- **Go 1.26+** (see `go.mod`)
- **golangci-lint v2.13.1.** `make lint` fails when it is missing, rather than passing quietly.
- **The protobuf toolchain**, for `make drift-check`. Run `make tools` to install the pinned versions.
- **[uv](https://docs.astral.sh/uv/)** (optional), for the Python sidecar's tests.

```bash
git clone https://github.com/efathom/triegraph.git
cd triegraph
go mod download
make tools
```

## Build and test

```bash
make build              # go build ./...
make test               # all Go tests
make race               # all Go tests under the race detector
make lint               # golangci-lint
make fmt-check          # gofmt
make drift-check        # regenerated protobuf and ANTLR code matches what is committed
make sidecar-test       # the Python sidecar (skipped without uv)
make badger-patch-test  # the local Badger patch's tests
make ci                 # all of the above, as CI runs it
make chaos              # the nemesis suite (~8 min); run it for changes to replication, transactions or placement
```

Run a single package or test while you work, for example `go test ./internal/pd -run TestName`, and the whole suite before you open a PR. `make ci` is slow (about 50 minutes on a CI runner) because the cluster tests run twice: once normally and once under `-race`.

## Code style

- Run `gofmt`. CI enforces it on everything except generated code (`internal/rpc/*.pb.go`, `internal/cypher/parser/`).
- Return errors up the call stack rather than panicking.
- Pass `context.Context` as the first argument to functions that block or do I/O.
- Keep hot-path graph data off the Go heap, in the arenas (`internal/arena`).
- Don't add cgo to query or traversal paths.

## Tests

- **Write the failing test first, then the fix.** A bug fix comes with a test that fails without it.
- **No unbounded sleeps.** Wait on a condition with a deadline (`internal/testkit.WaitFor`, scaled with `testkit.Scale`). Every background goroutine a test starts stops when the test ends.
- **Assert on results, not counts.** A gate test compares rows; a count passes for a plan that binds the wrong variable.
- **Test correctness under failure.** Anything that touches replication, transactions, splits, merges or moves needs a test under `test/cluster`. If it can lose or duplicate data, it also needs a `make chaos` run.

## Generated code

- **Protobuf:** edit `proto/*.proto`, then run `make proto`.
- **Cypher grammar:** edit the grammar, then run `make grammar`.

Commit the generated output; `make drift-check` fails if it is out of date.

## Third-party code

`third_party/badger` is Badger v4.9.6 with a local fix, used through a `replace` in `go.mod`. Don't edit it without adding an entry to its `PATCHES.md`, with a test that fails without the change.

## Pull request process

1. Open an issue to discuss larger changes before implementing them.
2. Create a feature branch from `main`.
3. Make the change, with tests.
4. Run `make ci`, plus `make chaos` where it applies.
5. Open a PR using the pull request template. Say what could go wrong if it merges, and whether the change can be rolled back (for example, whether it changes an on-disk format).

All contributions are made under the [Apache 2.0](LICENSE) license.

## Getting help

Ask questions or report bugs via [Issues](https://github.com/efathom/triegraph/issues).
