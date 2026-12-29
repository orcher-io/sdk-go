# Contributing

## From a fresh checkout

Install Go 1.27 (see [go.mod](go.mod)) and stable Rust with rustfmt and Clippy.
The race detector needs cgo and a C compiler. Run the checks below from the
repository root. They need no Orcher engine.

```sh
cargo build --release --manifest-path internal/core/testlib/Cargo.toml
gofmt -l .
go mod tidy -diff
go vet ./...
go test -race ./...
go -C orcherotel test -race ./...
```

- Cargo builds a small library with extra calls for the Go tests in
  [internal/core](internal/core). Build it once and again when it changes.
  If the tests cannot find it under `testlib/target/release`, check whether
  Cargo uses a custom target directory. You can set `ORCHER_TEST_LIBRARY` to
  the absolute path of the library it built.
- `gofmt` lists files that need formatting. It should print nothing.
- `go mod tidy -diff` shows any changes needed to `go.mod` and `go.sum`
  without editing them.
- `go vet` checks for common mistakes.
- `go test -race` runs the tests with the race detector.

[CI](.github/workflows/ci.yml) also checks the formatting of the Rust library
and treats Clippy warnings as errors.

```sh
cargo fmt --manifest-path internal/core/testlib/Cargo.toml --check
cargo clippy --manifest-path internal/core/testlib/Cargo.toml --release --all-targets -- -D warnings
```

## Tests that need more setup

- `TestRecordedRuns` skips unless `ORCHER_VERIFY` points to sdk-core's
  `orcher-verify` program. It replays recorded runs.
- Tests ending in `OnAnEngine` run a worker and a client when
  `ORCHER_TEST_SERVER` is set to an engine's URL.
- The [contract suite](contract/README.md) runs the scenarios shared by all
  SDKs against an engine. It runs separately from the Go tests.

## Where to make a change

- The root package defines the public API. [orchertest](orchertest) lets
  applications test workflows in memory.
- [orcherotel](orcherotel) traces and measures a worker with OpenTelemetry. It
  is a Go module of its own, with its own version, so that programs without
  OpenTelemetry do not download it.
- [internal/runtime](internal/runtime) runs workflows. [internal/core](internal/core)
  loads and calls the native library.
- [examples](examples) contains the quick start and the README guide.
  `TestTheReadmeIsThisCode` compares the README's Go code with
  [examples/guide](examples/guide), so change both together.
- [scripts/protos.sh](scripts/protos.sh) generates `internal/proto` from a
  checkout of [orcher-io/protos](https://github.com/orcher-io/protos).

## Pull requests

Follow the [organization's contribution guide](https://github.com/orcher-io/.github/blob/main/CONTRIBUTING.md).
Keep the change to one topic, use a Conventional Commit title and say in
the template what you tested and what you skipped.

## License

By contributing, you agree that your contributions are licensed under the
[Apache License, Version 2.0](LICENSE).
