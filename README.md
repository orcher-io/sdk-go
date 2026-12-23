# ORCHER Go SDK

Crash-proof workflows, written as plain Go.

> [!NOTE]
> This SDK is being built and has no public API yet.

The SDK runs on the same Rust core as the other ORCHER SDKs. The core is a
shared library that Go loads at run time, without cgo, so building needs no C
compiler and cross-compiling works as usual. It needs Go 1.27 or later.

## Testing workflows

Package `orchertest` runs workflows in memory, without an engine. Tasks are
given their answers, and the clock moves on by itself:

```go
func TestConfirmOrder(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	env.MockTask(SendConfirmation).Returns("sent")

	receipt, err := env.ExecuteWorkflow(ConfirmOrder, Order{ID: "1"})
	if err != nil || receipt != "sent" {
		t.Errorf("got %q, %v", receipt, err)
	}
}
```

It also tests a task (`RunTask`) or an actor (`NewTestActor`) on its own.

## Development

The tests load a small library built from `internal/core/testlib`, which needs
a Rust toolchain:

```sh
cargo build --release --manifest-path internal/core/testlib/Cargo.toml
go test -race ./...
```

More tests need parts of the platform, and are skipped without them:

| Test | Needs |
| --- | --- |
| `TestRecordedRuns` replays the runs sdk-core recorded | `ORCHER_VERIFY`: sdk-core's `orcher-verify` program |
| Those named `…OnAnEngine` run a worker and a client | `ORCHER_TEST_SERVER`: an engine's URL, and `ORCHER_CORE_LIBRARY`: the core library |

`scripts/protos.sh` generates `internal/proto` from a checkout of the protos
repository.
