# ORCHER Go SDK

Crash-proof workflows, written as plain Go.

> [!NOTE]
> This SDK is being built and has no public API yet.

The SDK runs on the same Rust core as the other ORCHER SDKs. The core is a
shared library that Go loads at run time, without cgo, so building needs no C
compiler and cross-compiling works as usual. It needs Go 1.27 or later.

## Development

The tests load a small library built from `internal/core/testlib`, which needs
a Rust toolchain:

```sh
cargo build --release --manifest-path internal/core/testlib/Cargo.toml
go test -race ./...
```
