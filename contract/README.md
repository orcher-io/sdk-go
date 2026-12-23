# Contract suite

A check that a worker built with this SDK behaves as every Orcher worker must,
run against a real engine. It finds what unit tests cannot: a worker that
silently runs nothing, reports a failure wrongly or ignores an option.

The scenarios and the judging of them are sdk-core's: `verify/scenarios.json`
there holds the scenarios, and orcher-verify runs them against this SDK's
worker. The Rust, Python, TypeScript and Go SDKs serve the same workflows by the
same names.

- `catalog.go`: the workflows, tasks and actors the worker serves.
- `main.go`: starts the worker, has orcher-verify run the scenarios, then runs
  those that need workers of their own. It exits with 1 when one fails and 2
  when it cannot run.
- `harness-scenarios.json`: those last ones, copied from sdk-core's file.
- `orcher-verify.rev`: the sdk-core commit to install orcher-verify from.

To add a scenario, add it to sdk-core, serve its workflow in every SDK's
catalog, and move `orcher-verify.rev` to the sdk-core commit that has it.

## Running it

Start an engine on port 50051 with:

```bash
ORCHER_DURABLE_TASK_FAILURE=true
ORCHER_DEFAULT_HEARTBEAT_TIMEOUT_SECS=3
ORCHER_TIMEOUT_WATCHER_POLL_INTERVAL_SECS=1
ORCHER_TIMEOUT_WATCHER_GRACE_SECS=1
```

The last three let the engine notice a dead worker in seconds rather than after
a minute. Without them the scenarios about dead workers fail or take minutes.

Then create the namespace the suite runs in, install orcher-verify, and run:

```bash
orcher namespace create contract
cargo install --locked --git https://github.com/orcher-io/sdk-core \
  --rev "$(cat contract/orcher-verify.rev)" orcher-verify
ORCHER_CORE_LIBRARY=/path/to/liborcher_core.so go run ./contract
```

The namespace is not `default` on purpose: a child workflow created in the wrong
namespace would land in the right one there by luck. `ORCHER_NAMESPACE`,
`ORCHER_SERVER_URL` and `ORCHER_VERIFY` name another namespace, engine or
orcher-verify, and `go run ./contract -h` lists the flags.

`engine-restart-then-dispatch` is skipped unless `ORCHER_CONTRACT_RESTART_CMD`
is a command that restarts the engine.
