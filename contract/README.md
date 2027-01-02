# Contract suite

A check that a worker built with this SDK behaves as every Orcher worker must,
run against a real engine. It finds what unit tests cannot: a worker that
silently runs nothing, reports a failure wrongly or ignores an option.

The scenarios and the judging of them are sdk-core's: `verify/scenarios.json`
there holds the scenarios, and orcher-verify starts this worker, runs them
against it and stops it. Every SDK's worker serves the same workflows by the
same names.

- `catalog.go`: the workflows, tasks and actors the worker serves.
- `main.go`: the worker. sdk-core's `verify/README.md` lists the environment
  variables that orcher-verify gives it.

CI runs the suite against the newest engine release, with the `contract` action
of sdk-core. The sdk-core commit in `.github/workflows/ci.yml` says which
scenarios run.

To add a scenario, add it to sdk-core, serve its workflow in every SDK's
catalog, and move the action in `ci.yml` to the sdk-core commit that has it.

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

Then install orcher-verify from the commit in `ci.yml`, and run:

```bash
cargo install --locked --git https://github.com/orcher-io/sdk-core \
  --rev <commit> orcher-verify
go build -o /tmp/contract-worker ./contract
orcher-verify scenarios --server-url http://localhost:50051 --sdk go \
  --worker-command /tmp/contract-worker
```

The worker uses the worker stream, which engine 0.9.0 and later serve by default
and older ones with `ORCHER_WORKER_SESSIONS_ENABLED=true`, and polls any other
engine. Set
`ORCHER_CONTRACT_TRANSPORT=poll` to run the scenarios over polling.

`engine-restart-then-dispatch` is skipped without `--restart-command`, a command
that restarts the engine.
