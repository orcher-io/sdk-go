# Upgrading

This file lists what changes for your code from one release to the next, and
what to use in place of anything deprecated.

The Go SDK is a preview: until 1.0, any release can change its API. Each such
change is listed here.

## How deprecation works

- A deprecated name has a `Deprecated:` comment that says what to use instead.
  Editors strike it through, and `staticcheck` reports it. It is listed here
  and in the changelog.
- It keeps working for at least two minor releases and six months, whichever is
  longer.
- It is removed only in a major release. Before 1.0 that means a release that
  says so here; nothing deprecated is removed in 0.x without one.

## With engine 0.9.0

These come with the engine, whatever version of the SDK you use.

### A workflow ID starts once

Starting a
workflow under an ID that an earlier run has used is now refused unless the
start allows it. Until now it was refused only while the earlier run was open,
and ran the whole workflow again after that.

The refusal is a `*WorkflowError` with `CodeWorkflowAlreadyExists` and the
earlier run's `RunID`. To go on with that run, take a handle on the ID:

```go
handle, err := client.StartWorkflow(ctx, FulfillOrder, order, options)
if failed, ok := errors.AsType[*orcher.WorkflowError](err); ok && failed.Code == orcher.CodeWorkflowAlreadyExists {
	handle, err = client.GetWorkflowHandle(FulfillOrder, order.ID), nil
}
```

Code that means to run an ID again has to say so in `StartWorkflowOptions`:

| You want | `WorkflowIDReusePolicy` |
|---|---|
| A new run once the earlier one has ended | `AllowDuplicate`, the default until now |
| A new run only if the earlier one did not complete | `AllowDuplicateFailedOnly` |
| A new run in any case, ending one that is still open | `TerminateIfRunning` |

You can set these before you upgrade the engine: older engines know them too.
Starts without a `WorkflowID` get a random one and are not affected, nor are
child workflows, retries, restarts and runs on a cron schedule.

### An update ID runs once

`UpdateWithOptions` under the `UpdateID` of an update that was answered before
returns that answer, and no longer runs the handler again.

## Supported engines

The SDK is tested with engine 0.7.11 and later. Two features need a newer one:

| Feature | Engine |
|---|---|
| `ctx.Patched` | 0.7.12 |
| Streams | 0.7.15 |

## 0.3.0

`orchertest` follows `WorkflowIDReusePolicy`, which it used to ignore. A test
that starts an ID again after its workflow has ended needs to set
`AllowDuplicate`, as the program does with an engine that starts an ID once.

## 0.2.4

A client and a worker now read `ORCHER_SERVER_URL`, `ORCHER_NAMESPACE` and
`ORCHER_API_KEY` for what the code does not set, and a worker also reads
`ORCHER_MAX_LIVE_RUNS`. Settings in code win. If your environment already has
one of these for something else, set that value in code.

- An empty `APIKey` means the variable's. To send no key while `ORCHER_API_KEY` is
  set, for example to a second engine, use `NoAPIKey` on `ClientConfig` and on
  the worker's builder.
- A key is sent to another machine only over https. A program that has
  `ORCHER_API_KEY` set, ignored until now, and uses an `http://` address of
  another machine therefore refuses to connect. Use https, or set
  `ORCHER_ALLOW_PLAINTEXT_CREDENTIALS=true`.

## 0.2.1

On engine 0.7.21 and later, 0.2.0 delivered only the first event that a run
sent to its child workflows with `ChildWorkflowHandle.SendEvent`. 0.2.1
delivers all of them, also in runs that 0.2.0 started. An event that 0.2.0
already lost stays lost: a child that still waits for it needs the event sent
again, for example with a `Client`.

## 0.2.0

`SessionOptions.MaxConcurrentTasks` and `SessionOptions.HeartbeatInterval` are
removed. Nothing ever read them: a worker's sessions share one session queue,
so a per-session limit can't be kept, and sessions send no heartbeats. Delete
the fields where you set them. How many sessions a worker hosts is the worker's
`MaxSessions`.
