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

## Supported engines

The SDK is tested with engine 0.7.11 and later. Two features need a newer one:

| Feature | Engine |
|---|---|
| `ctx.Patched` | 0.7.12 |
| Streams | 0.7.15 |

## 0.2.5

A worker now gets its work over one stream instead of by polling, with an
engine that serves the stream. Engine 0.9.0 and later do so by default, and
older ones only with `ORCHER_WORKER_SESSIONS_ENABLED=true` set on them. With an
engine that does not serve it, the worker polls, as before. To keep polling, set
it on the worker:

```go
orcher.NewWorkerBuilder().Transport(orcher.TransportPoll)
```

`WorkflowPollerCount`, `TaskPollerCount` and `ActorPollerCount` count only when
the worker polls. `TransportStream` is now the zero value of `Transport`.

The stream is one long call. A proxy or load balancer between the worker and
the engine must let it stay open; if it cuts long or idle calls, raise those
limits for `orcher.v1.WorkerSession`, or keep polling.

After an engine upgrade that turns the stream on, a worker that is already
running can take five to six minutes to move to it. Restart the worker to move
it at once.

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
