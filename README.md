<!-- banner -->
<p>
  <img alt="ORCHER Go SDK" src="https://raw.githubusercontent.com/orcher-io/sdk-go/main/assets/banner.svg#gh-dark-mode-only" width="100%">
  <img alt="ORCHER Go SDK" src="https://raw.githubusercontent.com/orcher-io/sdk-go/main/assets/banner-light.svg#gh-light-mode-only" width="100%">
</p>
<!-- /banner -->

<p align="center"><sub>Crash-proof workflows, written as plain Go.</sub></p>

<br />

<div>
  <a href="https://github.com/orcher-io/sdk-go/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/orcher-io/sdk-go/ci.yml?branch=main&style=flat-square&labelColor=0a0a0a&color=38BDF0&logo=github&logoColor=white&label=CI" alt="CI"></a>
  <a href="./LICENSE"><img src="https://img.shields.io/badge/license-Apache_2.0-04B385?style=flat-square&labelColor=0a0a0a" alt="Apache 2.0"></a>
  <a href="https://docs.orcher.io"><img src="https://img.shields.io/badge/docs-docs.orcher.io-38BDF0?style=flat-square&labelColor=0a0a0a" alt="docs"></a>
  <a href="https://discord.gg/38gKYBUqjZ"><img src="https://img.shields.io/badge/chat-Discord-04B385?style=flat-square&labelColor=0a0a0a&logo=discord&logoColor=white" alt="Discord"></a>
</div>

<br />

Write ordinary functions; ORCHER journals each step and resumes interrupted runs where they stopped.

- <img height="14" src="https://octicons-col.vercel.app/sync/38BDF0"> **Durable**: every step journaled; crashed runs resume on another worker
- <img height="14" src="https://octicons-col.vercel.app/code/38BDF0"> **Plain Go**: functions with typed inputs and results; no code generation and no cgo
- <img height="14" src="https://octicons-col.vercel.app/history/38BDF0"> **Deterministic replay**: step ids, time and randomness stay the same on every replay
- <img height="14" src="https://octicons-col.vercel.app/iterations/38BDF0"> **Smart retries**: per-task policies and never-retry error types
- <img height="14" src="https://octicons-col.vercel.app/clock/38BDF0"> **Timers and events**: sleep for days or wait for an outside event
- <img height="14" src="https://octicons-col.vercel.app/git-branch/38BDF0"> **Child workflows**: compose and run workflows in parallel
- <img height="14" src="https://octicons-col.vercel.app/database/38BDF0"> **Actors**: stateful objects with a single writer per key
- <img height="14" src="https://octicons-col.vercel.app/beaker/38BDF0"> **Testing**: run workflows in memory with mocks and a fake clock
- <img height="14" src="https://octicons-col.vercel.app/shield-lock/38BDF0"> **Private**: payloads can be encrypted with a key the engine never has

<br />

### <img height="16" src="https://octicons-col.vercel.app/download/38BDF0"> Install

```bash
go get github.com/orcher-io/sdk-go
```

You need Go 1.27 or later and an ORCHER engine to run workflows against. The
SDK runs on the same Rust core as the other ORCHER SDKs. Go loads it at run
time without cgo, so building needs no C compiler and cross-compiling works as
usual.

The program needs an image with a C library, such as `debian` or
`distroless/base`; `scratch` and `distroless/static` have none. For Alpine,
build with `-tags orcher_musl -ldflags '-I /lib/ld-musl-x86_64.so.1'`
(`aarch64` on arm64).

[UPGRADING.md](UPGRADING.md) lists what each release changes for your code.

The core library is part of the program, and nothing is downloaded when it
runs. Set `ORCHER_CORE_LIBRARY` to the path of another one to use that instead.

<br />

### <img height="16" src="https://octicons-col.vercel.app/play/38BDF0"> Quick start

Define tasks and a workflow as package variables. They register themselves, and
the worker runs everything the program defines:

```go
type Order struct {
	ID    string `json:"id"`
	Email string `json:"email"`
}

var SendConfirmation = orcher.Task("send-confirmation",
	func(ctx orcher.TaskContext, order Order) (string, error) {
		return fmt.Sprintf("sent confirmation for %s to %s", order.ID, order.Email), nil
	}).Retry(3)

var ConfirmOrder = orcher.Workflow("confirm-order",
	func(ctx *orcher.WorkflowContext, order Order) (string, error) {
		return ctx.ExecuteTask(SendConfirmation, order).Get()
	})
```

```go
func runWorker(ctx context.Context) error {
	worker, err := orcher.NewWorkerBuilder().
		TaskQueue("orders").
		Build(ctx)
	if err != nil {
		return err
	}
	return worker.Run(ctx) // until ctx ends
}
```

Start it from any process and wait for the result:

```go
func confirm(ctx context.Context) (string, error) {
	client, err := orcher.NewClient(ctx, orcher.ClientConfig{})
	if err != nil {
		return "", err
	}
	handle, err := client.StartWorkflow(ctx, ConfirmOrder, Order{ID: "order-1", Email: "ada@example.com"},
		orcher.StartWorkflowOptions{TaskQueue: "orders"})
	if err != nil {
		return "", err
	}
	return handle.Result(ctx) // a string, as ConfirmOrder returns
}
```

Both use the engine at `http://localhost:50051`. To point them at another one,
set these in the environment, or give the same settings in code, which wins:

| Variable | Default |
| --- | --- |
| `ORCHER_SERVER_URL` | `http://localhost:50051` |
| `ORCHER_NAMESPACE` | `default` |
| `ORCHER_API_KEY` | none |
| `ORCHER_MAX_LIVE_RUNS`, for workers | `0` |
| `ORCHER_VERSION_ID`, for workers | none |

To send no key to an engine while `ORCHER_API_KEY` is set, use `NoAPIKey`.

The compiler checks what a task or workflow is given and what it returns. A
package that nothing else imports is not part of a Go program, so import it for
its definitions with `import _ "shop/orders"`.

> [!TIP]
> Workflow code is replayed from its history every time it resumes, so it must
> be deterministic. Do I/O and anything else that touches the outside world in
> tasks, and use `ctx.Time()`, `ctx.Random()`, `ctx.Sleep()` and `ctx.Go()` in
> workflows.

[`examples/quickstart`](examples/quickstart/main.go) is a whole program with a
test.

<br />

### <img height="16" src="https://octicons-col.vercel.app/book/38BDF0"> Guide

<details>
<summary><b>In parallel</b>: call several tasks at once</summary>

<br />

A call starts when it is made, and `Get` waits for it:

```go
var PriceOrder = orcher.Workflow("price-order",
	func(ctx *orcher.WorkflowContext, items []string) (int, error) {
		var prices []*orcher.TaskCall[int]
		for _, item := range items {
			prices = append(prices, ctx.ExecuteTask(PriceItem, item))
		}
		total := 0
		for _, price := range prices {
			cents, err := price.Get()
			if err != nil {
				return 0, err
			}
			total += cents
		}
		return total, nil
	})
```

`ctx.Go` runs a function of several steps beside the rest of the workflow. Plain
goroutines and channels are not replayed, so keep those for tasks.

</details>

<details>
<summary><b>Timers</b>: sleep for minutes or months</summary>

<br />

A timer is recorded by the engine, so no worker is busy while it runs, and a
restart doesn't reset it:

```go
var Trial = orcher.Workflow("trial",
	func(ctx *orcher.WorkflowContext, email string) (bool, error) {
		if err := ctx.Sleep(14 * 24 * time.Hour); err != nil {
			return false, err
		}
		return ctx.ExecuteTask(SendTrialEnded, email).Get()
	})
```

</details>

<details>
<summary><b>Events</b>: wait for something outside the workflow</summary>

<br />

A workflow can park until a named event arrives, with a deadline or, with
`WaitForEvent`, without one:

```go
var Approval = orcher.Workflow("approval",
	func(ctx *orcher.WorkflowContext, requestID string) (string, error) {
		approved, arrived, err := ctx.WaitForEventWithTimeout[bool]("approved", 72*time.Hour)
		switch {
		case err != nil:
			return "", err
		case !arrived:
			return requestID + " expired", nil
		case approved:
			return requestID + " approved", nil
		default:
			return requestID + " rejected", nil
		}
	})
```

Send the event from a client:

```go
func approve(ctx context.Context, client *orcher.Client) error {
	return client.GetWorkflowHandle(Approval, "approval-42").SendEvent(ctx, "approved", true)
}
```

</details>

<details>
<summary><b>Queries and updates</b>: read and change a running workflow</summary>

<br />

```go
var GetStatus = orcher.Query("get-status",
	func(ctx *orcher.WorkflowContext, _ struct{}) (string, error) {
		status, _, err := ctx.GetState[string]("status")
		return status, err
	})

var ChangeAddress = orcher.Update("change-address",
	func(ctx *orcher.WorkflowContext, address string) (bool, error) {
		if address == "" {
			return false, errors.New("an address is needed")
		}
		return true, ctx.SetState("address", address)
	})
```

```go
func ask(ctx context.Context, client *orcher.Client) error {
	handle := client.GetWorkflowHandle(ShipOrder, "order-1")
	status, err := handle.Query(ctx, GetStatus, struct{}{})
	if err != nil {
		return err
	}
	slog.Info("the order", "status", status)
	_, err = handle.Update(ctx, ChangeAddress, "1 New Street")
	return err
}
```

`handle.UpdateWithOptions` takes an `UpdateID`. A second call under the same ID
does not run the handler again: it gets the first call's answer. That takes
engine 0.9.0. Older engines do so only while the first call still waits.

A workflow whose answers need its own variables registers them itself, with
`ctx.RegisterQueryHandler` and `ctx.RegisterUpdateHandler`.

</details>

<details>
<summary><b>Child workflows</b>: compose workflows from workflows</summary>

<br />

```go
var ShipOrder = orcher.Workflow("ship-order",
	func(ctx *orcher.WorkflowContext, orderID string) (string, error) {
		label, err := ctx.ExecuteChildWorkflow(PrintLabel, orderID).Get()
		if err != nil {
			return "", err
		}
		return orderID + " shipped with " + label, nil
	})
```

`ctx.StartChildWorkflow` returns a handle instead, to send the child events or
cancel it.

</details>

<details>
<summary><b>Retries</b>: decide which failures are worth retrying</summary>

<br />

List the error types never to retry in the task's policy, or return
`orcher.NewNonRetryableError`, which is never retried whatever the policy:

```go
var Charge = orcher.Task("charge",
	func(ctx orcher.TaskContext, orderID string) (string, error) {
		return "", orcher.NewApplicationError("CardDeclined", "card declined for "+orderID)
	}).RetryPolicy(orcher.RetryPolicy{MaxAttempts: 5, NonRetryableErrorTypes: []string{"CardDeclined"}})
```

Options chained onto a call, such as `ctx.ExecuteTask(Charge, id).Timeout(d)`,
take the place of the task's own.

</details>

<details>
<summary><b>Sagas</b>: undo what was done when a later step fails</summary>

<br />

A step that succeeds leaves its compensation. When a later one fails, the
compensations run in reverse order:

```go
var BookTrip = orcher.Workflow("book-trip",
	func(ctx *orcher.WorkflowContext, trip Trip) (string, error) {
		var saga orcher.Saga
		hotel, err := saga.AddStep(ctx.ExecuteTask(BookHotel, trip.Hotel).Get).
			WithCompensation(func() (bool, error) { return ctx.ExecuteTask(CancelHotel, trip.Hotel).Get() }).
			Execute()
		if err != nil {
			return "", err
		}
		flight, err := saga.AddStep(ctx.ExecuteTask(BookFlight, trip.Flight).Get).Execute()
		if err != nil {
			return "", err // the hotel is cancelled by now
		}
		saga.Commit()
		return hotel + " and " + flight, nil
	})
```

A compensation is a function of its own, so that its task starts only when it is
needed.

</details>

<details>
<summary><b>Tasks with dependencies</b>: give a task a database or an API client</summary>

<br />

A task can be a method, and its worker is given the value to call it on:

```go
type Payments struct{ APIKey string }
```

```go
func (p *Payments) Refund(ctx orcher.TaskContext, chargeID string) (string, error) {
	return "refunded " + chargeID, nil
}
```

```go
var Refund = orcher.TaskMethod("refund", (*Payments).Refund)
```

```go
func givePayments(worker *orcher.Worker, key string) error {
	return worker.RegisterTaskInstance(&Payments{APIKey: key})
}
```

</details>

<details>
<summary><b>Actors</b>: state with one writer per key</summary>

<br />

Operations on one key run one at a time. Shared operations only read, and may
run together:

```go
var Cart = orcher.Actor("Cart")

var AddItem = Cart.Operation("add_item",
	func(ctx orcher.ActorContext, item string) (int, error) {
		items, err := ctx.State().Update("items", func(items []string) []string { return append(items, item) })
		return len(items), err
	})

var CountItems = Cart.SharedOperation("count_items",
	func(ctx orcher.SharedActorContext, _ struct{}) (int, error) {
		items, _, err := ctx.State().Get[[]string]("items")
		return len(items), err
	})
```

```go
func addTea(ctx context.Context, client *orcher.Client) (int, error) {
	return client.Actor(Cart, "user-42").Invoke(ctx, AddItem, "tea")
}
```

</details>

<details>
<summary><b>Namespaces</b>: keep teams or stages apart</summary>

<br />

```go
func createNamespace(ctx context.Context, client *orcher.Client) error {
	_, err := client.CreateNamespace(ctx, "orders", orcher.CreateNamespaceOptions{
		Description:   "Order workflows",
		RetentionDays: 30, // the default is the engine's own period
	})
	return err
}
```

A client and a worker use the namespace in `ClientConfig.Namespace` and
`WorkerBuilder.Namespace`. `UpdateNamespace`, `ListNamespaces`,
`DeprecateNamespace` and `DeleteNamespace` do the rest.

</details>

<details>
<summary><b>Encryption</b>: keep payloads from the engine</summary>

<br />

Payloads are encrypted with AES-256-GCM before they leave the process. Clients
and workers need the same key:

```go
func encrypted(ctx context.Context, key []byte) (*orcher.Client, *orcher.Worker, error) {
	encryption := &orcher.Encryption{Key: key, KeyID: "2026-12"}
	client, err := orcher.NewClient(ctx, orcher.ClientConfig{Encryption: encryption})
	if err != nil {
		return nil, nil, err
	}
	worker, err := orcher.NewWorkerBuilder().Encryption(encryption).TaskQueue("orders").Build(ctx)
	return client, worker, err
}
```

Names, ids and error messages are not encrypted. Once every client, worker and
open run encrypts, set `RejectUnencrypted` too: a payload that is not encrypted
is then refused, and no longer read as it is.

</details>

<details>
<summary><b>Interceptors and plugins</b>: add to what a worker runs</summary>

<br />

An interceptor wraps every workflow, task or operation:

```go
var Timing = orcher.Interceptor{
	Name: "timing",
	Task: func(ctx orcher.TaskContext, input any, next orcher.TaskNext) (any, error) {
		start := time.Now()
		result, err := next(ctx, input)
		ctx.Logger().Info("ran", "took", time.Since(start), "error", err)
		return result, err
	},
}
```

`NewLoggingInterceptor` is a ready-made one. It logs when each of them starts and
ends, how long it took and why it failed. Inputs and results are left out unless
you ask for them.

Package [orcherotel](orcherotel) has two more, which trace and measure a worker
with OpenTelemetry.

A plugin brings tasks and interceptors with settings of their own. Its tasks are
defined with no function, for workflows to call, and it gives the worker the
functions:

```go
var Generate = orcher.Task[string, string]("ai.generate", nil)
```

```go
type Models struct {
	APIKey  string
	Timeout time.Duration
}
```

```go
func (m *Models) Setup(setup *orcher.PluginSetup) error {
	setup.Task(Generate, m.generate).Timeout(m.Timeout)
	return nil
}
```

```go
func withModels(key string) *orcher.WorkerBuilder {
	return orcher.NewWorkerBuilder().
		TaskQueue("orders").
		Interceptor(orcher.NewLoggingInterceptor(orcher.LoggingOptions{})).
		Interceptor(Timing).
		Plugin(&Models{APIKey: key, Timeout: time.Minute})
}
```

</details>

<details>
<summary><b>Testing</b>: run workflows without an engine</summary>

<br />

Package `orchertest` runs workflows in memory. Tasks are given their answers, and
the clock moves by itself, so a workflow that waits for days takes no time:

```go
func TestConfirmOrder(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	env.MockTask(SendConfirmation).Returns("sent")

	receipt, err := env.ExecuteWorkflow(ConfirmOrder, Order{ID: "order-1"})
	if err != nil || receipt != "sent" {
		t.Errorf("got %q, %v", receipt, err)
	}
}
```

It also tests a task (`RunTask`) or an actor (`NewTestActor`) on its own.

`orchertest.ReplayHistories("histories")` checks a change to a workflow against
real runs before you deploy it. Save the open runs with `orcher workflow export
--out histories`; its report's `AssertReplays(t)` fails the test and names each
run that could not go on with the new code.

</details>

<br />

### <img height="16" src="https://octicons-col.vercel.app/heart/38BDF0"> Contributing

Issues and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md)
for how to build, test and propose a change.

### <img height="16" src="https://octicons-col.vercel.app/law/38BDF0"> License

Licensed under the [Apache License, Version 2.0](LICENSE).
