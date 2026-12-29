# orcherotel

OpenTelemetry traces and metrics for workers of the
[Orcher Go SDK](https://github.com/orcher-io/sdk-go).

```bash
go get github.com/orcher-io/sdk-go/orcherotel
```

```go
provider := sdktrace.NewTracerProvider(
	sdktrace.WithBatcher(exporter),
	sdktrace.WithIDGenerator(orcherotel.NewIDGenerator()),
)
otel.SetTracerProvider(provider)

worker, err := orcher.NewWorkerBuilder().
	TaskQueue("orders").
	Interceptor(orcherotel.NewTracingInterceptor(orcherotel.TracingOptions{})).
	Interceptor(orcherotel.NewMetricsInterceptor(orcherotel.MetricsOptions{})).
	Build(ctx)
```

Traces and metrics go to the program's own OpenTelemetry providers, unless the
options name others.

## Traces

Each workflow run, task attempt and actor operation has a span:
`workflow.<type>`, `task.<name>` and `actor.<name>.<operation>`. All spans of a
run are in one trace, also when several workers did the work.

- `NewIDGenerator` makes the workflow's span the parent of its tasks' spans.
  Without it they still share a trace, but a viewer shows the parent as missing.
- The workflow's span is sent when the run ends. Until then a viewer shows its
  tasks without it.
- A task's context has its span, so the spans of its own HTTP or database calls
  go under it.
- To trace only some runs, set `SampleRatio`, not a ratio on the provider. It
  traces a run completely or not at all.
- A failure's message is on its span. Inputs and results are not.

## Metrics

| Metric | Type | Attributes |
| --- | --- | --- |
| `orcher.worker.workflow.started`, `.completed`, `.failed` | Counter | `orcher.workflow.type` |
| `orcher.worker.workflow.duration` | Histogram, seconds | the same and `orcher.outcome` |
| `orcher.worker.task.started`, `.completed`, `.failed`, `.retry` | Counter | `orcher.task.name` |
| `orcher.worker.task.duration` | Histogram, seconds | the same and `orcher.outcome` |
| `orcher.worker.actor.operation.started`, `.completed`, `.failed` | Counter | `orcher.actor.name`, `orcher.actor.operation` |
| `orcher.worker.actor.operation.duration` | Histogram, seconds | the same and `orcher.outcome` |

A workflow counts once per run, and its duration includes its waits. A task
counts once per attempt. The outcome is `completed`, `failed`, `cancelled` or
`restarted_fresh`; the last two count as neither completed nor failed.
