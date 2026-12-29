package orcherotel

import (
	"context"
	"time"

	orcher "github.com/orcher-io/sdk-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// MetricsOptions is how NewMetricsInterceptor measures.
type MetricsOptions struct {
	// MeterProvider takes the measurements. The default is the program's own,
	// from otel.GetMeterProvider.
	MeterProvider metric.MeterProvider
}

// prefix sets what a worker measures apart from the engine's own metrics.
const prefix = "orcher.worker."

// NewMetricsInterceptor counts and times what a worker runs:
//
//	orcher.worker.workflow.started, .completed, .failed         by workflow type
//	orcher.worker.workflow.duration                             and outcome
//	orcher.worker.task.started, .completed, .failed, .retry     by task name
//	orcher.worker.task.duration                                 and outcome
//	orcher.worker.actor.operation.started, .completed, .failed  by actor and operation
//	orcher.worker.actor.operation.duration                      and outcome
//
// Durations are in seconds. A workflow is counted and timed once per run,
// waits included, however often its code is replayed. A task counts per
// attempt, and retry counts those after the first.
//
// The outcome is completed, failed, cancelled or restarted_fresh. The last two
// are counted as neither completed nor failed.
func NewMetricsInterceptor(options MetricsOptions) orcher.Interceptor {
	provider := options.MeterProvider
	if provider == nil {
		provider = otel.GetMeterProvider()
	}
	meter := provider.Meter(scope)
	workflows := newInstruments(meter, "workflow", "workflow runs",
		0.1, 0.5, 1, 5, 10, 30, 60, 300, 900, 3600, 4*3600, 24*3600, 7*24*3600, 30*24*3600)
	tasks := newInstruments(meter, "task", "task attempts", shortDurations...)
	operations := newInstruments(meter, "actor.operation", "actor operations", shortDurations...)
	retries := counter(meter, "task.retry", "Task attempts after the first")

	return orcher.Interceptor{
		Name: "metrics",
		Workflow: func(ctx *orcher.WorkflowContext, input any, next orcher.WorkflowNext) (any, error) {
			which := attribute.NewSet(workflowTypeKey.String(ctx.WorkflowType()))
			started := ctx.Time().Now()
			if !ctx.IsReplaying() {
				workflows.start(context.Background(), which)
			}
			result, err := next(ctx, input)
			if !ctx.IsReplaying() {
				// The engine's clock said when it started.
				workflows.end(context.Background(), which, max(time.Since(started), 0), workflowOutcome(ctx, err))
			}
			return result, err
		},
		Task: func(ctx orcher.TaskContext, input any, next orcher.TaskNext) (any, error) {
			which := attribute.NewSet(taskNameKey.String(ctx.TaskType()))
			tasks.start(ctx, which)
			if ctx.IsRetry() {
				retries.Add(ctx, 1, metric.WithAttributeSet(which))
			}
			started := time.Now()
			result, err := next(ctx, input)
			tasks.end(ctx, which, time.Since(started), taskOutcome(ctx, err))
			return result, err
		},
		Operation: func(ctx orcher.SharedActorContext, input any, next orcher.OperationNext) (any, error) {
			which := attribute.NewSet(actorNameKey.String(ctx.ActorName()), actorOperationKey.String(ctx.OperationName()))
			operations.start(ctx, which)
			started := time.Now()
			result, err := next(ctx, input)
			operations.end(ctx, which, time.Since(started), outcomeOf(err))
			return result, err
		},
	}
}

var shortDurations = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 1800, 3600}

// instruments measures one kind of execution.
type instruments struct {
	started, completed, failed metric.Int64Counter
	duration                   metric.Float64Histogram
}

func newInstruments(meter metric.Meter, name, what string, bounds ...float64) instruments {
	duration, err := meter.Float64Histogram(prefix+name+".duration", metric.WithUnit("s"),
		metric.WithDescription("How long "+what+" took"), metric.WithExplicitBucketBoundaries(bounds...))
	handle(err)
	return instruments{
		started:   counter(meter, name+".started", "Started "+what),
		completed: counter(meter, name+".completed", "Completed "+what),
		failed:    counter(meter, name+".failed", "Failed "+what),
		duration:  duration,
	}
}

func counter(meter metric.Meter, name, description string) metric.Int64Counter {
	c, err := meter.Int64Counter(prefix+name, metric.WithDescription(description))
	handle(err)
	return c
}

// handle reports a meter's error. What the meter made works all the same.
func handle(err error) {
	if err != nil {
		otel.Handle(err)
	}
}

func (i instruments) start(ctx context.Context, which attribute.Set) {
	i.started.Add(ctx, 1, metric.WithAttributeSet(which))
}

func (i instruments) end(ctx context.Context, which attribute.Set, took time.Duration, o outcome) {
	switch o {
	case completed:
		i.completed.Add(ctx, 1, metric.WithAttributeSet(which))
	case failed:
		i.failed.Add(ctx, 1, metric.WithAttributeSet(which))
	}
	i.duration.Record(ctx, took.Seconds(), metric.WithAttributeSet(which), metric.WithAttributes(outcomeKey.String(string(o))))
}
