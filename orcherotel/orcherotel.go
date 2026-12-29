// Package orcherotel traces and measures what an Orcher worker runs, with
// OpenTelemetry:
//
//	worker, err := orcher.NewWorkerBuilder().
//		TaskQueue("orders").
//		Interceptor(orcherotel.NewTracingInterceptor(orcherotel.TracingOptions{})).
//		Interceptor(orcherotel.NewMetricsInterceptor(orcherotel.MetricsOptions{})).
//		Build(ctx)
//
// Both use the program's own OpenTelemetry providers, those given to
// otel.SetTracerProvider and otel.SetMeterProvider, unless their options name
// others.
package orcherotel

import (
	"errors"

	orcher "github.com/orcher-io/sdk-go"
	"go.opentelemetry.io/otel/attribute"
)

// scope is the name of this instrumentation.
const scope = "github.com/orcher-io/sdk-go/orcherotel"

const (
	workflowIDKey     = attribute.Key("orcher.workflow.id")
	runIDKey          = attribute.Key("orcher.workflow.run_id")
	workflowTypeKey   = attribute.Key("orcher.workflow.type")
	taskNameKey       = attribute.Key("orcher.task.name")
	taskIDKey         = attribute.Key("orcher.task.id")
	taskAttemptKey    = attribute.Key("orcher.task.attempt")
	actorNameKey      = attribute.Key("orcher.actor.name")
	actorKeyKey       = attribute.Key("orcher.actor.key")
	actorOperationKey = attribute.Key("orcher.actor.operation")
	outcomeKey        = attribute.Key("orcher.outcome")
)

// outcome is how an execution ended.
type outcome string

const (
	completed      outcome = "completed"
	failed         outcome = "failed"
	cancelled      outcome = "cancelled"
	restartedFresh outcome = "restarted_fresh"
)

func workflowOutcome(ctx *orcher.WorkflowContext, err error) outcome {
	restart, restarts := errors.AsType[*orcher.RestartFreshCall](err)
	switch {
	case err == nil:
		return completed
	case restarts && restart.Unwrap() == nil:
		return restartedFresh
	case ctx.IsCancelRequested() && errors.Is(err, orcher.ErrWorkflowCanceled):
		return cancelled
	}
	return failed
}

func taskOutcome(ctx orcher.TaskContext, err error) outcome {
	if err != nil && ctx.IsCancelled() {
		return cancelled
	}
	return outcomeOf(err)
}

func outcomeOf(err error) outcome {
	if err != nil {
		return failed
	}
	return completed
}
