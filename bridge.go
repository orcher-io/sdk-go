package orcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/orcher-io/sdk-go/internal/bridge"
	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// Package orchertest runs definitions through these.
func init() {
	bridge.Runner = func(workflows ...any) *runtime.Runner {
		given := make([]*workflowDefinition, len(workflows))
		for i, w := range workflows {
			given[i] = w.(AnyWorkflow).workflowDefinition()
		}
		queries, updates := definitions.handlers()
		return newWorkflowRunner(given, queries, updates, workflowSetup{}, slog.Default())
	}
	bridge.Workflow = func(name string) any {
		workflows, _, _ := definitions.all()
		// The last one, for tests that each define their own.
		for i := len(workflows) - 1; i >= 0; i-- {
			if d := workflows[i]; d.name == name && d.run != nil {
				return &WorkflowDef[any, any]{d}
			}
		}
		return nil
	}
	bridge.Runs = func(workflow any) bool { return workflow.(AnyWorkflow).workflowDefinition().run != nil }
	bridge.CoreFailure = coreFailure
	bridge.RetryPolicy = func(policy any) *kernel.RetryPolicy { return policy.(RetryPolicy).kernel() }
	bridge.Failure = failureOf
	bridge.TaskContext = func(ctx context.Context, assignment *host.TaskAssignment, h bridge.TaskHost) (any, func()) {
		taskCtx := newTaskContext(ctx, assignment, h, slog.Default())
		return taskCtx, func() { taskCtx.attempt.cancel(ErrTaskCanceled) }
	}
	bridge.RunTask = func(task, ctx any, input []byte) ([]byte, error) {
		d := task.(AnyTask).taskDefinition()
		if d.run == nil {
			return nil, runtime.Named("task", d.name, errNoFunction)
		}
		if d.receiver != nil {
			return nil, runtime.Named("task", d.name, fmt.Errorf("it is a method of %v: call the method itself with the context", d.receiver))
		}
		taskCtx := ctx.(TaskContext)
		return runtime.Guarded("task", taskCtx.Logger(), func() ([]byte, error) { return d.run(nil, taskCtx, input, nil) })
	}
	bridge.RunOperation = func(ctx context.Context, actor any, operation *host.ActorOperation, h bridge.ActorHost) *host.ActorResult {
		return newActorsRunner([]*ActorDef{actor.(*ActorDef)}, h, slog.Default()).run(ctx, operation)
	}
}

var errNoFunction = errors.New("it has no function here: another program runs it")
