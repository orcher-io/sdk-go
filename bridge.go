package orcher

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/orcher-io/sdk-go/internal/bridge"
	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// Package orchertest runs definitions through these.
func init() {
	bridge.Answer = func(workflow any, a *kernel.RunActivation) (*kernel.RunActivationResult, map[string][]byte) {
		var state map[string][]byte
		runner := newWorkflowRunner([]*workflowDefinition{workflow.(AnyWorkflow).workflowDefinition()}, slog.Default()).
			handlers(definitions.handlers())
		runner.observe = func(r *run) { state = r.state }
		return runner.answer(a), state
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
	bridge.RetryPolicy = func(policy any) *kernel.RetryPolicy { return policy.(RetryPolicy).kernel() }
	bridge.Failure = failureOf
	bridge.Encode = encode
	bridge.TaskContext = func(ctx context.Context, assignment *host.TaskAssignment, h bridge.TaskHost) (any, func()) {
		taskCtx := newTaskContext(ctx, assignment, h, slog.Default())
		return taskCtx, func() { taskCtx.attempt.cancel(ErrTaskCanceled) }
	}
	bridge.RunTask = func(task, ctx any, input []byte) ([]byte, error) {
		d := task.(AnyTask).taskDefinition()
		if d.run == nil {
			return nil, named("task", d.name, errNoFunction)
		}
		if d.receiver != nil {
			return nil, named("task", d.name, fmt.Errorf("it is a method of %v: call the method itself with the context", d.receiver))
		}
		taskCtx := ctx.(TaskContext)
		return guarded("task", taskCtx.Logger(), func() ([]byte, error) { return d.run(nil, taskCtx, input, nil) })
	}
	bridge.RunOperation = func(ctx context.Context, actor any, operation *host.ActorOperation, h bridge.ActorHost) *host.ActorResult {
		return newActorsRunner([]*ActorDef{actor.(*ActorDef)}, h, slog.Default()).run(ctx, operation)
	}
}
