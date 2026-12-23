package orcher

import (
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// RestartFreshCall is a restart of the workflow, which happens when the
// workflow returns it as its error. Options are chained on it.
type RestartFreshCall struct {
	command *kernel.RestartFresh
	err     error
}

// Error says what the call is, for a program that takes it for a failure.
func (c *RestartFreshCall) Error() string {
	if c.err != nil {
		return c.err.Error()
	}
	return "the workflow restarts with a fresh history"
}

// RestartFresh ends this run and starts the workflow again with input and an
// empty history, under the same workflow id. A workflow that goes on for long
// does it from time to time, since a run gets slower to replay as its history
// grows. The workflow returns it:
//
//	return Report{}, ctx.RestartFresh(next)
func (c *WorkflowContext) RestartFresh(input any) *RestartFreshCall {
	call := &RestartFreshCall{command: &kernel.RestartFresh{}}
	data, err := encode(input)
	if err != nil {
		call.err = NewNonRetryableError("InvalidInput", fmt.Sprintf("orcher: the input to restart workflow %q with: %v", c.WorkflowType(), err))
	}
	call.command.Input = []*kernel.Payload{payloadOf(data)}
	return call
}

func (c *RestartFreshCall) option(err error) *RestartFreshCall {
	if c.err == nil && err != nil {
		c.err = fmt.Errorf("orcher: RestartFresh: %w", err)
	}
	return c
}

// WorkflowType starts a workflow of another name in this one's place, such as
// a new version of it. The default is this one.
func (c *RestartFreshCall) WorkflowType(name string) *RestartFreshCall {
	if name == "" {
		return c.option(errors.New("the workflow type is empty"))
	}
	c.command.WorkflowType = name
	return c
}

// TaskQueue is the queue the new run goes to. The default is this run's.
func (c *RestartFreshCall) TaskQueue(queue string) *RestartFreshCall {
	if queue == "" {
		return c.option(errors.New("the task queue is empty"))
	}
	c.command.TaskQueue = queue
	return c
}

// Timeout is how long the new run may take in all.
func (c *RestartFreshCall) Timeout(d time.Duration) *RestartFreshCall {
	return c.option(durationOption(d, func(d *durationpb.Duration) { c.command.ExecutionTimeout = d }))
}

// RetryPolicy says how the new run is retried. The default is this run's
// policy.
func (c *RestartFreshCall) RetryPolicy(policy RetryPolicy) *RestartFreshCall {
	c.command.RetryPolicy = policy.kernel()
	return c
}

// Patched says whether the run takes the new side of a change to the
// workflow's code, so that runs started before the change finish as they
// began:
//
//	if ctx.Patched("fraud-check") {
//		...the new code
//	} else {
//		...the code as it was
//	}
//
// It is false for a run whose history already went past this point without the
// change, and true for every other. patchID is unique within the workflow.
// Once no run from before the change is left, the old side can go.
//
// It panics when patchID is empty, or where the context cannot be used.
func (c *WorkflowContext) Patched(patchID string) bool {
	r := c.run
	if err := r.usable(); err != nil {
		panic(err)
	}
	if patchID == "" {
		panic("orcher: Patched needs a patch id")
	}
	if first, asked := r.answers[patchID]; asked {
		return first
	}
	taken := r.patches[patchID]
	if !taken {
		taken = true
		for id := range r.recorded {
			taken = taken && r.named[id]
		}
	}
	r.answers[patchID] = taken
	// It takes no number, so adding or removing one renames no step.
	r.issued = append(r.issued, &call{run: r, sequence: r.sequence, kept: true, what: func(bool) *kernel.Command {
		return &kernel.Command{What: &kernel.Command_Patch{Patch: &kernel.Patch{PatchId: patchID, Taken: taken}}}
	}})
	return taken
}
