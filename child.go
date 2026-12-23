package orcher

import (
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// OrphanPolicy says what happens to a child workflow that still runs when its
// parent ends.
type OrphanPolicy int

const (
	// OrphanTerminate ends the child at once, with no chance to clean up.
	OrphanTerminate OrphanPolicy = iota + 1
	// OrphanCancel asks the child to cancel, so that it can clean up. It is
	// the default.
	OrphanCancel
	// OrphanAbandon leaves the child running.
	OrphanAbandon
)

// childCall is a call of a child workflow with its options, shared by those
// that wait for its result and those that do not.
type childCall struct {
	call    *runtime.Call
	command *kernel.StartChild
	name    string
	err     error
	// invalid says the call was never made, for the reason err gives.
	invalid bool
}

func newChildCall[I, O any](r *runtime.Run, workflow *WorkflowDef[I, O], input I) *childCall {
	name := workflow.definition.name
	c := &childCall{name: name}
	if c.err = r.Usable(); c.err != nil {
		return c
	}
	c.command = &kernel.StartChild{
		WorkflowType: name,
		TaskQueue:    r.Ref().GetTaskQueue(),
		OrphanPolicy: kernel.OrphanPolicy_ORPHAN_POLICY_CANCEL,
	}
	c.call = r.Issue(runtime.StepChild, name, func(satisfied bool) *kernel.Command {
		if c.invalid {
			return nil
		}
		c.command.WorkflowId = c.call.ID()
		what := c.command
		if satisfied {
			what = &kernel.StartChild{WorkflowId: c.call.ID(), WorkflowType: name}
		}
		return &kernel.Command{What: &kernel.Command_StartChild{StartChild: what}}
	})
	if !c.call.Answered() {
		// Now, since the workflow may change what input points to.
		data, err := runtime.Encode(input)
		if err != nil {
			c.err, c.invalid = runtime.Named("the input of workflow", name, err), true
			return c
		}
		c.command.Input = []*kernel.Payload{runtime.Payload(data)}
	}
	return c
}

// option changes the call, unless it is too late to.
func (c *childCall) option(name string, change func(*kernel.StartChild) error) {
	switch {
	case c.err != nil:
	case c.call.Sealed():
		c.err = fmt.Errorf("orcher: child workflow %q: %s was set after the child was started; chain options onto the call", c.name, name)
	default:
		if err := change(c.command); err != nil {
			c.err, c.invalid = runtime.Named("child workflow", c.name, err), true
		}
	}
}

func (c *childCall) workflowID(id string) {
	c.option("WorkflowID", func(*kernel.StartChild) error {
		if id == "" {
			return errors.New("the workflow id is empty")
		}
		c.call.SetID(id)
		return nil
	})
}

func (c *childCall) taskQueue(queue string) {
	c.option("TaskQueue", func(child *kernel.StartChild) error {
		if queue == "" {
			return errors.New("the task queue is empty")
		}
		child.TaskQueue = queue
		return nil
	})
}

func (c *childCall) executionTimeout(d time.Duration) {
	c.option("ExecutionTimeout", func(child *kernel.StartChild) error {
		return durationOption(d, func(d *durationpb.Duration) { child.ExecutionTimeout = d })
	})
}

func (c *childCall) orphanPolicy(policy OrphanPolicy) {
	c.option("OrphanPolicy", func(child *kernel.StartChild) error {
		if policy < OrphanTerminate || policy > OrphanAbandon {
			return fmt.Errorf("there is no OrphanPolicy %d", policy)
		}
		child.OrphanPolicy = kernel.OrphanPolicy(policy)
		return nil
	})
}

func (c *childCall) retryPolicy(policy RetryPolicy) {
	c.option("RetryPolicy", func(child *kernel.StartChild) error {
		child.RetryPolicy = policy.kernel()
		return nil
	})
}

// childResult waits for the child to end.
func childResult[O any](c *childCall) (O, error) {
	var zero O
	if c.err != nil {
		return zero, c.err
	}
	if err := c.call.Wait(); err != nil {
		return zero, err
	}
	how := c.call.Outcome()
	failed := &ChildWorkflowFailedError{
		WorkflowType: c.name,
		WorkflowID:   c.call.ID(),
		Reason:       how.GetFailure().GetMessage(),
		Code:         failureCode(how.GetFailure().GetCode(), how.GetEnd()),
	}
	switch how.GetEnd() {
	case kernel.End_END_CANCELLED:
		failed.Reason = "it was cancelled"
	case kernel.End_END_TIMED_OUT:
		failed.Reason = "it timed out"
	case kernel.End_END_TERMINATED:
		if failed.Reason == "" {
			failed.Reason = "it was terminated"
		} else {
			failed.Reason = "it was terminated: " + failed.Reason
		}
	case kernel.End_END_FAILED:
	default:
		if how.GetFailure() != nil {
			break
		}
		result, err := runtime.Decode[O](how.GetValue().GetData())
		if err != nil {
			return zero, runtime.Named("the result of workflow", c.name, err)
		}
		return result, nil
	}
	return zero, failed
}

// ChildWorkflowCall is a child workflow that the workflow called for its
// result. Options are chained on it, and Get waits for the result:
//
//	receipt, err := ctx.ExecuteChildWorkflow(Billing, order).TaskQueue("billing").Get()
//
// Children called before either Get run at the same time.
type ChildWorkflowCall[O any] struct{ child *childCall }

// ExecuteChildWorkflow runs a workflow as a child of this one. Its worker may
// be another program: only its name, input and result are used here.
func (c *WorkflowContext) ExecuteChildWorkflow[I, O any](workflow *WorkflowDef[I, O], input I) *ChildWorkflowCall[O] {
	return &ChildWorkflowCall[O]{newChildCall(c.run, workflow, input)}
}

// WorkflowID names the child. By default it gets an id of its own, the same on
// every replay.
func (c *ChildWorkflowCall[O]) WorkflowID(id string) *ChildWorkflowCall[O] {
	c.child.workflowID(id)
	return c
}

// TaskQueue is the queue the child runs on. The default is the parent's.
func (c *ChildWorkflowCall[O]) TaskQueue(queue string) *ChildWorkflowCall[O] {
	c.child.taskQueue(queue)
	return c
}

// ExecutionTimeout is how long the child may take in all.
func (c *ChildWorkflowCall[O]) ExecutionTimeout(d time.Duration) *ChildWorkflowCall[O] {
	c.child.executionTimeout(d)
	return c
}

// OrphanPolicy says what happens to the child when the parent ends first.
func (c *ChildWorkflowCall[O]) OrphanPolicy(policy OrphanPolicy) *ChildWorkflowCall[O] {
	c.child.orphanPolicy(policy)
	return c
}

// RetryPolicy runs the child again when it fails. By default it is not
// retried.
func (c *ChildWorkflowCall[O]) RetryPolicy(policy RetryPolicy) *ChildWorkflowCall[O] {
	c.child.retryPolicy(policy)
	return c
}

// Get waits for the child's result. A child that ended without one returns a
// ChildWorkflowFailedError.
func (c *ChildWorkflowCall[O]) Get() (O, error) { return childResult[O](c.child) }

// ChildWorkflowStart is a child workflow that the workflow started without
// waiting for it. Options are chained on it, and Get returns its handle.
type ChildWorkflowStart[O any] struct{ child *childCall }

// StartChildWorkflow starts a workflow as a child of this one, to work with
// while it runs:
//
//	child, err := ctx.StartChildWorkflow(Billing, order).WorkflowID("bill-7").Get()
//	err = child.SendEvent("approved", true)
//	receipt, err := child.Result()
func (c *WorkflowContext) StartChildWorkflow[I, O any](workflow *WorkflowDef[I, O], input I) *ChildWorkflowStart[O] {
	child := newChildCall(c.run, workflow, input)
	if child.call != nil {
		child.call.Keep()
	}
	return &ChildWorkflowStart[O]{child}
}

// WorkflowID names the child. By default it gets an id of its own, the same on
// every replay.
func (c *ChildWorkflowStart[O]) WorkflowID(id string) *ChildWorkflowStart[O] {
	c.child.workflowID(id)
	return c
}

// TaskQueue is the queue the child runs on. The default is the parent's.
func (c *ChildWorkflowStart[O]) TaskQueue(queue string) *ChildWorkflowStart[O] {
	c.child.taskQueue(queue)
	return c
}

// ExecutionTimeout is how long the child may take in all.
func (c *ChildWorkflowStart[O]) ExecutionTimeout(d time.Duration) *ChildWorkflowStart[O] {
	c.child.executionTimeout(d)
	return c
}

// OrphanPolicy says what happens to the child when the parent ends first.
func (c *ChildWorkflowStart[O]) OrphanPolicy(policy OrphanPolicy) *ChildWorkflowStart[O] {
	c.child.orphanPolicy(policy)
	return c
}

// RetryPolicy runs the child again when it fails. By default it is not
// retried.
func (c *ChildWorkflowStart[O]) RetryPolicy(policy RetryPolicy) *ChildWorkflowStart[O] {
	c.child.retryPolicy(policy)
	return c
}

// Get returns the child's handle. It does not wait for the child, and fails
// only when the call cannot be made.
func (c *ChildWorkflowStart[O]) Get() (*ChildWorkflowHandle[O], error) {
	if c.child.err != nil {
		return nil, c.child.err
	}
	// The handle names the child, so its id no longer changes.
	c.child.call.Seal()
	return &ChildWorkflowHandle[O]{c.child}, nil
}

// ChildWorkflowHandle works with a child workflow that returns an O.
type ChildWorkflowHandle[O any] struct{ child *childCall }

// WorkflowID is the child's workflow id.
func (h *ChildWorkflowHandle[O]) WorkflowID() string { return h.child.call.ID() }

// RunID is the child's run id, or empty until the workflow has waited for
// something after starting it.
func (h *ChildWorkflowHandle[O]) RunID() string {
	return h.child.call.Run().ChildRunID(h.child.call.ID())
}

// WorkflowType is the name the child's workflow is defined under.
func (h *ChildWorkflowHandle[O]) WorkflowType() string { return h.child.name }

// Result waits for the child to end and returns its result. A child that ended
// without one returns a ChildWorkflowFailedError.
func (h *ChildWorkflowHandle[O]) Result() (O, error) { return childResult[O](h.child) }

// SendEvent sends the child an event, which it takes with
// WorkflowContext.WaitForEvent.
func (h *ChildWorkflowHandle[O]) SendEvent(eventName string, value any) error {
	data, err := runtime.Encode(value)
	if err != nil {
		return runtime.Named("the event", eventName, err)
	}
	id := h.WorkflowID()
	return h.once("send_event:"+id+":"+eventName, &kernel.Command{What: &kernel.Command_SendEvent{SendEvent: &kernel.SendEvent{
		WorkflowId: id,
		Name:       eventName,
		Payload:    runtime.Payload(data),
	}}})
}

// Cancel asks the child to cancel. It has no effect on a child that has ended.
func (h *ChildWorkflowHandle[O]) Cancel() error {
	id := h.WorkflowID()
	return h.once("cancel_child:"+id, &kernel.Command{What: &kernel.Command_CancelChild{CancelChild: &kernel.CancelChild{StepId: id}}})
}

// once has the engine do what history could not say was done: a recorded value
// says it, so that a replay does not ask again.
func (h *ChildWorkflowHandle[O]) once(stepName string, command *kernel.Command) error {
	r := h.child.call.Run()
	if err := r.Usable(); err != nil {
		return err
	}
	r.RecordValue(stepName, command, func() ([]byte, error) { return []byte("null"), nil })
	return nil
}
