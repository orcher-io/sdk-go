// Package orchertest tests workflows, tasks and actors in memory, without an
// engine.
//
//	func TestConfirmOrder(t *testing.T) {
//		env := orchertest.NewTestWorkflowEnvironment()
//		env.MockTask(SendConfirmation).Returns("sent")
//
//		receipt, err := env.ExecuteWorkflow(ConfirmOrder, Order{ID: "1"})
//		if err != nil || receipt != "sent" {
//			t.Errorf("got %q, %v", receipt, err)
//		}
//	}
//
// The environment keeps a clock of its own, so a workflow that sleeps for a
// week takes no time to test. Workflow code runs again from its start at every
// step, as it may on a worker, so code that is not deterministic fails its
// test.
package orchertest

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	orcher "github.com/orcher-io/sdk-go"
	"github.com/orcher-io/sdk-go/internal/bridge"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// TestWorkflowEnvironment runs workflows in memory. Tasks do not run: each one
// that a workflow calls is given an answer with MockTask. It is for use by one
// goroutine.
type TestWorkflowEnvironment struct {
	now   time.Time
	mocks map[string]*mock
	// runs is the latest run of each workflow id.
	runs    map[string]*testRun
	started int
	// ready is the runs with something new for their code.
	ready []*testRun
	// due is what happens later, soonest first.
	due     []*timer
	working bool
	steps   int
}

// NewTestWorkflowEnvironment makes an environment whose clock starts now.
func NewTestWorkflowEnvironment() *TestWorkflowEnvironment {
	return &TestWorkflowEnvironment{
		now:   time.Now().UTC(),
		mocks: make(map[string]*mock),
		runs:  make(map[string]*testRun),
	}
}

// timer is something that happens at a time of the environment's clock.
type timer struct {
	at      time.Time
	do      func()
	stopped bool
}

func (e *TestWorkflowEnvironment) after(d time.Duration, do func()) *timer {
	t := &timer{at: e.now.Add(max(d, 0)), do: do}
	// After those due at the same time.
	i := slices.IndexFunc(e.due, func(other *timer) bool { return other.at.After(t.at) })
	if i < 0 {
		i = len(e.due)
	}
	e.due = slices.Insert(e.due, i, t)
	return t
}

// next is the timer due first, or nil.
func (e *TestWorkflowEnvironment) next() *timer {
	for len(e.due) > 0 && e.due[0].stopped {
		e.due = e.due[1:]
	}
	if len(e.due) == 0 {
		return nil
	}
	return e.due[0]
}

// CurrentTime is the time on the environment's clock.
func (e *TestWorkflowEnvironment) CurrentTime() time.Time { return e.now }

// SetCurrentTime sets the clock, for a workflow that reads the time. Set it
// before anything starts: it wakes nothing.
func (e *TestWorkflowEnvironment) SetCurrentTime(now time.Time) { e.now = now }

// AdvanceTime moves the clock on by d and runs what comes due.
func (e *TestWorkflowEnvironment) AdvanceTime(d time.Duration) {
	until := e.now.Add(d)
	e.work()
	for t := e.next(); t != nil && !t.at.After(until); t = e.next() {
		e.fire(t)
	}
	if e.now.Before(until) {
		e.now = until
	}
}

func (e *TestWorkflowEnvironment) fire(t *timer) {
	e.due = e.due[1:]
	if e.now.Before(t.at) {
		e.now = t.at
	}
	t.do()
	e.work()
}

// maxSteps is how many times one call runs workflow code before it is taken to
// go on forever.
const maxSteps = 10_000

// work runs workflow code until all of it waits, and whatever is due now.
func (e *TestWorkflowEnvironment) work() {
	if e.working {
		return // a mock's function called this; the work under way goes on
	}
	e.working = true
	defer func() { e.working = false }()
	for {
		if len(e.ready) > 0 {
			r := e.ready[0]
			e.ready = e.ready[1:]
			r.ready = false
			if e.steps++; e.steps > maxSteps {
				r.end(ended{err: fmt.Errorf("orchertest: workflow %q ran %d times and goes on; it may restart or wait for ever", r.name, maxSteps)})
				e.ready = nil
				return
			}
			r.activate(nil)
			continue
		}
		t := e.next()
		if t == nil || t.at.After(e.now) {
			return
		}
		e.due = e.due[1:]
		t.do()
	}
}

// ExecuteWorkflow runs a workflow to its end and returns its result, moving the
// clock on whenever everything waits for it.
func (e *TestWorkflowEnvironment) ExecuteWorkflow[I, O any](workflow *orcher.WorkflowDef[I, O], input I) (O, error) {
	handle, err := e.StartWorkflow(workflow, input, orcher.StartWorkflowOptions{})
	if err != nil {
		var zero O
		return zero, err
	}
	return handle.Result()
}

// StartWorkflow starts a workflow and runs it until it waits. The clock does
// not move, so the test can send events, ask queries or move the clock itself
// before it asks for the result. CronSchedule is ignored. An id that the test
// has used is refused unless WorkflowIDReusePolicy allows it, as by an engine.
func (e *TestWorkflowEnvironment) StartWorkflow[I, O any](workflow *orcher.WorkflowDef[I, O], input I, options orcher.StartWorkflowOptions) (*TestWorkflowHandle[O], error) {
	if !bridge.Runs(workflow) {
		return nil, fmt.Errorf("orchertest: workflow %q has no function here: another program runs it", workflow.Name())
	}
	data, err := runtime.Encode(input)
	if err != nil {
		return nil, fmt.Errorf("orchertest: the input of workflow %q: %w", workflow.Name(), err)
	}
	if options.WorkflowID == "" {
		options.WorkflowID = fmt.Sprintf("test-workflow-%d", e.started+1)
	}
	if options.TaskQueue == "" {
		options.TaskQueue = "test"
	}
	if earlier := e.runs[options.WorkflowID]; earlier != nil {
		if problem := refusal(earlier, options.WorkflowIDReusePolicy); problem != "" {
			return nil, &orcher.WorkflowError{
				Code:       orcher.CodeWorkflowAlreadyExists,
				Message:    problem,
				WorkflowID: options.WorkflowID,
				RunID:      earlier.runID,
			}
		}
		if earlier.ended == nil {
			earlier.terminate("a start with TerminateIfRunning took its id")
		}
	}
	e.steps = 0
	var policy *kernel.RetryPolicy
	if options.RetryPolicy != nil {
		policy = bridge.RetryPolicy(*options.RetryPolicy)
	}
	chain := &chain{timeout: options.WorkflowExecutionTimeout, runTimeout: options.WorkflowRunTimeout, policy: policy}
	e.start(&testRun{
		chain:      chain,
		definition: workflow,
		name:       workflow.Name(),
		workflowID: options.WorkflowID,
		queue:      options.TaskQueue,
		input:      data,
	}, 0)
	e.work()
	return &TestWorkflowHandle[O]{env: e, workflowID: options.WorkflowID}, nil
}

// refusal says why a start may not take the id of an earlier run, or nothing
// if it may.
func refusal(earlier *testRun, policy orcher.WorkflowIDReusePolicy) string {
	switch {
	case policy == orcher.TerminateIfRunning:
		return ""
	case earlier.ended == nil:
		return "a workflow with this id is running"
	case policy == orcher.AllowDuplicate,
		policy == orcher.AllowDuplicateFailedOnly && earlier.ended.status() != orcher.StatusCompleted:
		return ""
	default:
		return "a workflow with this id has already run, and the start's WorkflowIDReusePolicy does not allow running it again"
	}
}

// TestWorkflowHandle works with a workflow in a test environment.
type TestWorkflowHandle[O any] struct {
	env        *TestWorkflowEnvironment
	workflowID string
}

func (h *TestWorkflowHandle[O]) run() *testRun { return h.env.runs[h.workflowID] }

// WorkflowID is the workflow's id.
func (h *TestWorkflowHandle[O]) WorkflowID() string { return h.workflowID }

// Result runs the workflow to its end, moving the clock on whenever everything
// waits for it, and returns its result. A workflow that ended without one
// returns an orcher.WorkflowError. One that waits for something that will never
// come returns an error that says what.
func (h *TestWorkflowHandle[O]) Result() (O, error) {
	var zero O
	h.env.steps = 0
	h.env.work()
	for {
		r := h.run()
		if r.ended != nil {
			break
		}
		t := h.env.next()
		if t == nil {
			return zero, r.stuck()
		}
		h.env.fire(t)
	}
	r := h.run()
	if r.ended.err != nil {
		return zero, r.ended.err
	}
	return decode[O](r.ended.result, "the result of workflow "+r.name)
}

func decode[T any](data []byte, what string) (value T, err error) {
	if len(data) == 0 {
		return value, nil
	}
	if err = json.Unmarshal(data, &value); err != nil {
		err = fmt.Errorf("orchertest: %s: %w", what, err)
	}
	return value, err
}

// Status is where the workflow is now.
func (h *TestWorkflowHandle[O]) Status() orcher.WorkflowStatus {
	r := h.run()
	if r.ended == nil {
		return orcher.StatusRunning
	}
	return r.ended.status()
}

// SendEvent sends the workflow an event and runs it until it waits again.
func (h *TestWorkflowHandle[O]) SendEvent(eventName string, value any) error {
	data, err := runtime.Encode(value)
	if err != nil {
		return fmt.Errorf("orchertest: the event %q: %w", eventName, err)
	}
	if h.run().ended != nil {
		return h.over("an event")
	}
	h.env.sendEvent(h.workflowID, eventName, payload(data))
	h.env.work()
	return nil
}

func (h *TestWorkflowHandle[O]) over(what string) error {
	return fmt.Errorf("orchertest: workflow %q has ended, so it does not take %s", h.workflowID, what)
}

// Query asks the workflow a question.
func (h *TestWorkflowHandle[O]) Query[A, R any](query *orcher.QueryDef[A, R], args A) (R, error) {
	var zero R
	data, err := runtime.Encode(args)
	if err != nil {
		return zero, fmt.Errorf("orchertest: the argument of query %q: %w", query.Name(), err)
	}
	h.env.work()
	answer := h.run().ask(&kernel.QueryAsked{QueryId: "query", Name: query.Name(), Args: []*kernel.Payload{payload(data)}})
	if answer == nil {
		return zero, fmt.Errorf("orchertest: workflow %q failed, so it answers no query", h.workflowID)
	}
	if failure := answer.GetFailure(); failure != nil {
		return zero, errors.New(failure.GetMessage())
	}
	return decode[R](answer.GetValue().GetData(), "the answer of query "+query.Name())
}

// Update asks the workflow to change its state, and returns what its handler
// returned.
func (h *TestWorkflowHandle[O]) Update[A, R any](update *orcher.UpdateDef[A, R], args A) (R, error) {
	var zero R
	data, err := runtime.Encode(args)
	if err != nil {
		return zero, fmt.Errorf("orchertest: the argument of update %q: %w", update.Name(), err)
	}
	h.env.work()
	if h.run().ended != nil {
		return zero, h.over("an update")
	}
	if h.run().asleep {
		return zero, fmt.Errorf("orchertest: workflow %q waits to be retried, so nothing answers an update; move the clock on first", h.workflowID)
	}
	answer := h.run().update(&kernel.UpdateArrived{UpdateId: "update", Name: update.Name(), Args: []*kernel.Payload{payload(data)}})
	h.env.work()
	for _, failure := range []*kernel.Failure{answer.GetRejected(), answer.GetFailed()} {
		if failure != nil {
			return zero, errors.New(failure.GetMessage())
		}
	}
	if answer == nil {
		return zero, fmt.Errorf("orchertest: workflow %q failed before it answered the update", h.workflowID)
	}
	return decode[R](answer.GetValue().GetData(), "the answer of update "+update.Name())
}

// GetState reads what the workflow keeps under key with SetState.
func (h *TestWorkflowHandle[O]) GetState[T any](key string) (value T, found bool, err error) {
	h.env.work()
	data, found := h.run().state[key]
	value, err = decode[T](data, "the state "+key)
	return value, found, err
}

// Cancel asks the workflow to cancel and runs it until it waits again.
func (h *TestWorkflowHandle[O]) Cancel() {
	h.run().cancel()
	h.env.work()
}

// Terminate ends the workflow at once.
func (h *TestWorkflowHandle[O]) Terminate(reason string) {
	if r := h.run(); r.ended == nil {
		r.terminate(reason)
	}
	h.env.work()
}
