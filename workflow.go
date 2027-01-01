package orcher

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// defaultTaskTimeout is how long one attempt of a task may run when neither
// the task nor the call says.
const defaultTaskTimeout = 5 * time.Minute

// WorkflowDef is a workflow taking an I and returning an O.
type WorkflowDef[I, O any] struct{ definition *workflowDefinition }

// Workflow defines a workflow and registers it, so that a worker in this
// program runs it. name is what the engine knows it by: runs already started
// need it to stay the same.
//
//	var ConfirmOrder = orcher.Workflow("confirm-order",
//		func(ctx *orcher.WorkflowContext, order Order) (string, error) {
//			return ctx.ExecuteTask(SendConfirmation, order).Get()
//		})
//
// The function is run again from its start to rebuild its state, so it must
// do the same each time: anything that reads or changes the outside world
// belongs in a task or in WorkflowContext.Execute, and time, random values
// and concurrency come from the context.
//
// With a nil function the workflow is one that another program runs, in Go or
// not, which this one starts or has as a child.
func Workflow[I, O any](name string, f func(*WorkflowContext, I) (O, error)) *WorkflowDef[I, O] {
	d := &workflowDefinition{name: name, site: runtime.CallSite()}
	if f != nil {
		d.run = func(ctx *WorkflowContext, input []byte, within []around[*WorkflowContext]) ([]byte, error) {
			return invoke("workflow", name, ctx, input, within, f)
		}
	}
	definitions.addWorkflow(d)
	return &WorkflowDef[I, O]{d}
}

// Name is the name the engine knows the workflow by.
func (w *WorkflowDef[I, O]) Name() string { return w.definition.name }

func (w *WorkflowDef[I, O]) workflowDefinition() *workflowDefinition { return w.definition }

// AnyWorkflow is a WorkflowDef of any types.
type AnyWorkflow interface {
	Name() string
	workflowDefinition() *workflowDefinition
}

// workflowDefinition is a workflow without its types.
type workflowDefinition struct {
	name string
	// site is the file and line of the definition, for messages.
	site string
	// run is nil when the definition was given no function.
	run func(ctx *WorkflowContext, input []byte, within []around[*WorkflowContext]) ([]byte, error)
}

// workflowSetup is what a worker's workflows share.
type workflowSetup struct {
	within []around[*WorkflowContext]
	// pluginTasks is the tasks that plugins gave the worker, by name, whose
	// options take the place of those of their definitions.
	pluginTasks map[string]*taskDefinition
	log         *slog.Logger
}

// newWorkflowRunner is what runs these workflows and answers these queries and
// updates of them.
func newWorkflowRunner(workflows []*workflowDefinition, queries, updates []*handlerDefinition, setup workflowSetup, log *slog.Logger) *runtime.Runner {
	setup.log = log
	contextOf := func(r *runtime.Run) *WorkflowContext { return &WorkflowContext{run: r, worker: &setup} }
	code := make(map[string]runtime.Workflow, len(workflows))
	for _, d := range workflows {
		code[d.name] = func(r *runtime.Run, input []byte) ([]byte, error) {
			result, err := d.run(contextOf(r), input, setup.within)
			if restart, ok := errors.AsType[*RestartFreshCall](err); ok {
				err = &runtime.Restart{Command: restart.command, Err: restart.err}
			}
			return result, err
		}
	}
	handlers := func(definitions []*handlerDefinition) map[string]runtime.Handler {
		all := make(map[string]runtime.Handler, len(definitions))
		for _, d := range definitions {
			if d.run != nil {
				all[d.name] = func(r *runtime.Run, args []byte) ([]byte, error) { return d.run(contextOf(r), args) }
			}
		}
		return all
	}
	runner := runtime.NewRunner(code, failureOf, log)
	runner.Queries, runner.Updates = handlers(queries), handlers(updates)
	return runner
}

// WorkflowContext is what a workflow does everything durable through.
//
// It is not a context.Context: a deadline or a cancelled context ends at a
// moment that a replay could not repeat. It belongs to the workflow's own
// goroutine and those started with Go.
type WorkflowContext struct {
	run    *runtime.Run
	worker *workflowSetup
}

// WorkflowID is the workflow's id, the same for every run of it.
func (c *WorkflowContext) WorkflowID() string { return c.run.Ref().GetWorkflowId() }

// RunID is this run's id.
func (c *WorkflowContext) RunID() string { return c.run.Ref().GetRunId() }

// WorkflowType is the name the workflow is defined under.
func (c *WorkflowContext) WorkflowType() string { return c.run.Ref().GetWorkflowType() }

// TaskQueue is the queue the workflow runs on.
func (c *WorkflowContext) TaskQueue() string { return c.run.Ref().GetTaskQueue() }

// Namespace is the namespace the workflow runs in.
func (c *WorkflowContext) Namespace() string { return c.run.Ref().GetNamespace() }

// Attempt is which attempt of the workflow this is, from 1.
func (c *WorkflowContext) Attempt() int { return c.run.Attempt() }

// IsReplaying says whether the code is repeating what an earlier activation of
// the run already did. It is for not logging or counting twice. An effect must
// not depend on it: that belongs in a task or in Execute, which run once
// however often the code is replayed.
func (c *WorkflowContext) IsReplaying() bool { return c.run.Replaying() }

// IsCancelRequested says whether the workflow has learned that it was asked
// to cancel: a wait returned ErrWorkflowCanceled.
func (c *WorkflowContext) IsCancelRequested() bool { return c.run.CancelDelivered() }

// TaskCall is a task that the workflow called. Options are chained on it, and
// Get waits for its result:
//
//	receipt, err := ctx.ExecuteTask(Charge, order).Priority(5).Get()
//
// Tasks called before either Get run at the same time. The options are fixed
// once the workflow next waits, or runs a function with Execute.
type TaskCall[O any] struct {
	call *runtime.Call
	task *kernel.RunTask
	name string
	err  error
	// invalid says the call was never made, for the reason err gives.
	invalid bool
}

// ExecuteTask calls a task.
func (c *WorkflowContext) ExecuteTask[I, O any](task *TaskDef[I, O], input I) *TaskCall[O] {
	d := task.definition
	t := &TaskCall[O]{name: d.name}
	if t.err = c.run.Usable(); t.err != nil {
		return t
	}
	if given := c.worker.pluginTasks[d.name]; given != nil {
		d = given
	}
	t.task = &kernel.RunTask{
		TaskType:         d.name,
		TaskQueue:        c.TaskQueue(),
		AttemptTimeout:   durationpb.New(defaultTaskTimeout),
		HeartbeatTimeout: runtime.OptionalDuration(d.options.heartbeatTimeout),
		Priority:         d.options.priority,
	}
	if d.options.timeout > 0 {
		t.task.AttemptTimeout = durationpb.New(d.options.timeout)
	}
	policy := RetryPolicy{}
	if declared := d.options.retryPolicy; declared != nil {
		policy = *declared
	}
	t.task.RetryPolicy = policy.kernel()
	t.call = c.run.Issue(runtime.StepTask, d.name, func(satisfied bool) *kernel.Command {
		if t.invalid {
			return nil
		}
		what := t.task
		if satisfied {
			what = &kernel.RunTask{TaskType: d.name}
		}
		return &kernel.Command{What: &kernel.Command_RunTask{RunTask: what}}
	})
	if !t.call.Answered() {
		// Now, since the workflow may change what input points to.
		data, err := runtime.Encode(input)
		if err != nil {
			t.err, t.invalid = runtime.Named("the input of task", d.name, err), true
			return t
		}
		t.task.Input = []*kernel.Payload{runtime.Payload(data)}
	}
	return t
}

// option changes the call, unless it is too late to.
func (t *TaskCall[O]) option(name string, change func(*kernel.RunTask) error) *TaskCall[O] {
	if t.err != nil {
		return t
	}
	if t.call.Sealed() {
		t.err = fmt.Errorf("orcher: task %q: %s was set after the task was sent; chain options onto ExecuteTask", t.name, name)
		return t
	}
	if err := change(t.task); err != nil {
		t.err, t.invalid = runtime.Named("task", t.name, err), true
	}
	return t
}

func durationOption(d time.Duration, set func(*durationpb.Duration)) error {
	if d <= 0 {
		return fmt.Errorf("a timeout must be above zero, got %v", d)
	}
	set(durationpb.New(d))
	return nil
}

// RateLimit counts the task against the provider rate limit named key, such as
// "openai/gpt-4o". cost is how many tokens the task is expected to use, or 0
// when that is not known; the task reports what it did use with
// TaskContext.RecordRateLimitUse.
func (t *TaskCall[O]) RateLimit(key string, cost uint64) *TaskCall[O] {
	return t.option("RateLimit", func(task *kernel.RunTask) error {
		if key == "" {
			return errors.New("a rate limit needs a key")
		}
		task.RateLimit = &kernel.RateLimit{Key: key, Cost: cost}
		return nil
	})
}

// Priority runs the task before waiting tasks of a lower priority.
func (t *TaskCall[O]) Priority(priority uint32) *TaskCall[O] {
	return t.option("Priority", func(task *kernel.RunTask) error {
		task.Priority = priority
		return nil
	})
}

// Timeout is how long one attempt may run.
func (t *TaskCall[O]) Timeout(d time.Duration) *TaskCall[O] {
	return t.option("Timeout", func(task *kernel.RunTask) error {
		return durationOption(d, func(d *durationpb.Duration) { task.AttemptTimeout = d })
	})
}

// HeartbeatTimeout is how long an attempt may go without a heartbeat from its
// code.
func (t *TaskCall[O]) HeartbeatTimeout(d time.Duration) *TaskCall[O] {
	return t.option("HeartbeatTimeout", func(task *kernel.RunTask) error {
		return durationOption(d, func(d *durationpb.Duration) { task.HeartbeatTimeout = d })
	})
}

// QueueTimeout is how long the task may wait for a worker to start it. By
// default it waits as long as it takes.
func (t *TaskCall[O]) QueueTimeout(d time.Duration) *TaskCall[O] {
	return t.option("QueueTimeout", func(task *kernel.RunTask) error {
		return durationOption(d, func(d *durationpb.Duration) { task.QueueTimeout = d })
	})
}

// RetryPolicy says how the task is retried.
func (t *TaskCall[O]) RetryPolicy(policy RetryPolicy) *TaskCall[O] {
	return t.option("RetryPolicy", func(task *kernel.RunTask) error {
		task.RetryPolicy = policy.kernel()
		return nil
	})
}

// Header sends a value with the task, beside its input.
func (t *TaskCall[O]) Header(name string, value any) *TaskCall[O] {
	return t.option("Header", func(task *kernel.RunTask) error {
		data, err := runtime.Encode(value)
		if err != nil {
			return fmt.Errorf("header %q: %w", name, err)
		}
		if task.Headers == nil {
			task.Headers = make(map[string]*kernel.Payload)
		}
		task.Headers[name] = runtime.Payload(data)
		return nil
	})
}

// Get waits for the task's result. A task that failed for good returns a
// TaskFailedError.
func (t *TaskCall[O]) Get() (O, error) {
	var zero O
	if t.err != nil {
		return zero, t.err
	}
	if err := t.call.Wait(); err != nil {
		return zero, err
	}
	how := t.call.Outcome()
	if failure := how.GetFailure(); failure != nil {
		return zero, &TaskFailedError{
			TaskType:  t.name,
			Attempts:  int(how.GetAttempts()),
			Reason:    failure.GetMessage(),
			ErrorType: failure.GetErrorType(),
			Code:      failureCode(failure.GetCode(), how.GetEnd()),
		}
	}
	result, err := runtime.Decode[O](how.GetValue().GetData())
	if err != nil {
		return zero, runtime.Named("the result of task", t.name, err)
	}
	return result, nil
}

// Sleep waits for d. The engine keeps the time, so the wait outlives this
// worker.
func (c *WorkflowContext) Sleep(d time.Duration) error {
	if err := c.run.Usable(); err != nil {
		return err
	}
	if d < 0 {
		return fmt.Errorf("orcher: Sleep(%v): the duration is negative", d)
	}
	return c.run.Issue(runtime.StepTimer, "timer", func(bool) *kernel.Command {
		return &kernel.Command{What: &kernel.Command_StartTimer{StartTimer: &kernel.StartTimer{Duration: durationpb.New(d)}}}
	}).Wait()
}

// Execute runs f once and records what it returned, so that a replay reads
// the recorded value and does not run f again. It is for a quick call whose
// answer the workflow needs; work that can fail and be retried is a task.
//
// The value is encoded as JSON, and returned as it reads back. A failure is
// recorded too and returned as a StepFailedError.
func (c *WorkflowContext) Execute[O any](stepName string, f func() (O, error)) (O, error) {
	var zero O
	r := c.run
	if err := r.Usable(); err != nil {
		return zero, err
	}
	if stepName == "" {
		return zero, errors.New("orcher: Execute needs a step name")
	}
	how := r.RecordValue(stepName, nil, func() ([]byte, error) {
		value, err := f()
		if err != nil {
			return nil, err
		}
		data, err := runtime.Encode(value)
		if err != nil {
			err = fmt.Errorf("the value cannot be recorded: %w", err)
		}
		return data, err
	})
	if failure := how.GetFailure(); failure != nil {
		return zero, &StepFailedError{StepName: stepName, Reason: failure.GetMessage(), ErrorType: failure.GetErrorType()}
	}
	value, err := runtime.Decode[O](how.GetValue().GetData())
	if err != nil {
		return zero, runtime.Named("the value of step", stepName, err)
	}
	return value, nil
}

// Future is the result of a function started with WorkflowContext.Go.
type Future[T any] struct {
	run   *runtime.Run
	value T
	err   error
	done  bool
}

// Go runs f beside the rest of the workflow, for steps that follow one another
// while others go on. The workflow's goroutines take turns, each running until
// it waits, in an order that a replay repeats. A plain go statement does not,
// and cannot use the context.
//
// The workflow ends when its own function returns, whether or not f has.
func (c *WorkflowContext) Go[T any](f func(*WorkflowContext) (T, error)) *Future[T] {
	future := &Future[T]{run: c.run}
	if err := c.run.Usable(); err != nil {
		future.err, future.done = err, true
		return future
	}
	c.run.Start(func() {
		future.value, future.err = f(c)
		future.done = true
	})
	return future
}

// Get waits for the function to return, and returns what it did.
func (f *Future[T]) Get() (T, error) {
	if !f.done {
		if err := f.run.Usable(); err != nil {
			var zero T
			return zero, err
		}
		f.run.Park(func() bool { return f.done })
	}
	return f.value, f.err
}

// SetState keeps a value under key for the rest of the run. It is rebuilt by
// replay, so it costs no call to the engine.
func (c *WorkflowContext) SetState(key string, value any) error {
	if err := c.run.OnTurn(); err != nil {
		return err
	}
	if c.run.InQuery() {
		return errors.New("orcher: a query cannot change the workflow's state; an update can")
	}
	data, err := runtime.Encode(value)
	if err != nil {
		return runtime.Named("the state", key, err)
	}
	c.run.State()[key] = data
	return nil
}

// GetState is the value SetState kept under key, and whether there is one.
func (c *WorkflowContext) GetState[T any](key string) (value T, found bool, err error) {
	if err := c.run.OnTurn(); err != nil {
		return value, false, err
	}
	data, found := c.run.State()[key]
	if !found {
		return value, false, nil
	}
	if value, err = runtime.Decode[T](data); err != nil {
		return value, true, runtime.Named("the state", key, err)
	}
	return value, true, nil
}

// Time is the workflow's clock.
func (c *WorkflowContext) Time() *WorkflowTime { return &WorkflowTime{c.run} }

// WorkflowTime is a clock that a replay repeats.
type WorkflowTime struct{ run *runtime.Run }

// Now is when the last thing the workflow waited for happened, or when the
// workflow started. It does not move while the code runs.
func (t *WorkflowTime) Now() time.Time { return t.run.Now() }

// StartedAt is when this run of the workflow started. Unlike Now, it never
// moves. A run that RestartFresh began has a start of its own.
func (t *WorkflowTime) StartedAt() time.Time { return t.run.StartedAt() }

// Elapsed is the time from StartedAt to Now, so it is the same at this point of
// the code in every replay:
//
//	if ctx.Time().Elapsed() > 48*time.Hour {
//		return ctx.ExecuteTask(EscalateOrder, order).Get()
//	}
func (t *WorkflowTime) Elapsed() time.Duration { return t.Now().Sub(t.StartedAt()) }

// Random gives random values that a replay repeats.
func (c *WorkflowContext) Random() *WorkflowRandom { return &WorkflowRandom{c.run.Random()} }

// WaitForEvent waits for an event sent to the workflow under eventName, and
// returns what was sent. Each event is taken once, the oldest first, and one
// that came before the wait is taken at once.
func (c *WorkflowContext) WaitForEvent[T any](eventName string) (T, error) {
	value, _, err := waitForEvent[T](c.run, eventName, 0)
	return value, err
}

// WaitForEventWithTimeout is WaitForEvent for at most timeout: arrived is
// false when no event came in that time. An event that comes later is kept for
// the next wait.
func (c *WorkflowContext) WaitForEventWithTimeout[T any](eventName string, timeout time.Duration) (value T, arrived bool, err error) {
	if timeout <= 0 {
		return value, false, fmt.Errorf("orcher: event %q: a timeout must be above zero, got %v", eventName, timeout)
	}
	return waitForEvent[T](c.run, eventName, timeout)
}

func waitForEvent[T any](r *runtime.Run, name string, timeout time.Duration) (value T, arrived bool, err error) {
	if err := r.Usable(); err != nil {
		return value, false, err
	}
	payload, arrived, err := r.WaitForEvent(name, timeout)
	if !arrived {
		return value, false, err
	}
	if value, err = runtime.Decode[T](payload); err != nil {
		return value, true, runtime.Named("the event", name, err)
	}
	return value, true, nil
}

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

// Unwrap is why the workflow cannot restart, which makes the call a failure. It
// is nil when it can.
func (c *RestartFreshCall) Unwrap() error { return c.err }

// RestartFresh ends this run and starts the workflow again with input and an
// empty history, under the same workflow id. A workflow that goes on for long
// does it from time to time, since a run gets slower to replay as its history
// grows. The workflow returns it:
//
//	return Report{}, ctx.RestartFresh(next)
func (c *WorkflowContext) RestartFresh(input any) *RestartFreshCall {
	call := &RestartFreshCall{command: &kernel.RestartFresh{}}
	data, err := runtime.Encode(input)
	if err != nil {
		call.err = NewNonRetryableError("InvalidInput", fmt.Sprintf("orcher: the input to restart workflow %q with: %v", c.WorkflowType(), err))
	}
	call.command.Input = []*kernel.Payload{runtime.Payload(data)}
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
// It needs engine 0.7.12 or later. An older engine refuses the run's progress,
// and the run never finishes.
//
// It panics when patchID is empty, or where the context cannot be used.
func (c *WorkflowContext) Patched(patchID string) bool {
	r := c.run
	if err := r.Usable(); err != nil {
		panic(err)
	}
	if patchID == "" {
		panic("orcher: Patched needs a patch id")
	}
	return r.Patched(patchID)
}

// WorkflowRandom gives a workflow random values that a replay repeats. They
// are the values sdk-core's generator gives for the same run in any language.
type WorkflowRandom struct{ source *runtime.Random }

// UUID is a random (version 4) UUID.
func (r *WorkflowRandom) UUID() string { return r.source.UUID() }

// Random is a number in [0, 1).
func (r *WorkflowRandom) Random() float64 { return float64(r.source.Next()>>11) / (1 << 53) }

// RandomRange is a number in [low, high). It panics when low is not below
// high.
func (r *WorkflowRandom) RandomRange(low, high int64) int64 {
	if low >= high {
		panic(fmt.Sprintf("orcher: RandomRange(%d, %d) is empty", low, high))
	}
	return low + int64(r.source.Below(uint64(high)-uint64(low)))
}

// Bool is true or false.
func (r *WorkflowRandom) Bool() bool { return r.source.Next()>>63 == 1 }

// Choose is one of items. It panics when there are none.
func (r *WorkflowRandom) Choose[T any](items []T) T {
	if len(items) == 0 {
		panic("orcher: Choose has no items to choose from")
	}
	return items[r.source.Below(uint64(len(items)))]
}

// ChooseMultiple is count different items in a random order, or all of them
// when there are fewer.
func (r *WorkflowRandom) ChooseMultiple[T any](items []T, count int) []T {
	count = max(min(count, len(items)), 0)
	chosen := append([]T(nil), items...)
	for i := range count {
		j := i + int(r.source.Below(uint64(len(chosen)-i)))
		chosen[i], chosen[j] = chosen[j], chosen[i]
	}
	return chosen[:count:count]
}

// Shuffle puts items in a random order.
func (r *WorkflowRandom) Shuffle[T any](items []T) {
	for i := len(items) - 1; i > 0; i-- {
		j := r.source.Below(uint64(i) + 1)
		items[i], items[j] = items[j], items[i]
	}
}
