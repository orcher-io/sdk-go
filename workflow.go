package orcher

import (
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// defaultTaskTimeout is how long one attempt of a task may run when neither
// the task nor the call says.
const defaultTaskTimeout = 5 * time.Minute

// WorkflowContext is what a workflow does everything durable through.
//
// It is not a context.Context: a deadline or a cancelled context ends at a
// moment that a replay could not repeat. It belongs to the workflow's own
// goroutine and those started with Go.
type WorkflowContext struct{ run *run }

// WorkflowID is the workflow's id, the same for every run of it.
func (c *WorkflowContext) WorkflowID() string { return c.run.ref.GetWorkflowId() }

// RunID is this run's id.
func (c *WorkflowContext) RunID() string { return c.run.ref.GetRunId() }

// WorkflowType is the name the workflow is defined under.
func (c *WorkflowContext) WorkflowType() string { return c.run.ref.GetWorkflowType() }

// TaskQueue is the queue the workflow runs on.
func (c *WorkflowContext) TaskQueue() string { return c.run.ref.GetTaskQueue() }

// Namespace is the namespace the workflow runs in.
func (c *WorkflowContext) Namespace() string { return c.run.ref.GetNamespace() }

// Attempt is which attempt of the workflow this is, from 1.
func (c *WorkflowContext) Attempt() int { return int(max(c.run.started.GetAttempt(), 1)) }

// IsReplaying says whether the code is repeating what an earlier activation of
// the run already did. It is for not logging or counting twice. An effect must
// not depend on it: that belongs in a task or in Execute, which run once
// however often the code is replayed.
func (c *WorkflowContext) IsReplaying() bool { return !c.run.novel }

// IsCancelRequested says whether the workflow has learned that it was asked
// to cancel: a wait returned ErrWorkflowCanceled.
func (c *WorkflowContext) IsCancelRequested() bool { return c.run.cancelDelivered }

// TaskCall is a task that the workflow called. Options are chained on it, and
// Get waits for its result:
//
//	receipt, err := ctx.ExecuteTask(Charge, order).Priority(5).Get()
//
// Tasks called before either Get run at the same time. The options are fixed
// once the workflow next waits, or runs a function with Execute.
type TaskCall[O any] struct {
	call *call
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
	if t.err = c.run.usable(); t.err != nil {
		return t
	}
	if given := c.run.runner.pluginTasks[d.name]; given != nil {
		d = given
	}
	t.task = &kernel.RunTask{
		TaskType:         d.name,
		TaskQueue:        c.TaskQueue(),
		AttemptTimeout:   durationpb.New(defaultTaskTimeout),
		HeartbeatTimeout: optionalDuration(d.options.heartbeatTimeout),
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
	t.call = c.run.issue(stepTask, d.name, func(satisfied bool) *kernel.Command {
		if t.invalid {
			return nil
		}
		what := t.task
		if satisfied {
			what = &kernel.RunTask{TaskType: d.name}
		}
		return &kernel.Command{What: &kernel.Command_RunTask{RunTask: what}}
	})
	if !t.call.answered() {
		// Now, since the workflow may change what input points to.
		data, err := encode(input)
		if err != nil {
			t.err, t.invalid = named("the input of task", d.name, err), true
			return t
		}
		t.task.Input = []*kernel.Payload{payloadOf(data)}
	}
	return t
}

// option changes the call, unless it is too late to.
func (t *TaskCall[O]) option(name string, change func(*kernel.RunTask) error) *TaskCall[O] {
	if t.err != nil {
		return t
	}
	if t.call.sealed {
		t.err = fmt.Errorf("orcher: task %q: %s was set after the task was sent; chain options onto ExecuteTask", t.name, name)
		return t
	}
	if err := change(t.task); err != nil {
		t.err, t.invalid = named("task", t.name, err), true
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
		data, err := encode(value)
		if err != nil {
			return fmt.Errorf("header %q: %w", name, err)
		}
		if task.Headers == nil {
			task.Headers = make(map[string]*kernel.Payload)
		}
		task.Headers[name] = payloadOf(data)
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
	if err := t.call.wait(); err != nil {
		return zero, err
	}
	how := t.call.outcome.outcome
	if failure := how.GetFailure(); failure != nil {
		return zero, &TaskFailedError{
			TaskType:  t.name,
			Attempts:  int(how.GetAttempts()),
			Reason:    failure.GetMessage(),
			ErrorType: failure.GetErrorType(),
			Code:      failureCode(failure.GetCode(), how.GetEnd()),
		}
	}
	result, err := decode[O](how.GetValue().GetData())
	if err != nil {
		return zero, named("the result of task", t.name, err)
	}
	return result, nil
}

// Sleep waits for d. The engine keeps the time, so the wait outlives this
// worker.
func (c *WorkflowContext) Sleep(d time.Duration) error {
	if err := c.run.usable(); err != nil {
		return err
	}
	if d < 0 {
		return fmt.Errorf("orcher: Sleep(%v): the duration is negative", d)
	}
	return c.run.issue(stepTimer, "timer", func(bool) *kernel.Command {
		return &kernel.Command{What: &kernel.Command_StartTimer{StartTimer: &kernel.StartTimer{Duration: durationpb.New(d)}}}
	}).wait()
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
	if err := r.usable(); err != nil {
		return zero, err
	}
	if stepName == "" {
		return zero, errors.New("orcher: Execute needs a step name")
	}
	how := r.recordValue(stepName, nil, func() ([]byte, error) {
		value, err := f()
		if err != nil {
			return nil, err
		}
		data, err := encode(value)
		if err != nil {
			err = fmt.Errorf("the value cannot be recorded: %w", err)
		}
		return data, err
	})
	if failure := how.GetFailure(); failure != nil {
		return zero, &StepFailedError{StepName: stepName, Reason: failure.GetMessage(), ErrorType: failure.GetErrorType()}
	}
	value, err := decode[O](how.GetValue().GetData())
	if err != nil {
		return zero, named("the value of step", stepName, err)
	}
	return value, nil
}

// recordValue runs f, records what it returned and returns that, or returns
// what history recorded and does not run f. The engine is to do also, if it
// is set, once: when the value is recorded.
func (r *run) recordValue(stepName string, also *kernel.Command, f func() ([]byte, error)) *kernel.Outcome {
	var how *kernel.Outcome
	call := r.issue(stepValue, stepName, func(satisfied bool) *kernel.Command {
		if how == nil {
			return nil // its function is running or did not run
		}
		record := &kernel.RecordValue{}
		if !satisfied {
			record.Outcome = how
		}
		return &kernel.Command{What: &kernel.Command_RecordValue{RecordValue: record}}
	})
	if recorded := r.outcomes[call.key()]; recorded != nil {
		how = recorded.outcome
		return how
	}
	if r.verify {
		// A release check runs nothing its history does not hold.
		r.park(func() bool { return false })
	}
	since := r.busySince.Swap(0)
	data, err := f()
	r.busySince.Store(max(since, time.Now().UnixNano()))
	how = &kernel.Outcome{Attempts: 1}
	if err == nil {
		how.End = kernel.End_END_COMPLETED
		how.Result = &kernel.Outcome_Value{Value: payloadOf(data)}
	} else {
		how.End = kernel.End_END_FAILED
		how.Result = &kernel.Outcome_Failure{Failure: failureOf(err)}
	}
	call.also = also
	if also == nil {
		r.checkpoint()
	}
	return how
}

// Future is the result of a function started with WorkflowContext.Go.
type Future[T any] struct {
	run   *run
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
	if err := c.run.usable(); err != nil {
		future.err, future.done = err, true
		return future
	}
	c.run.start(func() {
		future.value, future.err = f(c)
		future.done = true
	})
	return future
}

// Get waits for the function to return, and returns what it did.
func (f *Future[T]) Get() (T, error) {
	if !f.done {
		if err := f.run.usable(); err != nil {
			var zero T
			return zero, err
		}
		f.run.park(func() bool { return f.done })
	}
	return f.value, f.err
}

// SetState keeps a value under key for the rest of the run. It is rebuilt by
// replay, so it costs no call to the engine.
func (c *WorkflowContext) SetState(key string, value any) error {
	if err := c.run.onTurn(); err != nil {
		return err
	}
	if c.run.current.handler == "query" {
		return errors.New("orcher: a query cannot change the workflow's state; an update can")
	}
	data, err := encode(value)
	if err != nil {
		return named("the state", key, err)
	}
	c.run.state[key] = data
	return nil
}

// GetState is the value SetState kept under key, and whether there is one.
func (c *WorkflowContext) GetState[T any](key string) (value T, found bool, err error) {
	if err := c.run.onTurn(); err != nil {
		return value, false, err
	}
	data, found := c.run.state[key]
	if !found {
		return value, false, nil
	}
	if value, err = decode[T](data); err != nil {
		return value, true, named("the state", key, err)
	}
	return value, true, nil
}

// Time is the workflow's clock.
func (c *WorkflowContext) Time() *WorkflowTime { return &WorkflowTime{c.run} }

// WorkflowTime is a clock that a replay repeats.
type WorkflowTime struct{ run *run }

// Now is when the last thing the workflow waited for happened, or when the
// workflow started. It does not move while the code runs.
func (t *WorkflowTime) Now() time.Time { return t.run.now }

// Random gives random values that a replay repeats.
func (c *WorkflowContext) Random() *WorkflowRandom {
	if current := c.run.current; current != nil && current.handler == "query" {
		// A replay does not run the query, so it must not take values that
		// the workflow would have had.
		values := *c.run.random
		return &values
	}
	return c.run.random
}
