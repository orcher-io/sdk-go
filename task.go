package orcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/orcher-io/sdk-go/internal/core"
	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// TaskDef is a task taking an I and returning an O.
type TaskDef[I, O any] struct{ definition *taskDefinition }

// Task defines a task and registers it, so that a worker in this program runs
// it. name is what the engine knows it by.
//
//	var SendConfirmation = orcher.Task("send-confirmation",
//		func(ctx orcher.TaskContext, order Order) (string, error) {
//			return mailer.Send(ctx, order.Email)
//		}).Retry(3)
//
// A task that fails is retried as its retry policy says, so it may run more
// than once.
//
// With a nil function the task is one that another program runs, in Go or not.
func Task[I, O any](name string, f func(TaskContext, I) (O, error)) *TaskDef[I, O] {
	d := &taskDefinition{name: name, site: runtime.CallSite()}
	if f != nil {
		d.run = taskRunner(name, func(_ any, ctx TaskContext, input I) (O, error) { return f(ctx, input) })
	}
	definitions.addTask(d)
	return &TaskDef[I, O]{d}
}

// TaskMethod defines a task that is a method of S, for a task that needs what
// its worker holds, such as a database. The worker is given the value to call
// it on with Worker.RegisterTaskInstance.
//
//	var Charge = orcher.TaskMethod("charge", (*Payments).Charge)
func TaskMethod[S, I, O any](name string, f func(S, TaskContext, I) (O, error)) *TaskDef[I, O] {
	d := &taskDefinition{name: name, site: runtime.CallSite(), receiver: reflect.TypeFor[S]()}
	if f != nil {
		d.run = taskRunner(name, func(receiver any, ctx TaskContext, input I) (O, error) {
			return f(receiver.(S), ctx, input)
		})
	}
	definitions.addTask(d)
	return &TaskDef[I, O]{d}
}

func taskRunner[I, O any](name string, f func(any, TaskContext, I) (O, error)) taskFunction {
	return func(receiver any, ctx TaskContext, input []byte, within []around[TaskContext]) ([]byte, error) {
		return invoke("task", name, ctx, input, within, func(ctx TaskContext, value I) (O, error) { return f(receiver, ctx, value) })
	}
}

// Name is the name the engine knows the task by.
func (t *TaskDef[I, O]) Name() string { return t.definition.name }

func (t *TaskDef[I, O]) taskDefinition() *taskDefinition { return t.definition }

// Retry runs the task at most attempts times, the first included.
func (t *TaskDef[I, O]) Retry(attempts int) *TaskDef[I, O] {
	policy := RetryPolicy{}
	if declared := t.definition.options.retryPolicy; declared != nil {
		policy = *declared
	}
	policy.MaxAttempts = attempts
	return t.RetryPolicy(policy)
}

// RetryPolicy says how the task is retried.
func (t *TaskDef[I, O]) RetryPolicy(policy RetryPolicy) *TaskDef[I, O] {
	t.definition.options.retryPolicy = &policy
	return t
}

// Timeout is how long one attempt may run. The default is five minutes.
func (t *TaskDef[I, O]) Timeout(d time.Duration) *TaskDef[I, O] {
	t.definition.options.timeout = d
	return t
}

// HeartbeatTimeout is how long an attempt may go without a heartbeat from its
// code before the engine gives up on it. By default the code need not
// heartbeat: the worker does while the task runs.
func (t *TaskDef[I, O]) HeartbeatTimeout(d time.Duration) *TaskDef[I, O] {
	t.definition.options.heartbeatTimeout = d
	return t
}

// Priority runs the task before waiting tasks of a lower priority. The
// default is 0.
func (t *TaskDef[I, O]) Priority(priority uint32) *TaskDef[I, O] {
	t.definition.options.priority = priority
	return t
}

// AnyTask is a TaskDef of any types.
type AnyTask interface {
	Name() string
	taskDefinition() *taskDefinition
}

// taskDefinition is a task without its types.
type taskDefinition struct {
	name    string
	site    string
	options taskOptions
	// receiver is the type whose method the task is; nil for a function.
	receiver reflect.Type
	// run is nil when the definition was given no function.
	run taskFunction
}

// taskFunction runs a task on its receiver, if it has one, within interceptors.
type taskFunction func(receiver any, ctx TaskContext, input []byte, within []around[TaskContext]) ([]byte, error)

// taskOptions are the options a task declares, and a call can change.
type taskOptions struct {
	timeout          time.Duration
	heartbeatTimeout time.Duration
	retryPolicy      *RetryPolicy
	priority         uint32
}

// TaskContext is the context a task runs with. It is an ordinary
// context.Context, so whatever the task calls with it stops when the task
// should: when the engine asks it to cancel (context.Cause is
// ErrTaskCanceled), when the attempt runs out of time, or when the worker is
// stopping and its grace time is over.
type TaskContext struct {
	context.Context
	attempt *taskAttempt
}

// taskAttempt is a task this worker is running.
type taskAttempt struct {
	assignment *host.TaskAssignment
	// heartbeat sends progress and says whether to stop.
	heartbeat func(details []byte, hasDetails bool) (cancelled bool, err error)
	// appendStream writes an encoded StreamAppend.
	appendStream func([]byte) ([]byte, error)
	cancel       context.CancelCauseFunc
	log          *slog.Logger

	mu            sync.Mutex
	usage         host.TaskUsage
	usageErr      error
	rateLimitUsed uint64

	// failureLogged says that the logging interceptor has logged the failure.
	failureLogged bool
}

// WorkflowID is the id of the workflow that called the task.
func (c TaskContext) WorkflowID() string { return c.attempt.assignment.GetRun().GetWorkflowId() }

// RunID is the id of the run that called the task.
func (c TaskContext) RunID() string { return c.attempt.assignment.GetRun().GetRunId() }

// TaskID is the task's id in its workflow run. It is the same for every
// attempt, so with RunID it makes an idempotency key.
func (c TaskContext) TaskID() string { return c.attempt.assignment.GetTaskId() }

// TaskType is the name the task is defined under.
func (c TaskContext) TaskType() string { return c.attempt.assignment.GetTaskType() }

// Attempt is which attempt this is, from 1.
func (c TaskContext) Attempt() int { return int(max(c.attempt.assignment.GetAttempt(), 1)) }

// IsRetry says whether an earlier attempt failed.
func (c TaskContext) IsRetry() bool { return c.Attempt() > 1 }

// IsCancelled says whether the engine asked the task to stop.
func (c TaskContext) IsCancelled() bool { return errors.Is(context.Cause(c), ErrTaskCanceled) }

// HeartbeatTimeout is how long the task may go without a heartbeat from its
// code, or 0 when it need not heartbeat.
func (c TaskContext) HeartbeatTimeout() time.Duration {
	return c.attempt.assignment.GetHeartbeatTimeout().AsDuration()
}

// Logger logs with the task's type, id, workflow and attempt.
func (c TaskContext) Logger() *slog.Logger { return c.attempt.log }

// Heartbeat tells the engine that the task is alive. It returns an error once
// the task should stop.
func (c TaskContext) Heartbeat() error { return c.sendHeartbeat(nil, false) }

// HeartbeatWithDetails is Heartbeat with progress for people to see.
func (c TaskContext) HeartbeatWithDetails(details any) error {
	data, err := runtime.Encode(details)
	if err != nil {
		return fmt.Errorf("orcher: heartbeat details: %w", err)
	}
	return c.sendHeartbeat(data, true)
}

func (c TaskContext) sendHeartbeat(details []byte, hasDetails bool) error {
	if c.Err() != nil {
		return context.Cause(c)
	}
	cancelled, err := c.attempt.heartbeat(details, hasDetails)
	if err != nil {
		return err
	}
	if cancelled {
		c.attempt.cancel(ErrTaskCanceled)
		return ErrTaskCanceled
	}
	return nil
}

// RecordRateLimitUse reports how many tokens the task used against the rate
// limit it was called with, which corrects the cost it was expected to use.
func (c TaskContext) RecordRateLimitUse(used uint64) {
	c.attempt.mu.Lock()
	defer c.attempt.mu.Unlock()
	c.attempt.rateLimitUsed = used
}

// Stream is a stream of the workflow run, to write to as the task goes, such
// as a model's tokens. Clients read it with WorkflowHandle.Stream.
func (c TaskContext) Stream(name string) *StreamWriter {
	a := c.attempt
	return &StreamWriter{
		name:   name,
		append: a.appendStream,
		writer: func(append *host.StreamAppend) {
			append.Writer = &host.StreamAppend_TaskToken{TaskToken: a.assignment.GetToken()}
		},
		cancelled: func() { a.cancel(ErrTaskCanceled) },
	}
}

// UsageRecord is what one call to a model used.
type UsageRecord struct{ attempt *taskAttempt }

// RecordUsage records the tokens one call to a model took and gave. Why it
// stopped and what it cost are chained on:
//
//	ctx.RecordUsage(120, 40).FinishReason("stop").Cost(0.0041, "USD")
//
// A task that calls a model several times records each, and they add up. A
// record that is not valid fails the task when it returns.
func (c TaskContext) RecordUsage(inputTokens, outputTokens uint64) *UsageRecord {
	a := c.attempt
	a.mu.Lock()
	defer a.mu.Unlock()
	a.usage.InputTokens = addTokens(a.usage.InputTokens, inputTokens)
	a.usage.OutputTokens = addTokens(a.usage.OutputTokens, outputTokens)
	return &UsageRecord{a}
}

func addTokens(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

// refuse keeps the first mistake in what was recorded. The caller holds mu.
func (a *taskAttempt) refuse(format string, args ...any) {
	if a.usageErr == nil {
		a.usageErr = NewNonRetryableError("InvalidUsage", fmt.Sprintf(format, args...))
	}
}

// maxFinishReason is the longest finish reason the engine keeps, in bytes.
const maxFinishReason = 128

// FinishReason is why the model stopped, as its provider names it. The last
// one recorded is kept.
func (u *UsageRecord) FinishReason(reason string) *UsageRecord {
	u.attempt.mu.Lock()
	defer u.attempt.mu.Unlock()
	if len(reason) > maxFinishReason {
		u.attempt.refuse("a finish reason is at most %d bytes, got %q", maxFinishReason, reason)
		return u
	}
	u.attempt.usage.FinishReason = reason
	return u
}

// Cost is what the call cost, in the main unit of currency, an ISO 4217 code:
// Cost(0.0041, "USD") is $0.0041. It is exact to a millionth. Every cost of
// one attempt is in the same currency.
func (u *UsageRecord) Cost(amount float64, currency string) *UsageRecord {
	a := u.attempt
	a.mu.Lock()
	defer a.mu.Unlock()
	if !isCurrency(currency) {
		a.refuse("a currency is an ISO 4217 code of three upper-case letters, got %q", currency)
		return u
	}
	micros, ok := millionths(amount)
	if !ok {
		a.refuse("a cost is a finite amount of 0 or more, got %v", amount)
		return u
	}
	if a.usage.Currency != "" && a.usage.Currency != currency {
		a.refuse("this attempt's cost is in %s; record every cost of one attempt in the same currency, not %s", a.usage.Currency, currency)
		return u
	}
	a.usage.Currency = currency
	a.usage.CostMicros = addTokens(a.usage.CostMicros, micros)
	return u
}

func isCurrency(code string) bool {
	if len(code) != 3 {
		return false
	}
	for _, letter := range []byte(code) {
		if letter < 'A' || letter > 'Z' {
			return false
		}
	}
	return true
}

// millionths is amount in millionths, rounded half to even from its shortest
// decimal form, so that 0.0041 is exactly 4100.
func millionths(amount float64) (uint64, bool) {
	if math.IsNaN(amount) || math.IsInf(amount, 0) || amount < 0 {
		return 0, false
	}
	exact, _ := new(big.Rat).SetString(strconv.FormatFloat(amount, 'f', -1, 64))
	exact.Mul(exact, big.NewRat(1_000_000, 1))
	whole, rest := new(big.Int).QuoRem(exact.Num(), exact.Denom(), new(big.Int))
	half := rest.Lsh(rest, 1).Cmp(exact.Denom())
	if half > 0 || half == 0 && whole.Bit(0) == 1 {
		whole.Add(whole, big.NewInt(1))
	}
	return whole.Uint64(), whole.IsUint64()
}

// taskHost is what running a task needs of the worker's host.
type taskHost interface {
	TaskCancelled(token []byte) (bool, error)
	Heartbeat(heartbeat []byte) ([]byte, error)
	AppendStream(append []byte) ([]byte, error)
}

var _ taskHost = (*core.Host)(nil)

// newTaskContext is the context of one attempt of a task.
func newTaskContext(ctx context.Context, assignment *host.TaskAssignment, h taskHost, log *slog.Logger) TaskContext {
	ctx, cancel := context.WithCancelCause(ctx)
	return TaskContext{Context: ctx, attempt: &taskAttempt{
		assignment:   assignment,
		appendStream: h.AppendStream,
		cancel:       cancel,
		log: log.With("task", assignment.GetTaskType(), "task_id", assignment.GetTaskId(),
			"workflow_id", assignment.GetRun().GetWorkflowId(), "run_id", assignment.GetRun().GetRunId(),
			"attempt", assignment.GetAttempt()),
		heartbeat: func(details []byte, hasDetails bool) (bool, error) {
			return sendHeartbeat(h, assignment.GetToken(), details, hasDetails)
		},
	}}
}

// tasksRunner runs tasks.
type tasksRunner struct {
	tasks map[string]*taskDefinition
	// receivers holds the value each task that is a method is called on, by
	// the task's name.
	receivers map[string]any
	host      taskHost
	log       *slog.Logger
	within    []around[TaskContext]
	// watches counts the calls waiting to hear that a task should stop. Each
	// ends once its task's outcome is reported.
	watches sync.WaitGroup
}

// run runs one attempt of a task. ctx ends when the worker gives up on what it
// is running.
func (r *tasksRunner) run(ctx context.Context, assignment *host.TaskAssignment) *host.TaskOutcome {
	outcome := &host.TaskOutcome{Token: assignment.GetToken()}
	d := r.tasks[assignment.GetTaskType()]
	if d == nil {
		outcome.Result = &host.TaskOutcome_Failure{Failure: &kernel.Failure{
			Message: fmt.Sprintf("this worker has no task %q", assignment.GetTaskType()),
			Code:    kernel.FailureCode_FAILURE_CODE_APPLICATION,
		}}
		return outcome
	}

	taskCtx := newTaskContext(ctx, assignment, r.host, r.log)
	attempt := taskCtx.attempt
	defer attempt.cancel(nil)
	if limit := assignment.GetAttemptTimeout().AsDuration(); limit > 0 {
		limited, stop := context.WithTimeout(taskCtx.Context, limit)
		defer stop()
		taskCtx.Context = limited
	}
	r.watches.Go(func() {
		// Answered once the outcome is reported, if not before.
		if cancelled, err := r.host.TaskCancelled(assignment.GetToken()); err == nil && cancelled {
			attempt.cancel(ErrTaskCanceled)
		}
	})

	result, err := runtime.Guarded("task", attempt.log, func() ([]byte, error) {
		return d.run(r.receivers[d.name], taskCtx, runtime.FirstPayload(assignment.GetInput()), r.within)
	})

	attempt.mu.Lock()
	defer attempt.mu.Unlock()
	if err == nil {
		err = attempt.usageErr
	}
	outcome.RateLimitUsedCost = attempt.rateLimitUsed
	if usage := &attempt.usage; usage.InputTokens|usage.OutputTokens|usage.CostMicros != 0 || usage.FinishReason != "" || usage.Currency != "" {
		outcome.Usage = usage
	}
	if err == nil {
		outcome.Result = &host.TaskOutcome_Value{Value: runtime.Payload(result)}
		return outcome
	}
	failure := failureOf(err)
	switch {
	case taskCtx.IsCancelled():
		failure.Code = kernel.FailureCode_FAILURE_CODE_CANCELLED
		failure.ErrorType = "Cancelled"
		failure.NonRetryable = true
	case errors.Is(taskCtx.Err(), context.DeadlineExceeded) && errors.Is(err, context.DeadlineExceeded):
		failure.Code = kernel.FailureCode_FAILURE_CODE_TIMED_OUT
	}
	// A panic was logged with its stack.
	if _, panicked := errors.AsType[*runtime.Panicked](err); !panicked && !attempt.failureLogged && !taskCtx.IsCancelled() {
		attempt.log.Warn("task failed", "error", err)
	}
	outcome.RateLimitedFor = rateLimitedFor(err)
	outcome.Result = &host.TaskOutcome_Failure{Failure: failure}
	return outcome
}

func sendHeartbeat(h taskHost, token, details []byte, hasDetails bool) (bool, error) {
	message := &host.TaskHeartbeat{Token: token}
	if hasDetails {
		message.Details = runtime.Payload(details)
	}
	data, err := proto.Marshal(message)
	if err != nil {
		return false, err
	}
	data, err = h.Heartbeat(data)
	if err != nil {
		return false, coreFailure(err)
	}
	var answer host.HeartbeatAnswer
	if err := proto.Unmarshal(data, &answer); err != nil {
		return false, err
	}
	return answer.GetCancelRequested(), nil
}
