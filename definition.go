package orcher

import (
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"time"
)

// definitions is every workflow, task, actor, query and update the program defines. A definition
// registers itself when it is made, which for a package's variables is before
// main runs, and a worker runs all of them unless it is given a list.
var definitions registry

type registry struct {
	mu        sync.Mutex
	workflows []*workflowDefinition
	tasks     []*taskDefinition
	actors    []*ActorDef
	queries   []*handlerDefinition
	updates   []*handlerDefinition
}

func (r *registry) addWorkflow(d *workflowDefinition) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.workflows = append(r.workflows, d)
}

func (r *registry) addTask(d *taskDefinition) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tasks = append(r.tasks, d)
}

func (r *registry) addActor(d *ActorDef) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.actors = append(r.actors, d)
}

func (r *registry) all() ([]*workflowDefinition, []*taskDefinition, []*ActorDef) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.workflows), slices.Clone(r.tasks), slices.Clone(r.actors)
}

func (r *registry) addHandler(list *[]*handlerDefinition, d *handlerDefinition) {
	r.mu.Lock()
	defer r.mu.Unlock()
	*list = append(*list, d)
}

func (r *registry) handlers() (queries, updates []*handlerDefinition) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append(queries, r.queries...), append(updates, r.updates...)
}

var errNoFunction = errors.New("it has no function here: another program runs it")

// workflowDefinition is a workflow without its types.
type workflowDefinition struct {
	name string
	// site is the file and line of the definition, for messages.
	site string
	// run is nil when the definition was given no function.
	run func(ctx *WorkflowContext, input []byte) ([]byte, error)
}

// taskDefinition is a task without its types.
type taskDefinition struct {
	name    string
	site    string
	options taskOptions
	// receiver is the type whose method the task is; nil for a function.
	receiver reflect.Type
	// run is nil when the definition was given no function.
	run func(receiver any, ctx TaskContext, input []byte) ([]byte, error)
}

// taskOptions are the options a task declares, and a call can change.
type taskOptions struct {
	timeout          time.Duration
	heartbeatTimeout time.Duration
	retryPolicy      *RetryPolicy
	priority         uint32
}

// callSite is the file and line that called the function calling callSite.
func callSite() string {
	_, file, line, ok := runtime.Caller(2)
	if !ok {
		return "an unknown place"
	}
	return fmt.Sprintf("%s:%d", file, line)
}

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
	d := &workflowDefinition{name: name, site: callSite()}
	if f != nil {
		d.run = func(ctx *WorkflowContext, input []byte) ([]byte, error) {
			value, err := decode[I](input)
			if err != nil {
				return nil, NewNonRetryableError("InvalidInput", named("the input of workflow", name, err).Error())
			}
			result, err := f(ctx, value)
			if err != nil {
				return nil, err
			}
			data, err := encode(result)
			if err != nil {
				return nil, NewNonRetryableError("InvalidResult", named("the result of workflow", name, err).Error())
			}
			return data, nil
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
	d := &taskDefinition{name: name, site: callSite()}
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
	d := &taskDefinition{name: name, site: callSite(), receiver: reflect.TypeFor[S]()}
	if f != nil {
		d.run = taskRunner(name, func(receiver any, ctx TaskContext, input I) (O, error) {
			return f(receiver.(S), ctx, input)
		})
	}
	definitions.addTask(d)
	return &TaskDef[I, O]{d}
}

func taskRunner[I, O any](name string, f func(any, TaskContext, I) (O, error)) func(any, TaskContext, []byte) ([]byte, error) {
	return func(receiver any, ctx TaskContext, input []byte) ([]byte, error) {
		value, err := decode[I](input)
		if err != nil {
			return nil, NewNonRetryableError("InvalidInput", named("the input of task", name, err).Error())
		}
		result, err := f(receiver, ctx, value)
		if err != nil {
			return nil, err
		}
		data, err := encode(result)
		if err != nil {
			return nil, NewNonRetryableError("InvalidResult", named("the result of task", name, err).Error())
		}
		return data, nil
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
