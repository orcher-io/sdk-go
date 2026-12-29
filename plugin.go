package orcher

import (
	"errors"
	"fmt"
	"log/slog"
	"reflect"

	"github.com/orcher-io/sdk-go/internal/runtime"
)

// Plugin adds to what a worker runs, such as the tasks through which a
// workflow uses an AI framework. Give it to a worker with WorkerBuilder.Plugin.
//
// A plugin's package defines its tasks with no function, for workflows to
// call, and the plugin gives a worker the functions:
//
//	var Generate = orcher.Task[Prompt, Answer]("ai.generate", nil)
//
//	func (p *Models) Name() string { return "ai" }
//
//	func (p *Models) Setup(setup *orcher.PluginSetup) error {
//		setup.Task(Generate, p.generate).Timeout(p.Timeout)
//		return nil
//	}
//
// So the plugin holds its own settings, and two workers in one program can have
// it with different ones.
type Plugin interface {
	// Name is the plugin's name. A worker has one plugin of each name.
	Name() string
	// Setup adds what the plugin has to a worker.
	Setup(setup *PluginSetup) error
}

// PluginSetup is where a Plugin adds what it has to a worker.
type PluginSetup struct {
	tasks        []*taskDefinition
	interceptors []Interceptor
	problems     []error
}

// Task has the worker run a task with f. The options chained onto what it
// returns are the task's defaults when a workflow on this worker calls it. They
// take the place of those the task was defined with, and those chained onto the
// call take theirs.
func (s *PluginSetup) Task[I, O any](task *TaskDef[I, O], f func(TaskContext, I) (O, error)) *TaskDef[I, O] {
	d := *task.definition
	d.site, d.receiver = runtime.CallSite(), nil
	if f == nil {
		s.problems = append(s.problems, fmt.Errorf("task %q was given no function", d.name))
	} else {
		d.run = taskRunner(d.name, func(_ any, ctx TaskContext, input I) (O, error) { return f(ctx, input) })
	}
	s.tasks = append(s.tasks, &d)
	return &TaskDef[I, O]{&d}
}

// Interceptor wraps everything the worker runs. See WorkerBuilder.Interceptor.
func (s *PluginSetup) Interceptor(interceptor Interceptor) {
	s.interceptors = append(s.interceptors, interceptor)
}

// Plugin adds a plugin to the worker. Plugins are added in the order of these
// calls, so an earlier one's interceptors wrap those of a later one.
func (b *WorkerBuilder) Plugin(plugin Plugin) *WorkerBuilder {
	if plugin == nil {
		b.problems = append(b.problems, errors.New("Plugin was given nil"))
		return b
	}
	name := plugin.Name()
	if b.plugins[name] {
		b.problems = append(b.problems, fmt.Errorf("plugin %q was added twice", name))
		return b
	}
	if b.plugins == nil {
		b.plugins = make(map[string]bool)
	}
	b.plugins[name] = true
	setup := &PluginSetup{}
	err := plugin.Setup(setup)
	if err = errors.Join(append(setup.problems, err)...); err != nil {
		b.problems = append(b.problems, fmt.Errorf("plugin %q: %w", name, err))
	}
	b.pluginTasks = append(b.pluginTasks, setup.tasks...)
	b.interceptors = append(b.interceptors, setup.interceptors...)
	return b
}

// Interceptor wraps everything the worker runs. It can be called several times:
// the first interceptor added is outermost, and those of plugins are added
// where Plugin is called.
func (b *WorkerBuilder) Interceptor(interceptor Interceptor) *WorkerBuilder {
	b.interceptors = append(b.interceptors, interceptor)
	return b
}

// Interceptor wraps what a worker runs, for what concerns all of it, such as
// tracing or access checks. Give it to a worker with WorkerBuilder.Interceptor.
//
// Each function is given the input and calls next to go on, with the same
// context or one made from it, and returns what next did or something else in
// its place. One that is nil wraps nothing. A function that panics is one that
// failed: next returns an error.
//
//	orcher.Interceptor{
//		Name: "timing",
//		Task: func(ctx orcher.TaskContext, input any, next orcher.TaskNext) (any, error) {
//			start := time.Now()
//			result, err := next(ctx, input)
//			took.Record(ctx.TaskType(), time.Since(start), err)
//			return result, err
//		},
//	}
//
// An input is of the type its definition takes and a result of the type it
// returns; next and the worker refuse any other.
type Interceptor struct {
	// Name is the interceptor's name, for messages.
	Name string
	// Workflow wraps a workflow's function. It runs again on every replay, so
	// it must be as deterministic as the workflow itself. Use
	// WorkflowContext.IsReplaying to log or count something once.
	Workflow func(ctx *WorkflowContext, input any, next WorkflowNext) (any, error)
	// Task wraps each attempt of a task.
	Task func(ctx TaskContext, input any, next TaskNext) (any, error)
	// Operation wraps each operation on an actor. ctx only reads the actor's
	// state, also around an operation that changes it.
	Operation func(ctx SharedActorContext, input any, next OperationNext) (any, error)
}

// WorkflowNext goes on to the next interceptor or the workflow.
type WorkflowNext = func(ctx *WorkflowContext, input any) (any, error)

// TaskNext goes on to the next interceptor or the task.
type TaskNext = func(ctx TaskContext, input any) (any, error)

// OperationNext goes on to the next interceptor or the operation.
type OperationNext = func(ctx SharedActorContext, input any) (any, error)

func (i Interceptor) aroundWorkflow() around[*WorkflowContext] { return i.Workflow }
func (i Interceptor) aroundTask() around[TaskContext]          { return i.Task }
func (i Interceptor) aroundOperation() around[SharedActorContext] {
	return i.Operation
}

// around is what an Interceptor does around functions with a context C.
type around[C any] func(ctx C, input any, next func(C, any) (any, error)) (any, error)

// arounds is what each interceptor does around one kind of function.
func arounds[C any](interceptors []Interceptor, of func(Interceptor) around[C]) []around[C] {
	var all []around[C]
	for _, i := range interceptors {
		if f := of(i); f != nil {
			all = append(all, f)
		}
	}
	return all
}

// invoke calls f on an encoded input, within the interceptors, the first one
// outermost, and encodes its result. what is the kind of function and name is
// its name, for messages.
func invoke[C, I, O any](what, name string, ctx C, input []byte, within []around[C], f func(C, I) (O, error)) ([]byte, error) {
	value, err := runtime.Decode[I](input)
	if err != nil {
		return nil, NewNonRetryableError("InvalidInput", runtime.Named("the input of "+what, name, err).Error())
	}
	var result O
	if len(within) == 0 {
		result, err = f(ctx, value)
	} else {
		next := func(ctx C, input any) (any, error) {
			value, err := as[I](input)
			if err != nil {
				return nil, NewNonRetryableError("InvalidInput", runtime.Named("the input of "+what, name, err).Error())
			}
			return runtime.Caught(what, func() *slog.Logger { return loggerOf(ctx) }, func() (O, error) { return f(ctx, value) })
		}
		for i := len(within) - 1; i >= 0; i-- {
			inner, wrap := next, within[i]
			next = func(ctx C, input any) (any, error) { return wrap(ctx, input, inner) }
		}
		var returned any
		if returned, err = next(ctx, value); err == nil {
			if result, err = as[O](returned); err != nil {
				return nil, NewNonRetryableError("InvalidResult", runtime.Named("the result of "+what, name, err).Error())
			}
		}
	}
	if err != nil {
		return nil, err
	}
	data, err := runtime.Encode(result)
	if err != nil {
		return nil, NewNonRetryableError("InvalidResult", runtime.Named("the result of "+what, name, err).Error())
	}
	return data, nil
}

// loggerOf is the logger of what runs with a context.
func loggerOf(ctx any) *slog.Logger {
	if c, ok := ctx.(*WorkflowContext); ok {
		return c.worker.log.With("workflow", c.WorkflowType(), "workflow_id", c.WorkflowID(), "run_id", c.RunID(), "attempt", c.Attempt())
	}
	return ctx.(interface{ Logger() *slog.Logger }).Logger()
}

// as is a value that went through an interceptor, as the type it should have.
func as[T any](value any) (T, error) {
	typed, ok := value.(T)
	if want := reflect.TypeFor[T](); !ok && (value != nil || want.Kind() != reflect.Interface) {
		return typed, fmt.Errorf("an interceptor gave a %T where a %v belongs", value, want)
	}
	return typed, nil
}
