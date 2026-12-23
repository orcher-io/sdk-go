package orcher

import (
	"fmt"
	"reflect"
)

// Interceptor wraps what a worker runs, for what concerns all of it, such as
// tracing or access checks. Give it to a worker with WorkerBuilder.Interceptor.
//
// Each function is given the input and calls next to go on, with the same
// context or one made from it, and returns what next did or something else in
// its place. One that is nil wraps nothing.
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
	value, err := decode[I](input)
	if err != nil {
		return nil, NewNonRetryableError("InvalidInput", named("the input of "+what, name, err).Error())
	}
	var result O
	if len(within) == 0 {
		result, err = f(ctx, value)
	} else {
		next := func(ctx C, input any) (any, error) {
			value, err := as[I](input)
			if err != nil {
				return nil, NewNonRetryableError("InvalidInput", named("the input of "+what, name, err).Error())
			}
			return f(ctx, value)
		}
		for i := len(within) - 1; i >= 0; i-- {
			inner, wrap := next, within[i]
			next = func(ctx C, input any) (any, error) { return wrap(ctx, input, inner) }
		}
		var returned any
		if returned, err = next(ctx, value); err == nil {
			if result, err = as[O](returned); err != nil {
				return nil, NewNonRetryableError("InvalidResult", named("the result of "+what, name, err).Error())
			}
		}
	}
	if err != nil {
		return nil, err
	}
	data, err := encode(result)
	if err != nil {
		return nil, NewNonRetryableError("InvalidResult", named("the result of "+what, name, err).Error())
	}
	return data, nil
}

// as is a value that went through an interceptor, as the type it should have.
func as[T any](value any) (T, error) {
	typed, ok := value.(T)
	if want := reflect.TypeFor[T](); !ok && (value != nil || want.Kind() != reflect.Interface) {
		return typed, fmt.Errorf("an interceptor gave a %T where a %v belongs", value, want)
	}
	return typed, nil
}
