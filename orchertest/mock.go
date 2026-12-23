package orchertest

import (
	"fmt"
	"time"

	orcher "github.com/orcher-io/sdk-go"
	"github.com/orcher-io/sdk-go/internal/bridge"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// mock is what a task or a child workflow answers with. One made for a task
// that has no answer yet only records its calls.
type mock struct {
	answer func(input []byte) ([]byte, error)
	delay  time.Duration
	calls  [][]byte
}

func (e *TestWorkflowEnvironment) mock(kind, name string) *mock {
	m := e.mocks[kind+name]
	if m == nil {
		m = &mock{}
		e.mocks[kind+name] = m
	}
	return m
}

// outcome is what one call of m gives.
func (m *mock) outcome(input []byte) (*kernel.Outcome, bool) {
	m.calls = append(m.calls, input)
	if m.answer == nil {
		return nil, false
	}
	data, err := m.answer(input)
	if err != nil {
		return &kernel.Outcome{End: kernel.End_END_FAILED, Result: &kernel.Outcome_Failure{Failure: bridge.Failure(err)}}, true
	}
	return &kernel.Outcome{End: kernel.End_END_COMPLETED, Result: &kernel.Outcome_Value{Value: payload(data)}}, true
}

func payload(data []byte) *kernel.Payload {
	return &kernel.Payload{Data: data, Metadata: map[string][]byte{"encoding": []byte("json")}}
}

// MockBuilder says what a task or child workflow that takes an I and returns an
// O answers with. The last thing said holds.
type MockBuilder[I, O any] struct {
	mock *mock
	what string
}

// MockTask says what a task answers with, in place of its function:
//
//	env.MockTask(Charge).Returns(Receipt{ID: "ch_1"})
//
// A failure is retried as the task's retry policy says, which asks the mock
// again. A task with no mock fails the workflow's call.
func (e *TestWorkflowEnvironment) MockTask[I, O any](task *orcher.TaskDef[I, O]) *MockBuilder[I, O] {
	return &MockBuilder[I, O]{e.mock("task ", task.Name()), "task " + task.Name()}
}

// MockChildWorkflow says what a workflow answers with when another has it as a
// child. A child with no mock runs its own code.
func (e *TestWorkflowEnvironment) MockChildWorkflow[I, O any](workflow *orcher.WorkflowDef[I, O]) *MockBuilder[I, O] {
	return &MockBuilder[I, O]{e.mock("child ", workflow.Name()), "workflow " + workflow.Name()}
}

// After has the answer come d later on the environment's clock:
//
//	env.MockTask(Charge).After(time.Hour).Returns(receipt)
func (b *MockBuilder[I, O]) After(d time.Duration) *MockBuilder[I, O] {
	b.mock.delay = d
	return b
}

// Returns answers every call with value.
func (b *MockBuilder[I, O]) Returns(value O) {
	b.WithFn(func(I) (O, error) { return value, nil })
}

// ReturnsSequence answers each call with the next of values. A call after the
// last fails.
func (b *MockBuilder[I, O]) ReturnsSequence(values ...O) {
	calls := 0
	b.WithFn(func(I) (O, error) {
		calls++
		if calls > len(values) {
			var zero O
			return zero, orcher.NewNonRetryableError("MockExhausted", fmt.Sprintf("the mock of %s has %d values and was called again", b.what, len(values)))
		}
		return values[calls-1], nil
	})
}

// FailsWith fails every call with err.
func (b *MockBuilder[I, O]) FailsWith(err error) {
	b.WithFn(func(I) (O, error) {
		var zero O
		return zero, err
	})
}

// WithFn answers each call with what f returns.
func (b *MockBuilder[I, O]) WithFn(f func(I) (O, error)) {
	b.mock.answer = func(input []byte) ([]byte, error) {
		value, err := decode[I](input, "the input of "+b.what)
		if err != nil {
			return nil, orcher.NewNonRetryableError("InvalidInput", err.Error())
		}
		result, err := f(value)
		if err != nil {
			return nil, err
		}
		return runtime.Encode(result)
	}
}

// TaskCallCount is how many times a task was run, each retry included.
func (e *TestWorkflowEnvironment) TaskCallCount(task orcher.AnyTask) int {
	return len(e.mock("task ", task.Name()).calls)
}

// TaskCalls is the input of each run of a task, in order.
func (e *TestWorkflowEnvironment) TaskCalls[I, O any](task *orcher.TaskDef[I, O]) ([]I, error) {
	var inputs []I
	for _, data := range e.mock("task ", task.Name()).calls {
		input, err := decode[I](data, "the input of task "+task.Name())
		if err != nil {
			return nil, err
		}
		inputs = append(inputs, input)
	}
	return inputs, nil
}
