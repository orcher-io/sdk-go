// Package bridge lets package orchertest run what package orcher defines,
// without either having to show how it does so.
package bridge

import (
	"context"

	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// Package orcher sets these. A definition is one of its WorkflowDef, TaskDef,
// ActorDef or OperationDef values.
var (
	// Answer runs an activation of a workflow, from the start of its code. It
	// returns what the code did and the state it then had.
	Answer func(workflow any, activation *kernel.RunActivation) (*kernel.RunActivationResult, map[string][]byte)
	// Workflow finds a workflow by name among those that the program defines
	// with a function, or returns nil.
	Workflow func(name string) any
	// Runs says whether a workflow is defined with a function.
	Runs func(workflow any) bool
	// RetryPolicy is an orcher.RetryPolicy as the protocols carry it.
	RetryPolicy func(policy any) *kernel.RetryPolicy
	// Failure is an error as the protocols carry it.
	Failure func(error) *kernel.Failure
	// Encode is a value as the SDK encodes it.
	Encode func(any) ([]byte, error)
	// TaskContext is an orcher.TaskContext for an assignment.
	TaskContext func(context.Context, *host.TaskAssignment, TaskHost) (taskContext any, cancel func())
	// RunTask runs a task's function on an encoded input.
	RunTask func(task, taskContext any, input []byte) ([]byte, error)
	// RunOperation runs an actor's operation.
	RunOperation func(ctx context.Context, actor any, operation *host.ActorOperation, h ActorHost) *host.ActorResult
)

// TaskHost is what a task needs of the worker it runs on.
type TaskHost interface {
	TaskCancelled(token []byte) (bool, error)
	Heartbeat(heartbeat []byte) ([]byte, error)
	AppendStream(append []byte) ([]byte, error)
}

// ActorHost is what an operation needs of the worker it runs on.
type ActorHost interface {
	AppendStream(append []byte) ([]byte, error)
	GetState(call []byte) ([]byte, error)
	SetState(call []byte) ([]byte, error)
	DeleteState(call []byte) ([]byte, error)
	ListStateKeys(call []byte) ([]byte, error)
}
