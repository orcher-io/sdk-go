package orcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/orcher-io/sdk-go/internal/core"
	"github.com/orcher-io/sdk-go/internal/proto/client"
	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// ActorDef is an actor: a kind of thing that has a key and state of its own,
// such as a user's shopping cart, and operations that work on it.
type ActorDef struct {
	name string
	site string

	mu         sync.Mutex
	operations []*operationDefinition
}

// operationDefinition is an operation without its types.
type operationDefinition struct {
	actor *ActorDef
	name  string
	site  string
	mode  host.ActorMode
	// run is nil when the definition was given no function.
	run func(call *actorCall, input []byte, within []around[SharedActorContext]) ([]byte, error)
}

// Actor defines an actor and registers it, so that a worker in this program
// runs its operations:
//
//	var ShoppingCart = orcher.Actor("ShoppingCart")
//
//	var AddItem = ShoppingCart.Operation("add_item",
//		func(ctx orcher.ActorContext, item Item) (int, error) {
//			items, _, err := ctx.State().Get[[]Item]("items")
//			if err != nil {
//				return 0, err
//			}
//			items = append(items, item)
//			return len(items), ctx.State().Set("items", items)
//		})
func Actor(name string) *ActorDef {
	d := &ActorDef{name: name, site: runtime.CallSite()}
	definitions.addActor(d)
	return d
}

// Name is the name the engine knows the actor by.
func (a *ActorDef) Name() string { return a.name }

func (a *ActorDef) add(d *operationDefinition) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.operations = append(a.operations, d)
}

// runs is the operations this program has the functions of.
func (a *ActorDef) runs() []*operationDefinition {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(a.operations), func(d *operationDefinition) bool { return d.run == nil })
}

// OperationDef is an operation on an actor, taking an I and returning an O.
type OperationDef[I, O any] struct{ definition *operationDefinition }

// Name is the name the engine knows the operation by.
func (o *OperationDef[I, O]) Name() string { return o.definition.name }

// Operation defines an operation that runs alone on its actor: no other
// operation with the same key runs meanwhile, so it can read the actor's state
// and then change it. With a nil function the operation is one that another
// program runs, in Go or not.
func (a *ActorDef) Operation[I, O any](name string, f func(ActorContext, I) (O, error)) *OperationDef[I, O] {
	d := &operationDefinition{actor: a, name: name, site: runtime.CallSite(), mode: host.ActorMode_ACTOR_MODE_EXCLUSIVE}
	if f != nil {
		d.run = operationRunner(a.name+"."+name, func(ctx SharedActorContext, input I) (O, error) {
			return f(ActorContext(ctx), input)
		})
	}
	a.add(d)
	return &OperationDef[I, O]{d}
}

// SharedOperation defines an operation that only reads its actor's state, and
// so may run at the same time as others like it.
func (a *ActorDef) SharedOperation[I, O any](name string, f func(SharedActorContext, I) (O, error)) *OperationDef[I, O] {
	d := &operationDefinition{actor: a, name: name, site: runtime.CallSite(), mode: host.ActorMode_ACTOR_MODE_SHARED}
	if f != nil {
		d.run = operationRunner(a.name+"."+name, f)
	}
	a.add(d)
	return &OperationDef[I, O]{d}
}

func operationRunner[I, O any](name string, f func(SharedActorContext, I) (O, error)) func(*actorCall, []byte, []around[SharedActorContext]) ([]byte, error) {
	return func(call *actorCall, input []byte, within []around[SharedActorContext]) ([]byte, error) {
		return invoke("operation", name, SharedActorContext{Context: call.ctx, call: call}, input, within, f)
	}
}

// actorHost is what running an actor's operation needs of the worker's host.
type actorHost interface {
	AppendStream(append []byte) ([]byte, error)
	GetState(call []byte) ([]byte, error)
	SetState(call []byte) ([]byte, error)
	DeleteState(call []byte) ([]byte, error)
	ListStateKeys(call []byte) ([]byte, error)
}

var _ actorHost = (*core.Host)(nil)

// actorCall is an operation this worker is running.
type actorCall struct {
	ctx       context.Context
	operation *host.ActorOperation
	host      actorHost
	log       *slog.Logger
}

// ActorContext is the context an operation runs with. It is an ordinary
// context.Context, which ends when the worker is stopping and its grace time
// is over.
type ActorContext struct {
	context.Context
	call *actorCall
}

// ActorName is the name the actor is defined under.
func (c ActorContext) ActorName() string { return c.call.operation.GetActorName() }

// Key is which of the actors of its kind this one is.
func (c ActorContext) Key() string { return c.call.operation.GetKey() }

// OperationName is the name of the operation that runs.
func (c ActorContext) OperationName() string { return c.call.operation.GetOperation() }

// ExecutionID is the id of this run of the operation.
func (c ActorContext) ExecutionID() string { return c.call.operation.GetExecutionId() }

// Logger logs with the actor's name, key and operation.
func (c ActorContext) Logger() *slog.Logger { return c.call.log }

// State is the actor's state.
func (c ActorContext) State() *State { return &State{ReadState{c.call}} }

// Stream is a stream of this actor, to write to as the operation goes, such as
// a model's tokens for a conversation. Clients read it with ActorRef.Stream.
func (c ActorContext) Stream(name string) *StreamWriter {
	return &StreamWriter{
		name:   name,
		append: c.call.host.AppendStream,
		writer: func(append *host.StreamAppend) {
			append.Writer = &host.StreamAppend_ActorOperation{ActorOperation: &host.ActorOperationRef{
				OperationId: c.call.operation.GetOperationId(),
				ExecutionId: c.call.operation.GetExecutionId(),
			}}
		},
	}
}

// SharedActorContext is the context a shared operation runs with. Its state
// can only be read.
type SharedActorContext struct {
	context.Context
	call *actorCall
}

// ActorName is the name the actor is defined under.
func (c SharedActorContext) ActorName() string { return c.call.operation.GetActorName() }

// Key is which of the actors of its kind this one is.
func (c SharedActorContext) Key() string { return c.call.operation.GetKey() }

// OperationName is the name of the operation that runs.
func (c SharedActorContext) OperationName() string { return c.call.operation.GetOperation() }

// ExecutionID is the id of this run of the operation.
func (c SharedActorContext) ExecutionID() string { return c.call.operation.GetExecutionId() }

// Logger logs with the actor's name, key and operation.
func (c SharedActorContext) Logger() *slog.Logger { return c.call.log }

// State is the actor's state.
func (c SharedActorContext) State() *ReadState { return &ReadState{c.call} }

// ReadState reads an actor's state, which the engine keeps.
type ReadState struct{ call *actorCall }

func (s *ReadState) scope() *host.StateScope {
	operation := s.call.operation
	return &host.StateScope{
		ActorName:   operation.GetActorName(),
		Key:         operation.GetKey(),
		ExecutionId: operation.GetExecutionId(),
		OperationId: operation.GetOperationId(),
	}
}

// access makes one call about the state. key is what it is about, for errors.
func access(key string, make func([]byte) ([]byte, error), call, answer proto.Message) error {
	data, err := proto.Marshal(call)
	if err == nil {
		data, err = make(data)
	}
	if err != nil {
		return runtime.Named("the actor's state", key, coreFailure(err))
	}
	return proto.Unmarshal(data, answer)
}

func (s *ReadState) entry(key string) (*host.StateEntry, error) {
	var entry host.StateEntry
	err := access(key, s.call.host.GetState, &host.GetState{Scope: s.scope(), StateKey: key}, &entry)
	return &entry, err
}

// Get is the value kept under key. found is false when there is none.
func (s *ReadState) Get[T any](key string) (value T, found bool, err error) {
	entry, err := s.entry(key)
	if err != nil || len(entry.GetValue()) == 0 {
		return value, false, err
	}
	if value, err = runtime.Decode[T](entry.GetValue()); err != nil {
		return value, true, runtime.Named("the actor's state", key, err)
	}
	return value, true, nil
}

// Exists says whether there is a value under key.
func (s *ReadState) Exists(key string) (bool, error) {
	entry, err := s.entry(key)
	return len(entry.GetValue()) > 0, err
}

// List is the keys that start with prefix, or every key when it is empty.
func (s *ReadState) List(prefix string) ([]string, error) {
	var keys host.StateKeys
	err := access(prefix, s.call.host.ListStateKeys, &host.ListStateKeys{Scope: s.scope(), Prefix: prefix}, &keys)
	return keys.GetKeys(), err
}

// State reads and changes an actor's state, which the engine keeps. Each
// change is kept as it is made, also when the operation then fails.
type State struct{ ReadState }

// Set keeps a value under key.
func (s *State) Set(key string, value any) error {
	data, err := runtime.Encode(value)
	if err != nil {
		return runtime.Named("the actor's state", key, err)
	}
	return access(key, s.call.host.SetState, &host.SetState{Scope: s.scope(), StateKey: key, Value: data}, &host.StateWritten{})
}

// Update changes the value under key with f, which is given the zero T when
// there is none, and returns the new value.
func (s *State) Update[T any](key string, f func(T) T) (T, error) {
	value, _, err := s.Get[T](key)
	if err != nil {
		return value, err
	}
	value = f(value)
	return value, s.Set(key, value)
}

// Delete removes the value under key and says whether there was one.
func (s *State) Delete(key string) (bool, error) {
	var deleted host.StateDeleted
	err := access(key, s.call.host.DeleteState, &host.DeleteState{Scope: s.scope(), StateKey: key}, &deleted)
	return deleted.GetDeleted(), err
}

// ClearAll removes every value.
func (s *State) ClearAll() error {
	keys, err := s.List("")
	if err != nil {
		return err
	}
	for _, key := range keys {
		if _, err := s.Delete(key); err != nil {
			return err
		}
	}
	return nil
}

// actorsRunner runs operations on actors.
type actorsRunner struct {
	// operations is by actor and then by operation.
	operations map[string]map[string]*operationDefinition
	host       actorHost
	log        *slog.Logger
	within     []around[SharedActorContext]
}

func newActorsRunner(actors []*ActorDef, running actorHost, log *slog.Logger) *actorsRunner {
	r := &actorsRunner{operations: make(map[string]map[string]*operationDefinition, len(actors)), host: running, log: log}
	for _, d := range actors {
		operations := make(map[string]*operationDefinition)
		for _, o := range d.runs() {
			operations[o.name] = o
		}
		r.operations[d.name] = operations
	}
	return r
}

// run runs one operation. ctx ends when the worker gives up on what it is
// running.
func (r *actorsRunner) run(ctx context.Context, operation *host.ActorOperation) *host.ActorResult {
	result := &host.ActorResult{OperationId: operation.GetOperationId(), ExecutionId: operation.GetExecutionId()}
	d := r.operations[operation.GetActorName()][operation.GetOperation()]
	if d == nil {
		result.Result = &host.ActorResult_Failure{Failure: &kernel.Failure{
			Message: fmt.Sprintf("this worker has no operation %q on actor %q", operation.GetOperation(), operation.GetActorName()),
			Code:    kernel.FailureCode_FAILURE_CODE_APPLICATION,
		}}
		return result
	}
	ctx, done := context.WithCancel(ctx)
	defer done()
	call := &actorCall{
		ctx:       ctx,
		operation: operation,
		host:      r.host,
		log: r.log.With("actor", operation.GetActorName(), "key", operation.GetKey(),
			"operation", operation.GetOperation(), "execution_id", operation.GetExecutionId()),
	}
	value, err := runtime.Guarded("operation", call.log, func() ([]byte, error) {
		return d.run(call, operation.GetPayload().GetData(), r.within)
	})
	if err != nil {
		result.Result = &host.ActorResult_Failure{Failure: failureOf(err)}
	} else {
		result.Result = &host.ActorResult_Value{Value: runtime.Payload(value)}
	}
	return result
}

// ActorRef is one actor, for a client to call.
type ActorRef struct {
	client *Client
	actor  *ActorDef
	key    string
}

// Actor is the actor of a kind that has this key. An actor needs no creating:
// it has no state until an operation gives it some.
//
//	n, err := client.Actor(ShoppingCart, "user-123").Invoke(ctx, AddItem, item)
func (c *Client) Actor(actor *ActorDef, key string) *ActorRef {
	return &ActorRef{client: c, actor: actor, key: key}
}

// Key is the actor's key.
func (a *ActorRef) Key() string { return a.key }

// Invoke runs an operation on the actor and returns its result. The operation
// may take as long as ctx allows, or the engine's default when ctx has no
// deadline.
func (a *ActorRef) Invoke[I, O any](ctx context.Context, operation *OperationDef[I, O], input I) (O, error) {
	var zero O
	name := a.actor.name + "." + operation.definition.name
	data, err := a.invoke(ctx, operation.definition, name, input)
	if err != nil {
		return zero, err
	}
	result, err := runtime.Decode[O](data)
	if err != nil {
		return zero, runtime.Named("the result of operation", name, err)
	}
	return result, nil
}

// Send is Invoke for an operation whose result is not needed. It waits for the
// operation too, and returns its failure.
func (a *ActorRef) Send[I, O any](ctx context.Context, operation *OperationDef[I, O], input I) error {
	_, err := a.invoke(ctx, operation.definition, a.actor.name+"."+operation.definition.name, input)
	return err
}

func (a *ActorRef) invoke(ctx context.Context, operation *operationDefinition, name string, input any) ([]byte, error) {
	if operation.actor != a.actor {
		return nil, fmt.Errorf("orcher: operation %q is of actor %q, not %q", operation.name, operation.actor.name, a.actor.name)
	}
	data, err := runtime.Encode(input)
	if err != nil {
		return nil, runtime.Named("the input of operation", name, err)
	}
	invoke := &client.InvokeActor{ActorName: a.actor.name, Key: a.key, Operation: operation.name, Payload: data, OperationTimeout: timeLeft(ctx)}
	answer, err := a.client.call(ctx, "", &client.ClientCall{Call: &client.ClientCall_InvokeActor{InvokeActor: invoke}})
	if failed, ok := errors.AsType[*WorkflowError](err); ok {
		// The core has one kind of error for all code that failed.
		return nil, &ClientError{Code: failed.Code, Message: failed.Message}
	}
	if err != nil {
		return nil, err
	}
	return answer.GetValue(), nil
}

// Stream reads a stream that the actor's operations write, from its start. It
// goes on across operations, so it never ends.
func (a *ActorRef) Stream(name string) *StreamReader { return a.OperationStream(name, "") }

// OperationStream reads what one operation writes to a stream, and ends when
// the operation has. The id is StreamChunk.OperationID.
func (a *ActorRef) OperationStream(name, operationID string) *StreamReader {
	return &StreamReader{
		client: a.client,
		name:   name,
		actor:  &client.ActorRef{ActorName: a.actor.name, Key: a.key, OperationId: operationID},
		wait:   defaultStreamWait,
	}
}
