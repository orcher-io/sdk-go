package orchertest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	orcher "github.com/orcher-io/sdk-go"
	"github.com/orcher-io/sdk-go/internal/bridge"
	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// TestActor is one actor in memory, which keeps its state between operations:
//
//	cart := orchertest.NewTestActor(Cart, "user-1")
//	count, err := cart.Invoke(AddItem, "tea")
type TestActor struct {
	actor *orcher.ActorDef
	key   string
	host  actorHost
	calls int
}

// NewTestActor makes the actor that has key, with no state.
func NewTestActor(actor *orcher.ActorDef, key string) *TestActor {
	return &TestActor{actor: actor, key: key, host: actorHost{state: make(map[string][]byte)}}
}

// Invoke runs an operation on the actor. Operations run one at a time.
func (a *TestActor) Invoke[I, O any](operation *orcher.OperationDef[I, O], input I) (O, error) {
	var zero O
	data, err := runtime.Encode(input)
	if err != nil {
		return zero, fmt.Errorf("orchertest: the input of operation %q: %w", operation.Name(), err)
	}
	a.calls++
	result := bridge.RunOperation(context.Background(), a.actor, &host.ActorOperation{
		OperationId: fmt.Sprintf("test-operation-%d", a.calls),
		ExecutionId: fmt.Sprintf("test-execution-%d", a.calls),
		ActorName:   a.actor.Name(),
		Key:         a.key,
		Operation:   operation.Name(),
		Payload:     payload(data),
	}, &a.host)
	if failure := result.GetFailure(); failure != nil {
		return zero, errors.New(failure.GetMessage())
	}
	return decode[O](result.GetValue().GetData(), "the result of operation "+operation.Name())
}

// GetState reads what the actor keeps under key.
func (a *TestActor) GetState[T any](key string) (value T, found bool, err error) {
	a.host.mu.Lock()
	defer a.host.mu.Unlock()
	data, found := a.host.state[key]
	value, err = decode[T](data, "the state "+key)
	return value, found, err
}

// SetState has the actor keep value under key, for a test that starts from
// there.
func (a *TestActor) SetState(key string, value any) error {
	data, err := runtime.Encode(value)
	if err != nil {
		return fmt.Errorf("orchertest: the state %q: %w", key, err)
	}
	a.host.mu.Lock()
	defer a.host.mu.Unlock()
	a.host.state[key] = data
	return nil
}

// StreamValues is what the actor's operations wrote to a stream, in order.
func (a *TestActor) StreamValues[T any](stream string) ([]T, error) {
	return a.host.values[T](stream)
}

// actorHost is the worker that an actor under test runs on.
type actorHost struct {
	streams
	state map[string][]byte
}

// answer answers a call on the state.
func (h *actorHost) answer(data []byte, call proto.Message, answer func() proto.Message) ([]byte, error) {
	if err := proto.Unmarshal(data, call); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return proto.Marshal(answer())
}

func (h *actorHost) GetState(data []byte) ([]byte, error) {
	var call host.GetState
	return h.answer(data, &call, func() proto.Message {
		value, found := h.state[call.GetStateKey()]
		return &host.StateEntry{Found: found, Value: value}
	})
}

func (h *actorHost) SetState(data []byte) ([]byte, error) {
	var call host.SetState
	return h.answer(data, &call, func() proto.Message {
		h.state[call.GetStateKey()] = call.GetValue()
		return &host.StateWritten{}
	})
}

func (h *actorHost) DeleteState(data []byte) ([]byte, error) {
	var call host.DeleteState
	return h.answer(data, &call, func() proto.Message {
		_, found := h.state[call.GetStateKey()]
		delete(h.state, call.GetStateKey())
		return &host.StateDeleted{Deleted: found}
	})
}

func (h *actorHost) ListStateKeys(data []byte) ([]byte, error) {
	var call host.ListStateKeys
	return h.answer(data, &call, func() proto.Message {
		keys := slices.DeleteFunc(slices.Sorted(maps.Keys(h.state)), func(key string) bool {
			return !strings.HasPrefix(key, call.GetPrefix())
		})
		return &host.StateKeys{Keys: keys}
	})
}
