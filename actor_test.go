package orcher

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/orcher-io/sdk-go/internal/proto/client"
	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// fakeState is an actor's state, kept here.
type fakeState struct {
	fakeHost
	values map[string][]byte
	scope  *host.StateScope
	err    error
}

func answerState[T any, P interface {
	*T
	proto.Message
	GetScope() *host.StateScope
}](h *fakeState, data []byte, answer func(P) proto.Message) ([]byte, error) {
	if h.err != nil {
		return nil, h.err
	}
	call := P(new(T))
	if err := proto.Unmarshal(data, call); err != nil {
		return nil, err
	}
	h.scope = call.GetScope()
	return proto.Marshal(answer(call))
}

func (h *fakeState) GetState(data []byte) ([]byte, error) {
	return answerState(h, data, func(call *host.GetState) proto.Message {
		value, found := h.values[call.StateKey]
		return &host.StateEntry{Found: found, Value: value}
	})
}

func (h *fakeState) SetState(data []byte) ([]byte, error) {
	return answerState(h, data, func(call *host.SetState) proto.Message {
		h.values[call.StateKey] = call.Value
		return &host.StateWritten{}
	})
}

func (h *fakeState) DeleteState(data []byte) ([]byte, error) {
	return answerState(h, data, func(call *host.DeleteState) proto.Message {
		_, found := h.values[call.StateKey]
		delete(h.values, call.StateKey)
		return &host.StateDeleted{Deleted: found}
	})
}

func (h *fakeState) ListStateKeys(data []byte) ([]byte, error) {
	return answerState(h, data, func(call *host.ListStateKeys) proto.Message {
		keys := slices.DeleteFunc(slices.Sorted(maps.Keys(h.values)), func(key string) bool { return !strings.HasPrefix(key, call.Prefix) })
		return &host.StateKeys{Keys: keys}
	})
}

func TestAnOperationWorksOnItsActor(t *testing.T) {
	cart := Actor("cart")
	add := cart.Operation("add", func(ctx ActorContext, item string) (int, error) {
		n, err := ctx.State().Update("count", func(n int) int { return n + 1 })
		if err != nil {
			return 0, err
		}
		if offset, err := ctx.Stream("added").Write(item); err != nil || offset != 7 {
			return 0, fmt.Errorf("written at %d: %w", offset, err)
		}
		return n, ctx.State().Set("item/"+item, true)
	})
	cart.Operation("empty", func(ctx ActorContext, _ empty) (string, error) {
		had, err := ctx.State().Delete("count")
		if err != nil {
			return "", err
		}
		again, err := ctx.State().Delete("count")
		if err != nil {
			return "", err
		}
		return fmt.Sprint(had, again), ctx.State().ClearAll()
	})
	look := cart.SharedOperation("look", func(ctx SharedActorContext, _ empty) (string, error) {
		n, found, err := ctx.State().Get[int]("count")
		if err != nil {
			return "", err
		}
		exists, err := ctx.State().Exists("item/tea")
		if err != nil {
			return "", err
		}
		items, err := ctx.State().List("item/")
		return fmt.Sprint(ctx.ActorName(), " ", ctx.Key(), " ", n, found, exists, items), err
	})
	cart.Operation("panics", func(ActorContext, empty) (empty, error) { panic("a test panic") })
	elsewhere := cart.Operation[empty, empty]("elsewhere", nil)

	state := &fakeState{values: map[string][]byte{}}
	runner := newActorsRunner([]*ActorDef{cart}, state, quiet)
	do := func(operation, input string) string {
		result := runner.run(t.Context(), &host.ActorOperation{
			OperationId: "op", ExecutionId: "run", ActorName: "cart", Key: "user-1", Operation: operation, Payload: runtime.Payload([]byte(input)),
		})
		if result.OperationId != "op" || result.ExecutionId != "run" {
			t.Errorf("%s was handed back as %v", operation, result)
		}
		if failure := result.GetFailure(); failure != nil {
			return failure.GetErrorType() + ": " + failure.GetMessage()
		}
		return string(result.GetValue().GetData())
	}
	for _, c := range []struct{ operation, input, want string }{
		{look.Name(), "", `"cart user-1 0 false false []"`},
		{add.Name(), `"tea"`, "1"},
		{look.Name(), "", `"cart user-1 1 true true [item/tea]"`},
		{"empty", "", `"true false"`},
		{look.Name(), "", `"cart user-1 0 false false []"`},
		{elsewhere.Name(), "", `: this worker has no operation "elsewhere" on actor "cart"`},
		{"panics", "", ": operation panicked: a test panic"},
		{add.Name(), "7", "InvalidInput: "},
	} {
		if got := do(c.operation, c.input); got != c.want && !(c.want == "InvalidInput: " && strings.HasPrefix(got, c.want)) {
			t.Errorf("%s(%s) gave %s, not %s", c.operation, c.input, got, c.want)
		}
	}
	want := &host.StateScope{ActorName: "cart", Key: "user-1", ExecutionId: "run", OperationId: "op"}
	if !proto.Equal(state.scope, want) {
		t.Errorf("the state was asked for %v", state.scope)
	}
	if by := state.appends[0].GetActorOperation(); by.GetOperationId() != "op" || by.GetExecutionId() != "run" {
		t.Errorf("the stream was written by %v", by)
	}
	state.err = errors.New("the engine is gone")
	if got := do(look.Name(), ""); !strings.Contains(got, "the engine is gone") {
		t.Errorf("without an engine: %s", got)
	}
}

func TestAWorkerChecksItsActors(t *testing.T) {
	nothing := Actor("nothing")
	twice := Actor("twice")
	run := func(ActorContext, empty) (empty, error) { return empty{}, nil }
	twice.Operation("same", run)
	twice.Operation("same", run)
	_, err := NewWorkerBuilder().TaskQueue("q").Actors(nothing, twice).Build(t.Context())
	if err == nil {
		t.Fatal("it was built")
	}
	for _, want := range []string{`actor "nothing", defined at `, `operation "twice.same" is defined twice`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("no %q in:\n%v", want, err)
		}
	}
	other := Actor("other").Operation("add", run)
	if err := (*Client)(nil).Actor(twice, "key").Send(t.Context(), other, empty{}); err == nil || !strings.Contains(err.Error(), `is of actor "other"`) {
		t.Errorf("another actor's operation: %v", err)
	}
}

func TestATaskWritesAStream(t *testing.T) {
	h := &fakeHost{cancel: true}
	outcome := runTask(t, h, Task("streams", func(ctx TaskContext, _ empty) (uint64, error) {
		if _, err := ctx.Stream(" ").Write(1); err == nil {
			return 0, errors.New("a stream needs no name")
		}
		if _, err := ctx.Stream("tokens").Write(func() {}); err == nil {
			return 0, errors.New("a function was written")
		}
		offset, err := ctx.Stream("tokens").Write("Good")
		if !ctx.IsCancelled() {
			return 0, errors.New("the engine's request to stop was lost")
		}
		if err != nil {
			return 0, err
		}
		return offset, nil
	}), &host.TaskAssignment{Token: []byte("token")})
	if string(outcome.GetValue().GetData()) != "7" {
		t.Errorf("got %v", outcome)
	}
	if len(h.appends) != 1 || string(h.appends[0].GetTaskToken()) != "token" ||
		len(h.appends[0].Chunks) != 1 || !proto.Equal(h.appends[0].Chunks[0], &host.StreamChunk{Stream: "tokens", Data: runtime.Payload([]byte(`"Good"`))}) {
		t.Errorf("it wrote %v", h.appends)
	}
}

func TestAReaderFollowsTheRunThatContinues(t *testing.T) {
	read := func(closed bool, next uint64, successor string, values ...string) *client.StreamChunks {
		answer := &client.StreamChunks{Closed: closed, NextOffset: next, SuccessorRunId: successor, RunId: "a"}
		for i, value := range values {
			answer.Chunks = append(answer.Chunks, &client.StreamChunkRead{Offset: next - uint64(len(values)-i), Data: []byte(value)})
		}
		return answer
	}
	handle := &WorkflowHandle[empty]{workflowID: "w"}
	reader := handle.Stream("tokens").FromOffset(3)
	reader.take(read(true, 5, "b", `"x"`, `"y"`))
	if reader.closed || reader.NextOffset() != 3 {
		t.Errorf("before its values are taken: closed %v, next %d", reader.closed, reader.NextOffset())
	}
	chunk, ok, err := reader.Next(t.Context())
	if value, decoded := chunk.Value[string](); !ok || err != nil || value != "x" || decoded != nil || reader.NextOffset() != 4 {
		t.Errorf("got %q, %v, %v; next %d", value, ok, err, reader.NextOffset())
	}
	if _, err := chunk.Value[int](); err == nil {
		t.Error("a string was read as a number")
	}
	reader.buffered = nil
	reader.take(read(true, 5, "b"))
	if reader.closed || reader.workflow.GetRunId() != "b" || reader.NextOffset() != 0 {
		t.Errorf("it did not go on: %+v", reader)
	}
	reader.take(read(true, 0, ""))
	if _, ok, err := reader.Next(t.Context()); ok || err != nil {
		t.Errorf("after the end: %v, %v", ok, err)
	}
	one := handle.Stream("tokens").ThisRunOnly()
	one.take(read(true, 0, "b"))
	if !one.closed {
		t.Error("it went on past the one run")
	}
	for _, bad := range []*StreamReader{handle.Stream(""), handle.Stream("x").Wait(0)} {
		if _, _, err := bad.Next(t.Context()); err == nil {
			t.Error("it was read")
		}
	}
}
