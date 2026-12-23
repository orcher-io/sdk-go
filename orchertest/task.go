package orchertest

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	orcher "github.com/orcher-io/sdk-go"
	"github.com/orcher-io/sdk-go/internal/bridge"
	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// TestTaskContext makes the context to test a task with:
//
//	ctx, probe := orchertest.NewTestTaskContext().Attempt(2).Build()
//	receipt, err := orchertest.RunTask(ctx, Charge, order)
type TestTaskContext struct {
	ctx        context.Context
	assignment *host.TaskAssignment
}

// NewTestTaskContext starts from workflow "test-workflow", run "test-run", task
// "test-task" and the first attempt.
func NewTestTaskContext() *TestTaskContext {
	return &TestTaskContext{context.Background(), &host.TaskAssignment{
		Token:   []byte("test"),
		TaskId:  "test-task",
		Run:     &kernel.RunRef{WorkflowId: "test-workflow", RunId: "test-run", TaskQueue: "test", Namespace: "default"},
		Attempt: 1,
	}}
}

// Context is what the task's context comes from, such as t.Context().
func (c *TestTaskContext) Context(ctx context.Context) *TestTaskContext {
	c.ctx = ctx
	return c
}

// WorkflowID is the id of the workflow that called the task.
func (c *TestTaskContext) WorkflowID(id string) *TestTaskContext {
	c.assignment.Run.WorkflowId = id
	return c
}

// RunID is the id of the run that called the task.
func (c *TestTaskContext) RunID(id string) *TestTaskContext {
	c.assignment.Run.RunId = id
	return c
}

// TaskID is the task's id in its run.
func (c *TestTaskContext) TaskID(id string) *TestTaskContext {
	c.assignment.TaskId = id
	return c
}

// Attempt is which attempt it is, from 1.
func (c *TestTaskContext) Attempt(attempt int) *TestTaskContext {
	c.assignment.Attempt = uint32(max(attempt, 1))
	return c
}

// HeartbeatTimeout is what the task sees as its heartbeat timeout. Nothing
// enforces it in a test.
func (c *TestTaskContext) HeartbeatTimeout(d time.Duration) *TestTaskContext {
	c.assignment.HeartbeatTimeout = durationpb.New(d)
	return c
}

// Build makes the context and the probe that sees what the task does with it.
func (c *TestTaskContext) Build() (orcher.TaskContext, *TaskProbe) {
	probe := &TaskProbe{}
	ctx, cancel := bridge.TaskContext(c.ctx, proto.CloneOf(c.assignment), &probe.host)
	probe.cancel = cancel
	return ctx.(orcher.TaskContext), probe
}

// RunTask runs a task's function. One that is a method is called itself,
// with the context.
func RunTask[I, O any](ctx orcher.TaskContext, task *orcher.TaskDef[I, O], input I) (O, error) {
	var zero O
	data, err := runtime.Encode(input)
	if err != nil {
		return zero, fmt.Errorf("orchertest: the input of task %q: %w", task.Name(), err)
	}
	result, err := bridge.RunTask(task, ctx, data)
	if err != nil {
		return zero, err
	}
	return decode[O](result, "the result of task "+task.Name())
}

// TaskProbe sees what a task did with its context, and cancels it.
type TaskProbe struct {
	host   taskHost
	cancel func()
}

// Cancel asks the task to stop, as when its workflow is cancelled.
func (p *TaskProbe) Cancel() {
	p.host.mu.Lock()
	p.host.cancelled = true
	p.host.mu.Unlock()
	p.cancel()
}

// IsCancelled says whether Cancel was called.
func (p *TaskProbe) IsCancelled() bool {
	p.host.mu.Lock()
	defer p.host.mu.Unlock()
	return p.host.cancelled
}

// HeartbeatCount is how many heartbeats the task sent.
func (p *TaskProbe) HeartbeatCount() int {
	p.host.mu.Lock()
	defer p.host.mu.Unlock()
	return p.host.heartbeats
}

// HeartbeatDetails is the details of each heartbeat that had some, in order.
func (p *TaskProbe) HeartbeatDetails[T any]() ([]T, error) {
	p.host.mu.Lock()
	defer p.host.mu.Unlock()
	return decodeAll[T](p.host.details, "heartbeat details")
}

// StreamValues is what the task wrote to a stream, in order.
func (p *TaskProbe) StreamValues[T any](stream string) ([]T, error) {
	return p.host.values[T](stream)
}

func decodeAll[T any](encoded [][]byte, what string) ([]T, error) {
	var values []T
	for _, data := range encoded {
		value, err := decode[T](data, what)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, nil
}

// streams keeps what is written to streams, by name.
type streams struct {
	mu      sync.Mutex
	written map[string][][]byte
}

func (s *streams) AppendStream(data []byte) ([]byte, error) {
	var written host.StreamAppend
	if err := proto.Unmarshal(data, &written); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.written == nil {
		s.written = make(map[string][][]byte)
	}
	var answer host.StreamAppended
	for _, chunk := range written.GetChunks() {
		name := streamName(chunk.GetStream())
		answer.Offsets = append(answer.Offsets, uint64(len(s.written[name])))
		s.written[name] = append(s.written[name], slices.Clone(chunk.GetData().GetData()))
	}
	return proto.Marshal(&answer)
}

func streamName(name string) string {
	if name == "" {
		return "default"
	}
	return name
}

func (s *streams) values[T any](stream string) ([]T, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return decodeAll[T](s.written[streamName(stream)], "the stream "+stream)
}

// taskHost is the worker that a task under test runs on.
type taskHost struct {
	streams
	cancelled  bool
	heartbeats int
	details    [][]byte
}

func (h *taskHost) TaskCancelled([]byte) (bool, error) { return false, nil }

func (h *taskHost) Heartbeat(data []byte) ([]byte, error) {
	var heartbeat host.TaskHeartbeat
	if err := proto.Unmarshal(data, &heartbeat); err != nil {
		return nil, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.heartbeats++
	if heartbeat.GetDetails() != nil {
		h.details = append(h.details, slices.Clone(heartbeat.GetDetails().GetData()))
	}
	return proto.Marshal(&host.HeartbeatAnswer{})
}
