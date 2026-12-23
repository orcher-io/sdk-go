package orcher

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/orcher-io/sdk-go/internal/proto/client"
	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

const (
	defaultStreamWait = time.Minute
	// maxStreamWait is the longest the engine lets one read wait.
	maxStreamWait = 5 * time.Minute
)

var errStreamName = errors.New("orcher: a stream needs a name")

// StreamWriter writes to one stream. Get one from TaskContext.Stream or
// ActorContext.Stream.
//
//	for token := range tokens {
//		if _, err := ctx.Stream("tokens").Write(token); err != nil {
//			return "", err
//		}
//	}
type StreamWriter struct {
	name   string
	append func([]byte) ([]byte, error)
	// writer says who writes.
	writer func(*host.StreamAppend)
	// cancelled is told that the engine asked the writer to stop.
	cancelled func()
}

// Name is the stream's name.
func (w *StreamWriter) Name() string { return w.name }

// Write appends a value and returns its offset in the stream. The stream is
// created by its first value. Each call is stored once: the worker sends a
// write that did not get through again.
func (w *StreamWriter) Write(value any) (offset uint64, err error) {
	if strings.TrimSpace(w.name) == "" {
		return 0, errStreamName
	}
	data, err := runtime.Encode(value)
	if err != nil {
		return 0, runtime.Named("a value of stream", w.name, err)
	}
	message := &host.StreamAppend{Chunks: []*host.StreamChunk{{Stream: w.name, Data: runtime.Payload(data)}}}
	w.writer(message)
	if data, err = proto.Marshal(message); err != nil {
		return 0, err
	}
	if data, err = w.append(data); err != nil {
		return 0, coreFailure(err)
	}
	var appended host.StreamAppended
	if err := proto.Unmarshal(data, &appended); err != nil {
		return 0, err
	}
	if appended.GetCancelRequested() && w.cancelled != nil {
		w.cancelled()
	}
	if len(appended.GetOffsets()) != 1 {
		return 0, fmt.Errorf("orcher: stream %q: the write was given no offset", w.name)
	}
	return appended.GetOffsets()[0], nil
}

// StreamChunk is one value read from a stream.
type StreamChunk struct {
	// Offset is where the value is in its stream, from 0.
	Offset uint64
	// Data is the value as it was written, as JSON.
	Data []byte
	// Attempt is the attempt of the task or operation that wrote it, from 1.
	// It tells when a retried writer started its output again.
	Attempt int
	// TaskID is the task that wrote it, or empty for an actor's operation.
	TaskID string
	// OperationID is the actor's operation that wrote it, or empty for a task.
	OperationID string
	// WrittenAt is when the engine stored it.
	WrittenAt time.Time
	// RunID is the workflow run whose stream it is, or empty for an actor's.
	RunID string
}

// Value is the value that was written.
func (c StreamChunk) Value[T any]() (T, error) {
	value, err := runtime.Decode[T](c.Data)
	if err != nil {
		return value, fmt.Errorf("orcher: the value at offset %d of a stream: %w", c.Offset, err)
	}
	return value, nil
}

// StreamReader reads one stream while it is written. Get one from
// WorkflowHandle.Stream or ActorRef.Stream.
//
//	for chunk, err := range handle.Stream("tokens").Chunks(ctx) {
//		if err != nil {
//			return err
//		}
//		token, err := chunk.Value[string]()
//		...
//	}
//
// It is not safe for use by several goroutines.
type StreamReader struct {
	client *Client
	name   string
	// workflow or actor is whose stream it is.
	workflow *client.WorkflowRef
	actor    *client.ActorRef
	oneRun   bool

	next     uint64
	first    uint64
	wait     time.Duration
	buffered []StreamChunk
	closed   bool
	err      error
}

// FromOffset starts reading at offset and not at 0, such as where an earlier
// reader stopped.
func (r *StreamReader) FromOffset(offset uint64) *StreamReader {
	r.next = offset
	return r
}

// Wait is how long one request to the engine waits for a new value before the
// reader asks again. The default is a minute, and the most is five.
func (r *StreamReader) Wait(d time.Duration) *StreamReader {
	if d <= 0 {
		r.err = fmt.Errorf("orcher: stream %q: Wait must be above zero, got %v", r.name, d)
	}
	r.wait = min(d, maxStreamWait)
	return r
}

// ThisRunOnly ends the stream with the run it reads first. By default a reader
// goes on with the run that continues it, when it is restarted or retried. It
// changes nothing for an actor's stream.
func (r *StreamReader) ThisRunOnly() *StreamReader {
	r.oneRun = true
	return r
}

// NextOffset is where the reader reads next. Keep it to go on from there later
// with FromOffset.
func (r *StreamReader) NextOffset() uint64 {
	if len(r.buffered) > 0 {
		return r.buffered[0].Offset
	}
	return r.next
}

// FirstAvailableOffset is the lowest offset the engine still held at the last
// read. What came before was trimmed.
func (r *StreamReader) FirstAvailableOffset() uint64 { return r.first }

// Next waits for the next value. ok is false once the stream has ended: a
// run's when the run has, one operation's when the operation has. The stream
// of a whole actor never ends.
func (r *StreamReader) Next(ctx context.Context) (chunk StreamChunk, ok bool, err error) {
	if r.err != nil {
		return chunk, false, r.err
	}
	if strings.TrimSpace(r.name) == "" {
		return chunk, false, errStreamName
	}
	for len(r.buffered) == 0 {
		if r.closed {
			return chunk, false, nil
		}
		if err := ctx.Err(); err != nil {
			return chunk, false, err
		}
		if err := r.read(ctx); err != nil {
			return chunk, false, err
		}
	}
	chunk = r.buffered[0]
	r.buffered = r.buffered[1:]
	return chunk, true, nil
}

// Chunks is every value from where the reader is, as they are written, until
// the stream ends. It ends early after an error, which it gives last.
func (r *StreamReader) Chunks(ctx context.Context) iter.Seq2[StreamChunk, error] {
	return func(yield func(StreamChunk, error) bool) {
		for {
			chunk, ok, err := r.Next(ctx)
			if err != nil {
				yield(StreamChunk{}, err)
				return
			}
			if !ok || !yield(chunk, nil) {
				return
			}
		}
	}
}

// read asks the engine once for what comes next.
func (r *StreamReader) read(ctx context.Context) error {
	request := &client.ReadStream{Stream: r.name, Offset: r.next, Wait: durationpb.New(r.wait)}
	if r.actor != nil {
		request.Owner = &client.ReadStream_Actor{Actor: r.actor}
	} else {
		request.Owner = &client.ReadStream_Workflow{Workflow: r.workflow}
	}
	answer, err := r.client.call(ctx, r.workflow.GetWorkflowId(), &client.ClientCall{Call: &client.ClientCall_ReadStream{ReadStream: request}})
	if err != nil {
		return err
	}
	read := answer.GetStreamChunks()
	r.take(read)
	return nil
}

// take keeps what one read got.
func (r *StreamReader) take(read *client.StreamChunks) {
	r.next, r.first = read.GetNextOffset(), read.GetFirstAvailableOffset()
	for _, c := range read.GetChunks() {
		chunk := StreamChunk{
			Offset:      c.GetOffset(),
			Data:        c.GetData(),
			Attempt:     int(c.GetAttempt()),
			TaskID:      c.GetTaskId(),
			OperationID: c.GetOperationId(),
			RunID:       read.GetRunId(),
		}
		if at := c.GetWrittenAt(); at != nil {
			chunk.WrittenAt = at.AsTime()
		}
		r.buffered = append(r.buffered, chunk)
	}
	if len(read.GetChunks()) > 0 || !read.GetClosed() {
		return
	}
	// The run ended and all of it was read.
	if successor := read.GetSuccessorRunId(); r.workflow != nil && !r.oneRun && successor != "" {
		r.workflow = &client.WorkflowRef{WorkflowId: r.workflow.GetWorkflowId(), RunId: successor}
		r.next = 0
		return
	}
	r.closed = true
}

// Stream reads a stream that the workflow's tasks write, from its start.
func (h *WorkflowHandle[O]) Stream(name string) *StreamReader {
	return &StreamReader{client: h.client, name: name, workflow: h.ref(), wait: defaultStreamWait}
}
