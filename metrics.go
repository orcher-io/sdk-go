package orcher

import (
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/orcher-io/sdk-go/internal/proto/host"
)

// WireMetrics is what a worker's calls to the engine have done since it
// started, and the work it ran. Every count only grows. The core that connects
// to the engine measures it, the same way for every language.
type WireMetrics struct {
	// Methods is each method of the engine that the worker has called, by its
	// gRPC path, such as "/orcher.v1.ExecutionService/PollTaskExecution".
	Methods map[string]MethodStats
	// Work is the work the worker handed to its code and reported back.
	Work WorkStats
	// LatencyBounds is the upper bound of each of MethodStats.LatencyBuckets
	// but the last, which has none.
	LatencyBounds []time.Duration
}

// MethodStats is what a worker measured of one method of the engine.
type MethodStats struct {
	// Calls counts the calls made, retries included.
	Calls uint64
	// StatusErrors counts the calls that the engine answered with an error, by
	// gRPC status code.
	StatusErrors map[int]uint64
	// TransportErrors counts the calls that failed before the engine answered.
	TransportErrors uint64
	// Retries counts the calls that repeated an earlier one.
	Retries uint64
	// LatencyBuckets counts the calls by how long the engine took to answer.
	// Each bucket has the calls that took at most its bound in
	// WireMetrics.LatencyBounds and longer than the one before; the last has
	// those that took longer than every bound.
	LatencyBuckets []uint64
	// LatencyTotal is how long all calls took together.
	LatencyTotal time.Duration
}

// WorkStats is the work a worker handed to its code and reported back.
type WorkStats struct {
	// Activations counts the times that a workflow's code was asked to go on,
	// and ActivationJournalEntries the entries of history that came with them.
	Activations, ActivationJournalEntries uint64
	// WorkflowReports counts the answers to those, WorkflowCommands the
	// commands in them, and WorkflowFailures the answers that were a failure.
	WorkflowReports, WorkflowCommands, WorkflowFailures uint64
	// Tasks counts the task attempts, and TaskInputBytes the size of their
	// inputs.
	Tasks, TaskInputBytes uint64
	// TaskReports counts the outcomes of those, TaskResultBytes the size of
	// their results, and TaskFailures the outcomes that were a failure.
	TaskReports, TaskResultBytes, TaskFailures uint64
}

// wireSource is a host that can be asked for its measurements.
type wireSource interface{ WireMetrics() ([]byte, error) }

// WireMetrics is what the worker measured of its calls to the engine, by
// method, and of the work it ran. It is nil until Run has started the worker,
// and stays as it was at the end once the worker has stopped. Every call
// returns a copy of its own.
func (w *Worker) WireMetrics() *WireMetrics {
	w.wire.mu.Lock()
	defer w.wire.mu.Unlock()
	w.wire.read()
	if w.wire.last == nil {
		return nil
	}
	return wireMetrics(w.wire.last)
}

// wireReader reads a host's measurements until the host is freed.
type wireReader struct {
	mu     sync.Mutex
	source wireSource
	last   *host.WireMetrics
}

// start begins to read a host that has started.
func (r *wireReader) start(source wireSource) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.source = source
	r.read()
}

// stop reads the host a last time. It is not asked again, so it can be freed.
func (r *wireReader) stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.read()
	r.source = nil
}

// read keeps what was read before if the host does not answer.
func (r *wireReader) read() {
	if r.source == nil {
		return
	}
	data, err := r.source.WireMetrics()
	if err != nil {
		return
	}
	var now host.WireMetrics
	if proto.Unmarshal(data, &now) == nil {
		r.last = &now
	}
}

func wireMetrics(m *host.WireMetrics) *WireMetrics {
	metrics := &WireMetrics{
		Methods:       make(map[string]MethodStats, len(m.GetMethods())),
		LatencyBounds: make([]time.Duration, len(m.GetLatencyBucketBoundsMs())),
	}
	for i, bound := range m.GetLatencyBucketBoundsMs() {
		metrics.LatencyBounds[i] = time.Duration(bound) * time.Millisecond
	}
	for path, method := range m.GetMethods() {
		errors := make(map[int]uint64, len(method.GetStatusErrors()))
		for code, n := range method.GetStatusErrors() {
			errors[int(code)] = n
		}
		metrics.Methods[path] = MethodStats{
			Calls:           method.GetCalls(),
			StatusErrors:    errors,
			TransportErrors: method.GetTransportErrors(),
			Retries:         method.GetRetries(),
			LatencyBuckets:  slices.Clone(method.GetLatencyBuckets()),
			LatencyTotal:    time.Duration(method.GetLatencyTotalUs()) * time.Microsecond,
		}
	}
	work := m.GetWork()
	metrics.Work = WorkStats{
		Activations:              work.GetActivations(),
		ActivationJournalEntries: work.GetActivationJournalEntries(),
		WorkflowReports:          work.GetWorkflowReports(),
		WorkflowCommands:         work.GetWorkflowCommands(),
		WorkflowFailures:         work.GetWorkflowFailures(),
		Tasks:                    work.GetTasks(),
		TaskInputBytes:           work.GetTaskInputBytes(),
		TaskReports:              work.GetTaskReports(),
		TaskResultBytes:          work.GetTaskResultBytes(),
		TaskFailures:             work.GetTaskFailures(),
	}
	return metrics
}
