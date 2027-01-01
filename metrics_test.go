package orcher

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/orcher-io/sdk-go/internal/proto/host"
)

// fakeWire is a host with these measurements, or one that cannot say.
type fakeWire struct {
	metrics *host.WireMetrics
	asked   int
}

func (f *fakeWire) WireMetrics() ([]byte, error) {
	f.asked++
	if f.metrics == nil {
		return nil, errors.New("no answer")
	}
	return proto.Marshal(f.metrics)
}

func TestWireMetricsThroughAWorkersLife(t *testing.T) {
	const poll = "/orcher.v1.ExecutionService/PollTaskExecution"
	w := new(Worker)
	if got := w.WireMetrics(); got != nil {
		t.Errorf("before the worker runs: got %+v, want nil", got)
	}
	source := &fakeWire{metrics: &host.WireMetrics{
		Methods: map[string]*host.MethodMetrics{poll: {
			Calls: 7, StatusErrors: map[int32]uint64{14: 2}, TransportErrors: 1, Retries: 3,
			LatencyBuckets: []uint64{4, 2, 1}, LatencyTotalUs: 1500,
		}},
		Work: &host.WorkMetrics{
			Activations: 1, ActivationJournalEntries: 2, WorkflowReports: 3, WorkflowCommands: 4, WorkflowFailures: 5,
			Tasks: 6, TaskInputBytes: 7, TaskReports: 8, TaskResultBytes: 9, TaskFailures: 10,
		},
		LatencyBucketBoundsMs: []uint64{1, 5},
	}}
	want := &WireMetrics{
		Methods: map[string]MethodStats{poll: {
			Calls: 7, StatusErrors: map[int]uint64{14: 2}, TransportErrors: 1, Retries: 3,
			LatencyBuckets: []uint64{4, 2, 1}, LatencyTotal: 1500 * time.Microsecond,
		}},
		Work: WorkStats{
			Activations: 1, ActivationJournalEntries: 2, WorkflowReports: 3, WorkflowCommands: 4, WorkflowFailures: 5,
			Tasks: 6, TaskInputBytes: 7, TaskReports: 8, TaskResultBytes: 9, TaskFailures: 10,
		},
		LatencyBounds: []time.Duration{time.Millisecond, 5 * time.Millisecond},
	}
	expect := func(when string) {
		t.Helper()
		got := w.WireMetrics()
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s:\ngot  %+v\nwant %+v", when, got, want)
		}
		// What a caller does to its copy stays there.
		got.Methods[poll].LatencyBuckets[0] = 99
		delete(got.Methods, poll)
	}
	w.wire.start(source)
	expect("as it runs")
	expect("asked again")

	source.metrics.Work.Tasks, want.Work.Tasks = 60, 60
	w.wire.stop()
	asked := source.asked
	expect("stopped")
	if source.asked != asked {
		t.Error("the host was asked after it was stopped, when it may be freed")
	}
}

func TestWireMetricsOfAHostThatDoesNotAnswer(t *testing.T) {
	w := new(Worker)
	source := &fakeWire{metrics: &host.WireMetrics{Work: &host.WorkMetrics{Tasks: 5}}}
	w.wire.start(source)
	source.metrics = nil
	if got := w.WireMetrics(); got == nil || got.Work.Tasks != 5 {
		t.Errorf("got %+v, want what it last said", got)
	}
}
