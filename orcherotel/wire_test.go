package orcherotel

import (
	"fmt"
	"strings"
	"testing"
	"time"

	orcher "github.com/orcher-io/sdk-go"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type measured struct{ metrics *orcher.WireMetrics }

func (m *measured) WireMetrics() *orcher.WireMetrics { return m.metrics }

func collectWire(t *testing.T, reader metric.Reader) map[string]string {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, s := range data.ScopeMetrics {
		for _, m := range s.Metrics {
			name := strings.TrimPrefix(m.Name, prefix+"wire.")
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range d.DataPoints {
					got[key(name, d.IsMonotonic, p)] = fmt.Sprint(p.Value, m.Unit)
				}
			case metricdata.Sum[float64]:
				for _, p := range d.DataPoints {
					got[key(name, d.IsMonotonic, p)] = fmt.Sprint(p.Value, m.Unit)
				}
			}
		}
	}
	return got
}

func key[N int64 | float64](name string, grows bool, p metricdata.DataPoint[N]) string {
	for _, a := range p.Attributes.ToSlice() {
		name += " " + a.Value.AsString()
	}
	if !grows {
		name += " (not a counter)"
	}
	return name
}

func TestWireMetricsAreReported(t *testing.T) {
	reader := metric.NewManualReader()
	options := MetricsOptions{MeterProvider: metric.NewMeterProvider(metric.WithReader(reader))}
	first, second := &measured{}, &measured{}
	for _, m := range []*measured{first, second} {
		if _, err := reportWire(m, options); err != nil {
			t.Fatal(err)
		}
	}
	if got := collectWire(t, reader); len(got) != 0 {
		t.Errorf("before a worker runs: %v", got)
	}

	const poll = "/orcher.v1.ExecutionService/PollTaskExecution"
	first.metrics = &orcher.WireMetrics{
		Methods: map[string]orcher.MethodStats{poll: {
			Calls: 7, StatusErrors: map[int]uint64{14: 2, 99: 1}, TransportErrors: 1, Retries: 3, LatencyTotal: 1500 * time.Millisecond,
		}},
		Work: orcher.WorkStats{
			Activations: 1, ActivationJournalEntries: 2, WorkflowReports: 3, WorkflowCommands: 4, WorkflowFailures: 5,
			Tasks: 6, TaskInputBytes: 7, TaskReports: 8, TaskResultBytes: 9, TaskFailures: 10,
		},
	}
	want := map[string]string{
		"calls orcher.v1.ExecutionService/PollTaskExecution":    "7",
		"retries orcher.v1.ExecutionService/PollTaskExecution":  "3",
		"duration orcher.v1.ExecutionService/PollTaskExecution": "1.5s",
		"activations":       "1",
		"journal_entries":   "2",
		"workflow.reports":  "3",
		"workflow.commands": "4",
		"workflow.failures": "5",
		"tasks":             "6",
		"task.input.size":   "7By",
		"task.reports":      "8",
		"task.result.size":  "9By",
		"task.failures":     "10",
	}
	for _, kind := range []string{"UNAVAILABLE 2", "99 1", "transport 1"} {
		kind, n, _ := strings.Cut(kind, " ")
		want["errors "+kind+" orcher.v1.ExecutionService/PollTaskExecution"] = n
	}
	for range 2 {
		if got := collectWire(t, reader); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("got  %v\nwant %v", got, want)
		}
	}

	second.metrics = first.metrics
	got := collectWire(t, reader)
	if got["tasks"] != "12" || got["calls orcher.v1.ExecutionService/PollTaskExecution"] != "14" {
		t.Errorf("two workers are not added up: %v", got)
	}
}

func TestAnUnregisteredWorkerIsNotReported(t *testing.T) {
	reader := metric.NewManualReader()
	registration, err := reportWire(&measured{&orcher.WireMetrics{Work: orcher.WorkStats{Tasks: 1}}},
		MetricsOptions{MeterProvider: metric.NewMeterProvider(metric.WithReader(reader))})
	if err != nil {
		t.Fatal(err)
	}
	if got := collectWire(t, reader); got["tasks"] != "1" {
		t.Fatalf("got %v", got)
	}
	if err := registration.Unregister(); err != nil {
		t.Fatal(err)
	}
	if got := collectWire(t, reader); len(got) != 0 {
		t.Errorf("got %v", got)
	}
}
