package orcherotel

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	orcher "github.com/orcher-io/sdk-go"
	"github.com/orcher-io/sdk-go/orchertest"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

var _ sdktrace.IDGenerator = NewIDGenerator()

// around is a workflow that runs f within an interceptor. The test environment
// starts its code over each time it goes on, as a new worker does.
func around(name string, i orcher.Interceptor, f func(*orcher.WorkflowContext, string) (string, error)) *orcher.WorkflowDef[string, string] {
	return orcher.Workflow(name, func(ctx *orcher.WorkflowContext, input string) (string, error) {
		result, err := i.Workflow(ctx, input, func(ctx *orcher.WorkflowContext, input any) (any, error) { return f(ctx, input.(string)) })
		if err != nil {
			return "", err
		}
		return result.(string), nil
	})
}

func newEnvironment() *orchertest.TestWorkflowEnvironment {
	env := orchertest.NewTestWorkflowEnvironment()
	env.SetCurrentTime(time.Now())
	return env
}

// sleeper waits three times and then does as its input says.
func sleeper(ctx *orcher.WorkflowContext, input string) (string, error) {
	for range 3 {
		if err := ctx.Sleep(time.Millisecond); err != nil {
			return "", err
		}
	}
	switch input {
	case "fail":
		return "", errors.New("odd")
	case "restart":
		return "", ctx.RestartFresh("go")
	case "cannot restart":
		return "", ctx.RestartFresh(func() {})
	}
	return input, nil
}

// runAll runs a workflow to each of its ends.
func runAll(t *testing.T, w *orcher.WorkflowDef[string, string]) {
	t.Helper()
	for _, input := range []string{"go", "fail", "restart", "cannot restart"} {
		result, err := newEnvironment().ExecuteWorkflow(w, input)
		if fails := input == "fail" || input == "cannot restart"; (err != nil) != fails {
			t.Fatalf("%s: %q, %v", input, result, err)
		}
	}
	handle, err := newEnvironment().StartWorkflow(w, "go", orcher.StartWorkflowOptions{})
	if err != nil {
		t.Fatal(err)
	}
	handle.Cancel()
	if _, err := handle.Result(); err == nil {
		t.Fatal("the cancelled workflow completed")
	}
}

func tracing(options TracingOptions, more ...sdktrace.TracerProviderOption) (orcher.Interceptor, *tracetest.SpanRecorder) {
	spans := tracetest.NewSpanRecorder()
	options.TracerProvider = sdktrace.NewTracerProvider(append(more, sdktrace.WithSpanProcessor(spans))...)
	return NewTracingInterceptor(options), spans
}

func attributes(span sdktrace.ReadOnlySpan) map[string]string {
	all := map[string]string{}
	for _, a := range span.Attributes() {
		all[string(a.Key)] = a.Value.String()
	}
	return all
}

func TestAWorkflowHasOneSpan(t *testing.T) {
	tracer, spans := tracing(TracingOptions{}, sdktrace.WithIDGenerator(NewIDGenerator()))
	runAll(t, around("traced", tracer, sleeper))
	var got []string
	for _, span := range spans.Ended() {
		a := attributes(span)
		traceID, spanID := idsOf(a["orcher.workflow.run_id"])
		if span.Name() != "workflow.traced" || a["orcher.workflow.type"] != "traced" || a["orcher.workflow.id"] == "" ||
			span.SpanContext().TraceID() != traceID || span.SpanContext().SpanID() != spanID || span.Parent().SpanID().IsValid() ||
			span.EndTime().Before(span.StartTime()) {
			t.Errorf("the span is %s %v in %v, under %v", span.Name(), a, span.SpanContext(), span.Parent())
		}
		got = append(got, a["orcher.outcome"]+" "+span.Status().Code.String())
	}
	// The run that restarts is followed by one that completes.
	want := []string{"completed Ok", "failed Error", "restarted_fresh Unset", "completed Ok", "failed Error", "cancelled Unset"}
	if !slices.Equal(got, want) {
		t.Errorf("the spans are %q, not %q", got, want)
	}
}

func TestATasksSpanIsUnderItsWorkflow(t *testing.T) {
	// Also with a provider that makes its ids itself.
	tracer, spans := tracing(TracingOptions{})
	ctx, _ := orchertest.NewTestTaskContext().WorkflowID("w").RunID("r").TaskID("task-1").Attempt(2).Build()
	_, err := tracer.Task(ctx, "in", func(ctx orcher.TaskContext, _ any) (any, error) {
		_, own := trace.SpanFromContext(ctx).TracerProvider().Tracer("app").Start(ctx, "query")
		own.End()
		return nil, errors.New("odd")
	})
	if err == nil || len(spans.Ended()) != 2 {
		t.Fatalf("%v, %d spans", err, len(spans.Ended()))
	}
	own, span := spans.Ended()[0], spans.Ended()[1]
	traceID, workflow := idsOf("r")
	if own.Parent().SpanID() != span.SpanContext().SpanID() || own.SpanContext().TraceID() != traceID {
		t.Error("the task's own span is not under it")
	}
	if span.SpanContext().TraceID() != traceID || span.Parent().SpanID() != workflow || span.Name() != "task."+ctx.TaskType() {
		t.Errorf("the span is %s in %v, under %v", span.Name(), span.SpanContext(), span.Parent())
	}
	a := attributes(span)
	if span.Status() != (sdktrace.Status{Code: codes.Error, Description: "odd"}) || a["orcher.task.id"] != "task-1" ||
		a["orcher.task.attempt"] != "2" || a["orcher.workflow.id"] != "w" || a["orcher.workflow.run_id"] != "r" || a["orcher.outcome"] != "failed" {
		t.Errorf("the span has %v and %v", span.Status(), a)
	}
}

func TestOneInTenRunsIsTracedWhole(t *testing.T) {
	tracer, spans := tracing(TracingOptions{SampleRatio: 0.1})
	const runs = 3000
	for i := range runs {
		run := fmt.Sprint("run-", i)
		traceID, _ := idsOf(run)
		for range 2 {
			ctx, _ := orchertest.NewTestTaskContext().RunID(run).Build()
			before := len(spans.Ended())
			tracer.Task(ctx, nil, func(ctx orcher.TaskContext, _ any) (any, error) {
				// The task's own spans follow.
				_, own := tracerOf(spans).Start(ctx, "query")
				own.End()
				return nil, nil
			})
			want := 0
			if (TracingOptions{SampleRatio: 0.1}).samples(traceID) {
				want = 2
			}
			if got := len(spans.Ended()) - before; got != want {
				t.Fatalf("%s has %d spans, not %d", run, got, want)
			}
		}
	}
	if traced := len(spans.Ended()) / 4; traced < runs/14 || traced > runs/7 {
		t.Errorf("%d of %d runs were traced", traced, runs)
	}
}

// tracerOf is the tracer of a program, which ends in the same place.
func tracerOf(spans *tracetest.SpanRecorder) trace.Tracer {
	return sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer("app")
}

// operate runs an operation within an interceptor.
func operate(t *testing.T, i orcher.Interceptor, err error) {
	t.Helper()
	actor := orcher.Actor("cart")
	add := actor.SharedOperation("add", func(ctx orcher.SharedActorContext, n int) (int, error) {
		result, err := i.Operation(ctx, n, func(ctx orcher.SharedActorContext, n any) (any, error) { return n, err })
		if err != nil {
			return 0, err
		}
		return result.(int), nil
	})
	if _, got := orchertest.NewTestActor(actor, "maria").Invoke(add, 1); (got != nil) != (err != nil) {
		t.Fatal(got)
	}
}

func TestAnOperationHasASpan(t *testing.T) {
	tracer, spans := tracing(TracingOptions{})
	operate(t, tracer, nil)
	operate(t, tracer, errors.New("odd"))
	for i, want := range []codes.Code{codes.Ok, codes.Error} {
		span := spans.Ended()[i]
		a := attributes(span)
		if span.Name() != "actor.cart.add" || span.Status().Code != want || span.Parent().SpanID().IsValid() ||
			a["orcher.actor.name"] != "cart" || a["orcher.actor.key"] != "maria" || a["orcher.actor.operation"] != "add" {
			t.Errorf("the span is %s %v %v", span.Name(), span.Status(), a)
		}
	}
}

func TestMetrics(t *testing.T) {
	reader := metric.NewManualReader()
	metrics := NewMetricsInterceptor(MetricsOptions{MeterProvider: metric.NewMeterProvider(metric.WithReader(reader))})
	runAll(t, around("measured", metrics, sleeper))
	for attempt, end := range []string{"fail", "cancel", "go"} {
		ctx, probe := orchertest.NewTestTaskContext().Attempt(attempt + 1).Build()
		metrics.Task(ctx, nil, func(orcher.TaskContext, any) (any, error) {
			switch end {
			case "fail":
				return nil, errors.New("odd")
			case "cancel":
				probe.Cancel()
				return nil, context.Canceled
			}
			return nil, nil
		})
	}
	operate(t, metrics, nil)
	operate(t, metrics, errors.New("odd"))

	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, m := range data.ScopeMetrics[0].Metrics {
		name := strings.TrimPrefix(m.Name, prefix)
		switch d := m.Data.(type) {
		case metricdata.Sum[int64]:
			for _, p := range d.DataPoints {
				got[name] += p.Value
			}
		case metricdata.Histogram[float64]:
			for _, p := range d.DataPoints {
				o, _ := p.Attributes.Value(outcomeKey)
				got[name+" "+o.AsString()] += int64(p.Count)
				if m.Unit != "s" || p.Sum < 0 || p.Sum > 60 {
					t.Errorf("%s took %v %s", name, p.Sum, m.Unit)
				}
			}
		}
	}
	want := map[string]int64{
		"workflow.started": 6, "workflow.completed": 2, "workflow.failed": 2,
		"workflow.duration completed": 2, "workflow.duration failed": 2, "workflow.duration cancelled": 1, "workflow.duration restarted_fresh": 1,
		"task.started": 3, "task.completed": 1, "task.failed": 1, "task.retry": 2,
		"task.duration completed": 1, "task.duration failed": 1, "task.duration cancelled": 1,
		"actor.operation.started": 2, "actor.operation.completed": 1, "actor.operation.failed": 1,
		"actor.operation.duration completed": 1, "actor.operation.duration failed": 1,
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}
