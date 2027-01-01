package orcherotel

import (
	"context"
	"strconv"
	"strings"

	orcher "github.com/orcher-io/sdk-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	rpcMethodKey = attribute.Key("rpc.method")
	errorTypeKey = attribute.Key("error.type")
)

// ReportWireMetrics reports what orcher.Worker.WireMetrics measures: the
// worker's calls to the engine, and the work it was given. Call it before Run:
//
//	reporting, err := orcherotel.ReportWireMetrics(worker, orcherotel.MetricsOptions{})
//
//	orcher.worker.wire.calls, .retries, .duration           by rpc.method
//	orcher.worker.wire.errors                               and error.type
//	orcher.worker.wire.activations, .journal_entries
//	orcher.worker.wire.workflow.reports, .commands, .failures
//	orcher.worker.wire.tasks, .task.input.size
//	orcher.worker.wire.task.reports, .result.size, .failures
//
// All are counters. The error type is a gRPC status, such as UNAVAILABLE, or
// transport for a call that the engine did not answer. The duration is in
// seconds and is that of all calls together. A call that polls for work waits
// for it, which counts.
//
// Several workers that report to one provider are added up. A worker that has
// stopped is still reported, as it was at the end, until the registration's
// Unregister.
func ReportWireMetrics(worker *orcher.Worker, options MetricsOptions) (metric.Registration, error) {
	return reportWire(worker, options)
}

func reportWire(worker interface{ WireMetrics() *orcher.WireMetrics }, options MetricsOptions) (metric.Registration, error) {
	provider := options.MeterProvider
	if provider == nil {
		provider = otel.GetMeterProvider()
	}
	meter := provider.Meter(scope)
	var instruments []metric.Observable
	var failure error
	count := func(name, unit, description string) metric.Int64ObservableCounter {
		c, err := meter.Int64ObservableCounter(prefix+"wire."+name, metric.WithUnit(unit), metric.WithDescription(description))
		if failure == nil {
			failure = err
		}
		instruments = append(instruments, c)
		return c
	}
	calls := count("calls", "", "Calls to the engine, retries included")
	failures := count("errors", "", "Calls to the engine that failed")
	retries := count("retries", "", "Calls to the engine that repeated an earlier one")
	duration, err := meter.Float64ObservableCounter(prefix+"wire.duration", metric.WithUnit("s"),
		metric.WithDescription("How long all calls to the engine took together, waits for work included"))
	if err != nil {
		return nil, err
	}
	instruments = append(instruments, duration)

	work := []struct {
		counter metric.Int64ObservableCounter
		of      func(orcher.WorkStats) uint64
	}{
		{count("activations", "", "Times that a workflow's code was asked to go on"),
			func(w orcher.WorkStats) uint64 { return w.Activations }},
		{count("journal_entries", "", "Entries of history that came with activations"),
			func(w orcher.WorkStats) uint64 { return w.ActivationJournalEntries }},
		{count("workflow.reports", "", "Answers to activations"),
			func(w orcher.WorkStats) uint64 { return w.WorkflowReports }},
		{count("workflow.commands", "", "Commands in the answers to activations"),
			func(w orcher.WorkStats) uint64 { return w.WorkflowCommands }},
		{count("workflow.failures", "", "Answers to activations that were a failure"),
			func(w orcher.WorkStats) uint64 { return w.WorkflowFailures }},
		{count("tasks", "", "Task attempts that the worker was given"),
			func(w orcher.WorkStats) uint64 { return w.Tasks }},
		{count("task.input.size", "By", "Size of the inputs of task attempts"),
			func(w orcher.WorkStats) uint64 { return w.TaskInputBytes }},
		{count("task.reports", "", "Outcomes of task attempts"),
			func(w orcher.WorkStats) uint64 { return w.TaskReports }},
		{count("task.result.size", "By", "Size of the results of task attempts"),
			func(w orcher.WorkStats) uint64 { return w.TaskResultBytes }},
		{count("task.failures", "", "Outcomes of task attempts that were a failure"),
			func(w orcher.WorkStats) uint64 { return w.TaskFailures }},
	}
	if failure != nil {
		return nil, failure
	}

	return meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		now := worker.WireMetrics()
		if now == nil {
			return nil
		}
		for path, method := range now.Methods {
			// OpenTelemetry names a method without the slash in front.
			name := rpcMethodKey.String(strings.TrimPrefix(path, "/"))
			which := metric.WithAttributeSet(attribute.NewSet(name))
			o.ObserveInt64(calls, int64(method.Calls), which)
			o.ObserveInt64(retries, int64(method.Retries), which)
			o.ObserveFloat64(duration, method.LatencyTotal.Seconds(), which)
			for code, n := range method.StatusErrors {
				o.ObserveInt64(failures, int64(n), metric.WithAttributes(name, errorTypeKey.String(statusName(code))))
			}
			if method.TransportErrors > 0 {
				o.ObserveInt64(failures, int64(method.TransportErrors), metric.WithAttributes(name, errorTypeKey.String("transport")))
			}
		}
		for _, w := range work {
			o.ObserveInt64(w.counter, int64(w.of(now.Work)))
		}
		return nil
	}, instruments...)
}

// statusNames are the gRPC status codes, by number.
var statusNames = [...]string{
	"OK", "CANCELLED", "UNKNOWN", "INVALID_ARGUMENT", "DEADLINE_EXCEEDED", "NOT_FOUND", "ALREADY_EXISTS",
	"PERMISSION_DENIED", "RESOURCE_EXHAUSTED", "FAILED_PRECONDITION", "ABORTED", "OUT_OF_RANGE", "UNIMPLEMENTED",
	"INTERNAL", "UNAVAILABLE", "DATA_LOSS", "UNAUTHENTICATED",
}

func statusName(code int) string {
	if code < 0 || code >= len(statusNames) {
		return strconv.Itoa(code)
	}
	return statusNames[code]
}
