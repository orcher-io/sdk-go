package orcherotel

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math/rand/v2"
	"time"

	orcher "github.com/orcher-io/sdk-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// TracingOptions is how NewTracingInterceptor traces.
type TracingOptions struct {
	// TracerProvider makes the spans. The default is the program's own, from
	// otel.GetTracerProvider.
	TracerProvider trace.TracerProvider
	// SampleRatio is the part of the runs to trace, from 0 to 1. Every worker
	// decides the same for a run, so it is traced completely or not at all.
	// The default, 0, traces every run.
	//
	// Use it instead of a ratio on the provider. That one would decide only
	// about the workflow's span, and leave those of its tasks.
	SampleRatio float64
}

// NewTracingInterceptor opens a span for each workflow run, each attempt of a
// task and each operation on an actor.
//
// The spans of a run are in one trace, whichever workers did the work, because
// its id is made from that of the run. For the workflow's span to be the
// parent of those of its tasks, the provider also needs NewIDGenerator:
//
//	provider := sdktrace.NewTracerProvider(
//		sdktrace.WithBatcher(exporter),
//		sdktrace.WithIDGenerator(orcherotel.NewIDGenerator()),
//	)
//
// A workflow's span is sent when the run ends, once however often its code is
// replayed. A task's context has the span, so that those of its own HTTP or
// database calls go under it. An operation's trace is its own.
//
// A failure's message is on its span. Inputs and results are not.
func NewTracingInterceptor(options TracingOptions) orcher.Interceptor {
	provider := options.TracerProvider
	if provider == nil {
		provider = otel.GetTracerProvider()
	}
	tracer := provider.Tracer(scope)
	return orcher.Interceptor{
		Name: "tracing",
		Workflow: func(ctx *orcher.WorkflowContext, input any, next orcher.WorkflowNext) (any, error) {
			started := ctx.Time().Now()
			result, err := next(ctx, input)
			traceID, spanID := idsOf(ctx.RunID())
			if ctx.IsReplaying() || !options.samples(traceID) {
				return result, err
			}
			// A trace to be in, with no parent.
			spanCtx := trace.ContextWithSpanContext(context.WithValue(context.Background(), spanIDKey{}, spanID),
				trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID}))
			_, span := tracer.Start(spanCtx, "workflow."+ctx.WorkflowType(), trace.WithTimestamp(started), trace.WithAttributes(
				workflowIDKey.String(ctx.WorkflowID()), runIDKey.String(ctx.RunID()), workflowTypeKey.String(ctx.WorkflowType())))
			finish(span, workflowOutcome(ctx, err), err)
			// The engine's clock said when it started.
			ended := time.Now()
			if ended.Before(started) {
				ended = started
			}
			span.End(trace.WithTimestamp(ended))
			return result, err
		},
		Task: func(ctx orcher.TaskContext, input any, next orcher.TaskNext) (any, error) {
			traceID, workflow := idsOf(ctx.RunID())
			parent := trace.SpanContextConfig{TraceID: traceID, SpanID: workflow, Remote: true}
			if options.samples(traceID) {
				parent.TraceFlags = trace.FlagsSampled
			}
			spanCtx := trace.ContextWithRemoteSpanContext(ctx.Context, trace.NewSpanContext(parent))
			if !parent.TraceFlags.IsSampled() {
				// Tells the spans that the task opens itself.
				ctx.Context = spanCtx
				return next(ctx, input)
			}
			spanCtx, span := tracer.Start(spanCtx, "task."+ctx.TaskType(), trace.WithAttributes(
				taskNameKey.String(ctx.TaskType()), taskIDKey.String(ctx.TaskID()), taskAttemptKey.Int(ctx.Attempt()),
				workflowIDKey.String(ctx.WorkflowID()), runIDKey.String(ctx.RunID())))
			defer span.End()
			ctx.Context = spanCtx
			result, err := next(ctx, input)
			finish(span, taskOutcome(ctx, err), err)
			return result, err
		},
		Operation: func(ctx orcher.SharedActorContext, input any, next orcher.OperationNext) (any, error) {
			traceID, spanID := idsOf(ctx.ExecutionID())
			if !options.samples(traceID) {
				ctx.Context = trace.ContextWithRemoteSpanContext(ctx.Context,
					trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, Remote: true}))
				return next(ctx, input)
			}
			spanCtx, span := tracer.Start(trace.ContextWithSpanContext(ctx.Context,
				trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID})),
				"actor."+ctx.ActorName()+"."+ctx.OperationName(), trace.WithAttributes(
					actorNameKey.String(ctx.ActorName()), actorKeyKey.String(ctx.Key()), actorOperationKey.String(ctx.OperationName())))
			defer span.End()
			ctx.Context = spanCtx
			result, err := next(ctx, input)
			finish(span, outcomeOf(err), err)
			return result, err
		},
	}
}

// samples says whether to trace what has this trace. It decides as
// sdktrace.TraceIDRatioBased does.
func (o TracingOptions) samples(id trace.TraceID) bool {
	return o.SampleRatio <= 0 || o.SampleRatio >= 1 ||
		binary.BigEndian.Uint64(id[8:])>>1 < uint64(o.SampleRatio*(1<<63))
}

func finish(span trace.Span, o outcome, err error) {
	span.SetAttributes(outcomeKey.String(string(o)))
	switch o {
	case completed:
		span.SetStatus(codes.Ok, "")
	case failed:
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
}

// idsOf is the ids of the trace of a run and of its workflow's span. Workers
// of every version must agree on them.
func idsOf(run string) (t trace.TraceID, s trace.SpanID) {
	hash := sha256.Sum256([]byte(run))
	copy(t[:], hash[:16])
	copy(s[:], hash[16:24])
	return t, s
}

// spanIDKey is the key in a context of the id that its next span is to have.
type spanIDKey struct{}

// IDGenerator is an sdktrace.IDGenerator. See NewIDGenerator.
type IDGenerator struct{}

// NewIDGenerator is what a tracer provider needs, through
// sdktrace.WithIDGenerator, to give a workflow's span the id that its tasks
// have for their parent. All other ids are random.
func NewIDGenerator() IDGenerator { return IDGenerator{} }

// NewIDs is the ids of a new trace and its first span.
func (g IDGenerator) NewIDs(ctx context.Context) (trace.TraceID, trace.SpanID) {
	var id trace.TraceID
	for !id.IsValid() {
		binary.NativeEndian.PutUint64(id[:8], rand.Uint64())
		binary.NativeEndian.PutUint64(id[8:], rand.Uint64())
	}
	return id, g.NewSpanID(ctx, id)
}

// NewSpanID is the id of a new span in a trace.
func (IDGenerator) NewSpanID(ctx context.Context, _ trace.TraceID) trace.SpanID {
	if id, ok := ctx.Value(spanIDKey{}).(trace.SpanID); ok {
		return id
	}
	var id trace.SpanID
	for !id.IsValid() {
		binary.NativeEndian.PutUint64(id[:], rand.Uint64())
	}
	return id
}
