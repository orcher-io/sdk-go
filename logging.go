package orcher

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"unicode/utf8"

	"github.com/orcher-io/sdk-go/internal/runtime"
)

// LoggingOptions is what NewLoggingInterceptor logs. The zero value logs no
// inputs and no results.
type LoggingOptions struct {
	// LogInput adds the input to the line of a start, as JSON. Inputs can hold
	// personal data and secrets, also those the worker encrypts for the engine.
	LogInput bool
	// LogOutput adds the result to the line of an end, as JSON.
	LogOutput bool
	// MaxInputLength and MaxOutputLength cut what is logged to that many
	// bytes. The default is 500.
	MaxInputLength, MaxOutputLength int
}

// NewLoggingInterceptor logs when a workflow, an attempt of a task and an
// operation on an actor start and end, with how long they took and why they
// failed. It writes to the worker's logger:
//
//	worker, err := orcher.NewWorkerBuilder().
//		TaskQueue("orders").
//		Interceptor(orcher.NewLoggingInterceptor(orcher.LoggingOptions{})).
//		Build(ctx)
//
// A failure is logged as an error and the rest as info. A workflow is logged
// once however often its code is replayed, and its duration is from when the
// run started, waits included. Code that panics gets no line for its end: the
// worker logs the panic.
func NewLoggingInterceptor(options LoggingOptions) Interceptor {
	options.MaxInputLength = cmp.Or(options.MaxInputLength, 500)
	options.MaxOutputLength = cmp.Or(options.MaxOutputLength, 500)
	return Interceptor{
		Name: "logging",
		Workflow: func(ctx *WorkflowContext, input any, next WorkflowNext) (any, error) {
			l := executionLog{&options, "workflow", ctx.worker.log.With("workflow", ctx.WorkflowType(),
				"workflow_id", ctx.WorkflowID(), "run_id", ctx.RunID(), "attempt", ctx.Attempt())}
			started := ctx.Time().Now()
			if !ctx.IsReplaying() {
				l.started(input)
			}
			result, err := next(ctx, input)
			if !ctx.IsReplaying() {
				// The engine's clock said when it started.
				l.ended(max(time.Since(started), 0), result, err, ctx.IsCancelRequested() && errors.Is(err, ErrWorkflowCanceled))
			}
			return result, err
		},
		Task: func(ctx TaskContext, input any, next TaskNext) (any, error) {
			l := executionLog{&options, "task", ctx.Logger()}
			started := time.Now()
			l.started(input)
			result, err := next(ctx, input)
			l.ended(time.Since(started), result, err, err != nil && ctx.IsCancelled())
			return result, err
		},
		Operation: func(ctx SharedActorContext, input any, next OperationNext) (any, error) {
			l := executionLog{&options, "operation", ctx.Logger()}
			started := time.Now()
			l.started(input)
			result, err := next(ctx, input)
			l.ended(time.Since(started), result, err, false)
			return result, err
		},
	}
}

// executionLog logs one execution of a what.
type executionLog struct {
	options *LoggingOptions
	what    string
	log     *slog.Logger
}

func (l executionLog) started(input any) {
	var attributes []slog.Attr
	if l.options.LogInput {
		attributes = append(attributes, slog.String("input", l.text(input, l.options.MaxInputLength)))
	}
	l.log.LogAttrs(context.Background(), slog.LevelInfo, l.what+" started", attributes...)
}

func (l executionLog) ended(took time.Duration, result any, err error, cancelled bool) {
	level, end, attributes := slog.LevelInfo, " completed", []slog.Attr{slog.Duration("duration", took)}
	restart, restarts := errors.AsType[*RestartFreshCall](err)
	switch {
	case restarts && restart.err == nil:
		end = " restarted fresh"
	case cancelled:
		end = " cancelled"
	case err != nil:
		level, end, attributes = slog.LevelError, " failed", append(attributes, slog.Any("error", err))
	case l.options.LogOutput:
		attributes = append(attributes, slog.String("output", l.text(result, l.options.MaxOutputLength)))
	}
	l.log.LogAttrs(context.Background(), level, l.what+end, attributes...)
}

// text is a value as JSON, cut to limit bytes.
func (l executionLog) text(value any, limit int) string {
	data, err := runtime.Encode(value)
	if err != nil {
		return fmt.Sprintf("a %T that is not JSON: %v", value, err)
	}
	if len(data) <= limit {
		return string(data)
	}
	for limit > 0 && !utf8.RuneStart(data[limit]) {
		limit--
	}
	return string(data[:limit]) + "..."
}
