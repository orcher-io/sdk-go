package orcher

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math"
	"runtime"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

func TestAWorkerUsesTheStreamUnlessItIsToldToPoll(t *testing.T) {
	var unset Transport
	for _, c := range []struct {
		name    string
		builder *WorkerBuilder
		want    host.Transport
	}{
		{"by default", NewWorkerBuilder(), host.Transport_TRANSPORT_STREAM},
		{"zero value", NewWorkerBuilder().Transport(unset), host.Transport_TRANSPORT_STREAM},
		{"stream", NewWorkerBuilder().Transport(TransportStream), host.Transport_TRANSPORT_STREAM},
		{"poll", NewWorkerBuilder().Transport(TransportPoll), host.Transport_TRANSPORT_POLL},
	} {
		if got := c.builder.options.Transport; got != c.want {
			t.Errorf("%s: got %v, not %v", c.name, got, c.want)
		}
	}
}

func TestAWorkerSaysAllThatIsWrong(t *testing.T) {
	elsewhere := Task[empty, empty]("elsewhere", nil)
	run := func(TaskContext, empty) (empty, error) { return empty{}, nil }
	first, second := Task("twice", run), Task("twice", run)
	_, err := NewWorkerBuilder().MaxConcurrentTasks(0).Transport(7).
		Tasks(first, first, second, Task("", run), elsewhere).
		Build(t.Context())
	if err == nil {
		t.Fatal("it was built")
	}
	for _, want := range []string{
		"MaxConcurrentTasks must be at least 1, got 0",
		"Transport must be TransportPoll or TransportStream, got 7",
		"needs a TaskQueue",
		`task "twice" is defined twice, at `,
		"has no name",
		`task "elsewhere", defined at `,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("no %q in:\n%v", want, err)
		}
	}
	if n := strings.Count(err.Error(), "worker_test.go:"); n != 4 {
		t.Errorf("it names %d places, not 4:\n%v", n, err)
	}
	if _, err := NewWorkerBuilder().TaskQueue("q").Tasks().Build(t.Context()); err == nil || !strings.Contains(err.Error(), "nothing to run") {
		t.Errorf("a worker with nothing to run: %v", err)
	}
}

func TestADefinitionRegistersItself(t *testing.T) {
	workflow := Workflow("registered", func(*WorkflowContext, empty) (empty, error) { return empty{}, nil })
	workflows, tasks, _ := definitions.all()
	var found bool
	for _, d := range workflows {
		found = found || d == workflow.definition
	}
	if !found || len(tasks) == 0 {
		t.Error("the program's definitions lack one made here")
	}
}

// fakeHost asks a task to stop when told to.
type fakeHost struct {
	stop       chan bool
	heartbeats []*host.TaskHeartbeat
	appends    []*host.StreamAppend
	cancel     bool
}

func (h *fakeHost) TaskCancelled([]byte) (bool, error) { return <-h.stop, nil }

func (h *fakeHost) Heartbeat(data []byte) ([]byte, error) {
	var heartbeat host.TaskHeartbeat
	if err := proto.Unmarshal(data, &heartbeat); err != nil {
		return nil, err
	}
	h.heartbeats = append(h.heartbeats, &heartbeat)
	return proto.Marshal(&host.HeartbeatAnswer{CancelRequested: h.cancel})
}

func (h *fakeHost) AppendStream(data []byte) ([]byte, error) {
	var written host.StreamAppend
	if err := proto.Unmarshal(data, &written); err != nil {
		return nil, err
	}
	h.appends = append(h.appends, &written)
	return proto.Marshal(&host.StreamAppended{Offsets: []uint64{uint64(len(h.appends) + 6)}, CancelRequested: h.cancel})
}

func runTask(t *testing.T, h *fakeHost, task AnyTask, assignment *host.TaskAssignment) *host.TaskOutcome {
	t.Helper()
	if h.stop == nil {
		h.stop = make(chan bool, 1)
		h.stop <- false
	}
	d := task.taskDefinition()
	runner := &tasksRunner{tasks: map[string]*taskDefinition{d.name: d}, host: h, log: quiet}
	assignment.TaskType = d.name
	return runner.run(t.Context(), assignment)
}

func TestATaskReportsWhatItUsed(t *testing.T) {
	outcome := runTask(t, &fakeHost{}, Task("usage", func(ctx TaskContext, _ empty) (string, error) {
		ctx.RecordUsage(100, 20).FinishReason("length").Cost(0.0041, "USD")
		ctx.RecordUsage(20, 5).FinishReason("stop").Cost(1, "USD")
		ctx.RecordRateLimitUse(145)
		return "ok", nil
	}), &host.TaskAssignment{})
	want := &host.TaskUsage{InputTokens: 120, OutputTokens: 25, FinishReason: "stop", CostMicros: 1_004_100, Currency: "USD"}
	if !proto.Equal(outcome.Usage, want) || outcome.RateLimitUsedCost != 145 || string(outcome.GetValue().GetData()) != `"ok"` {
		t.Errorf("got %v", outcome)
	}

	for _, record := range []func(TaskContext){
		func(ctx TaskContext) { ctx.RecordUsage(1, 1).Cost(1, "usd") },
		func(ctx TaskContext) { ctx.RecordUsage(1, 1).Cost(-1, "USD") },
		func(ctx TaskContext) { ctx.RecordUsage(1, 1).Cost(1, "USD").Cost(1, "EUR") },
		func(ctx TaskContext) { ctx.RecordUsage(1, 1).FinishReason(strings.Repeat("x", 129)) },
	} {
		outcome := runTask(t, &fakeHost{}, Task("bad-usage", func(ctx TaskContext, _ empty) (empty, error) {
			record(ctx)
			return empty{}, nil
		}), &host.TaskAssignment{})
		if failure := outcome.GetFailure(); failure.GetErrorType() != "InvalidUsage" || !failure.GetNonRetryable() {
			t.Errorf("got %v", outcome)
		}
	}
}

func TestMillionths(t *testing.T) {
	for amount, want := range map[float64]uint64{
		0: 0, 0.0041: 4100, 1: 1_000_000, 0.1: 100_000, 1e-7: 0,
		0.0000005: 0, 0.0000015: 2, 0.00000051: 1, 123456.789012: 123456789012,
	} {
		if got, ok := millionths(amount); !ok || got != want {
			t.Errorf("%v is %d, %v; want %d", amount, got, ok, want)
		}
	}
	for _, amount := range []float64{-1, math.NaN(), math.Inf(1), 1e300} {
		if got, ok := millionths(amount); ok {
			t.Errorf("%v is %d", amount, got)
		}
	}
}

func TestHowATaskFails(t *testing.T) {
	fails := func(err error) *host.TaskOutcome {
		return runTask(t, &fakeHost{}, Task("fails", func(TaskContext, empty) (empty, error) { return empty{}, err }), &host.TaskAssignment{})
	}
	if f := fails(errors.New("plain")).GetFailure(); f.Message != "plain" || f.ErrorType != "" || f.NonRetryable {
		t.Errorf("a plain error: %v", f)
	}
	if f := fails(NewNonRetryableError("Declined", "no")).GetFailure(); f.Message != "no" || f.ErrorType != "Declined" || !f.NonRetryable {
		t.Errorf("a non-retryable error: %v", f)
	}
	if o := fails(NewRateLimitedError(7*time.Second, "slow down")); o.RateLimitedFor.AsDuration() != 7*time.Second {
		t.Errorf("a rate limit: %v", o)
	}

	stopped := Task("stopped", func(ctx TaskContext, _ empty) (empty, error) {
		<-ctx.Done()
		return empty{}, ctx.Err()
	})
	stop := make(chan bool, 1)
	stop <- true
	if f := runTask(t, &fakeHost{stop: stop}, stopped, &host.TaskAssignment{}).GetFailure(); f.Code != kernel.FailureCode_FAILURE_CODE_CANCELLED || !f.NonRetryable {
		t.Errorf("a cancelled task: %v", f)
	}
	if f := runTask(t, &fakeHost{}, stopped, &host.TaskAssignment{AttemptTimeout: durationpb.New(10 * time.Millisecond)}).GetFailure(); f.Code != kernel.FailureCode_FAILURE_CODE_TIMED_OUT || f.NonRetryable {
		t.Errorf("a task out of time: %v", f)
	}
	if f := runTask(t, &fakeHost{}, Task("skips", func(TaskContext, empty) (empty, error) {
		runtime.Goexit()
		return empty{}, nil
	}), &host.TaskAssignment{}).GetFailure(); !strings.Contains(f.GetMessage(), "runtime.Goexit") {
		t.Errorf("a task whose goroutine ended: %v", f)
	}
}

func TestAFailedTaskIsLoggedOnce(t *testing.T) {
	logged := func(err func(TaskContext) error, stop bool, interceptors ...Interceptor) string {
		var out bytes.Buffer
		d := Task("charge", func(ctx TaskContext, _ empty) (empty, error) { return empty{}, err(ctx) }).taskDefinition()
		h := &fakeHost{stop: make(chan bool, 1)}
		h.stop <- stop
		runner := &tasksRunner{
			tasks: map[string]*taskDefinition{d.name: d}, host: h,
			log:    slog.New(slog.NewTextHandler(&out, nil)),
			within: arounds(interceptors, Interceptor.aroundTask),
		}
		runner.run(t.Context(), &host.TaskAssignment{TaskType: d.name, TaskId: "t-1", Attempt: 2, Run: &kernel.RunRef{WorkflowId: "order-7", RunId: "r-1"}})
		runner.watches.Wait()
		return out.String()
	}
	declined := func(TaskContext) error { return errors.New("card declined") }
	if got := logged(declined, false); strings.Count(got, "\n") != 1 ||
		!strings.Contains(got, `level=WARN msg="task failed" task=charge task_id=t-1 workflow_id=order-7 run_id=r-1 attempt=2 error="card declined"`) {
		t.Errorf("a failure: got %q", got)
	}
	if got := logged(func(TaskContext) error { return nil }, false); got != "" {
		t.Errorf("a success: got %q", got)
	}
	if got := logged(func(ctx TaskContext) error { <-ctx.Done(); return ctx.Err() }, true); got != "" {
		t.Errorf("a cancelled task: got %q", got)
	}
	if got := logged(func(TaskContext) error { panic("oh no") }, false); strings.Count(got, "\n") != 1 || !strings.Contains(got, "task panicked") {
		t.Errorf("a panic: got %q", got)
	}
	logging := NewLoggingInterceptor(LoggingOptions{})
	if got := logged(declined, false, logging); strings.Count(got, "card declined") != 1 {
		t.Errorf("with the logging interceptor: got %q", got)
	}
}

func TestAHeartbeatCanStopATask(t *testing.T) {
	h := &fakeHost{cancel: true}
	outcome := runTask(t, h, Task("heartbeats", func(ctx TaskContext, _ empty) (empty, error) {
		if err := ctx.HeartbeatWithDetails(map[string]int{"done": 3}); !errors.Is(err, ErrTaskCanceled) {
			return empty{}, errors.New("the first heartbeat did not say to stop")
		}
		if !ctx.IsCancelled() || !errors.Is(context.Cause(ctx), ErrTaskCanceled) {
			return empty{}, errors.New("the context goes on")
		}
		return empty{}, ctx.Heartbeat()
	}), &host.TaskAssignment{Token: []byte("t")})
	if f := outcome.GetFailure(); f.GetCode() != kernel.FailureCode_FAILURE_CODE_CANCELLED {
		t.Errorf("got %v", outcome)
	}
	if len(h.heartbeats) != 1 || string(h.heartbeats[0].Details.Data) != `{"done":3}` || string(h.heartbeats[0].Token) != "t" {
		t.Errorf("sent %v", h.heartbeats)
	}
}

type empty struct{}

var quiet = slog.New(slog.DiscardHandler)
