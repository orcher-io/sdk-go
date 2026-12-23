package orcher

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// history plays the engine and sdk-core to one run: it records the calls the
// code makes and gives it their outcomes.
type history struct {
	t           *testing.T
	runner      *workflowRunner
	name        string
	resolutions []*kernel.Resolution
	recorded    []string
	// sent is how many resolutions the run held has been given.
	sent int
	held bool
}

func newHistory(t *testing.T, workflow AnyWorkflow, input string) *history {
	h := &history{t: t, name: workflow.Name(), runner: newWorkflowRunner([]*workflowDefinition{workflow.workflowDefinition()}, quiet)}
	h.resolve("", &kernel.Resolution{What: &kernel.Resolution_Started{Started: &kernel.RunStarted{
		Input:          []*kernel.Payload{payloadOf([]byte(input))},
		StepIds:        kernel.StepIdScheme_STEP_ID_SCHEME_KERNEL,
		HistoryLineage: "lineage",
		RandomSeed:     make([]byte, 32),
	}}})
	return h
}

func (h *history) resolve(id string, resolution *kernel.Resolution) {
	n := uint64(len(h.resolutions) + 1)
	resolution.StepId, resolution.Sequence = id, n
	resolution.At = timestamppb.New(time.Unix(int64(n), 0))
	h.resolutions = append(h.resolutions, resolution)
}

func (h *history) complete(id, value string) {
	h.resolve(id, &kernel.Resolution{What: &kernel.Resolution_Step{Step: &kernel.StepSettled{Outcome: &kernel.Outcome{
		End: kernel.End_END_COMPLETED, Attempts: 1, Result: &kernel.Outcome_Value{Value: payloadOf([]byte(value))},
	}}}})
}

func (h *history) fire(id string) {
	h.resolve(id, &kernel.Resolution{What: &kernel.Resolution_Timer{Timer: &kernel.TimerElapsed{}}})
}

func (h *history) cancel() {
	h.resolve("", &kernel.Resolution{What: &kernel.Resolution_Cancel{Cancel: &kernel.CancelAsked{}}})
}

func (h *history) activation(hold bool) *kernel.RunActivation {
	a := &kernel.RunActivation{
		ActivationId:  []byte{1},
		Run:           &kernel.RunRef{WorkflowId: "w", RunId: "r", WorkflowType: h.name, TaskQueue: "q"},
		Resolutions:   h.resolutions,
		RecordedSteps: h.recorded,
		Hold:          hold,
	}
	if hold && h.held {
		a.Continues, a.ResumesAfter = true, uint64(h.sent)
		a.Resolutions = h.resolutions[h.sent:]
	}
	return a
}

// next runs an activation and returns what the code did, each call as its
// number, its kind and whether history answered it.
func (h *history) next(hold bool) []string {
	h.t.Helper()
	answer := h.runner.answer(h.activation(hold))
	h.sent, h.held = len(h.resolutions), hold
	if problem := answer.GetProtocolError(); problem != nil {
		h.t.Fatalf("protocol error: %v: %s", problem.Kind, problem.Message)
	}
	calls := answer.GetCommands().GetCommands()
	if failure := answer.GetWorkflowFailed(); failure != nil {
		calls = append(answer.GetCallsBeforeFailure().GetCommands(), &kernel.Command{
			What: &kernel.Command_FailRun{FailRun: &kernel.FailRun{Failure: failure}},
		})
	}
	var did []string
	for _, c := range calls {
		what := c.StepId
		switch call := c.What.(type) {
		case *kernel.Command_RunTask:
			what += " " + call.RunTask.TaskType
		case *kernel.Command_CompleteRun:
			what = "complete " + string(call.CompleteRun.Result.Data)
		case *kernel.Command_FailRun:
			what = "fail " + call.FailRun.Failure.Message
		case *kernel.Command_EndCancelled:
			what = "cancelled"
		}
		if c.Satisfied {
			what += " (known)"
		} else if c.StepId != "" && c.GetAwaitEvent() == nil && !slices.Contains(h.recorded, c.StepId) {
			h.recorded = append(h.recorded, c.StepId)
			if value := c.GetRecordValue(); value != nil {
				h.resolve(c.StepId, &kernel.Resolution{What: &kernel.Resolution_Step{Step: &kernel.StepSettled{Outcome: value.Outcome}}})
			}
		}
		did = append(did, what)
	}
	return did
}

func (h *history) expect(hold bool, want ...string) {
	h.t.Helper()
	if got := h.next(hold); !slices.Equal(got, want) {
		h.t.Fatalf("got  %q\nwant %q", got, want)
	}
}

var testStep = Task("step", func(_ TaskContext, in string) (string, error) { return in, nil })

// Two lines of steps race. Whichever order their steps end in, a replay that
// is given everything at once takes the steps in the order they first took.
func TestAReplayRepeatsTheOrderOfParallelSteps(t *testing.T) {
	workflow := Workflow("parallel", func(ctx *WorkflowContext, _ empty) ([]string, error) {
		line := func(name string) *Future[string] {
			return ctx.Go(func(ctx *WorkflowContext) (string, error) {
				first, err := ctx.ExecuteTask(testStep, name).Get()
				if err != nil {
					return "", err
				}
				return ctx.ExecuteTask(testStep, first+"2").Get()
			})
		}
		a, b := line("a"), line("b")
		x, err := a.Get()
		if err != nil {
			return nil, err
		}
		y, err := b.Get()
		return []string{x, y}, err
	})
	live, replayed := newHistory(t, workflow, "{}"), newHistory(t, workflow, "{}")
	live.expect(true, "task-0 step", "task-1 step")
	live.complete("task-1", `"b"`) // the second line goes first
	live.expect(true, "task-2 step")
	live.complete("task-0", `"a"`)
	live.expect(true, "task-3 step")

	replayed.resolutions, replayed.recorded = live.resolutions, live.recorded
	replayed.expect(false, "task-0 step (known)", "task-1 step (known)", "task-2 step", "task-3 step")
	replayed.complete("task-3", `"A"`)
	replayed.complete("task-2", `"B"`)
	replayed.expect(false, "task-0 step (known)", "task-1 step (known)", "task-2 step (known)", "task-3 step (known)", `complete ["A","B"]`)
}

func TestAHeldRunGoesOnWhereItWaited(t *testing.T) {
	started := 0
	workflow := Workflow("held", func(ctx *WorkflowContext, _ empty) (string, error) {
		started++
		if err := ctx.Sleep(time.Second); err != nil {
			return "", err
		}
		return ctx.ExecuteTask(testStep, "x").Get()
	})
	h := newHistory(t, workflow, "{}")
	h.expect(true, "timer-0")
	h.fire("timer-0")
	h.expect(true, "task-1 step")
	h.complete("task-1", `"y"`)

	// A worker that does not hold it says so, and is sent it whole.
	other := newWorkflowRunner([]*workflowDefinition{workflow.definition}, quiet)
	if kind := other.answer(h.activation(true)).GetProtocolError().GetKind(); kind != kernel.ProtocolErrorKind_PROTOCOL_ERROR_KIND_RUN_NOT_HELD {
		t.Errorf("a run not held was answered with %v", kind)
	}
	h.expect(true, `complete "y"`)
	if started != 1 {
		t.Errorf("the code started %d times", started)
	}
	if len(h.runner.held) != 0 {
		t.Error("a run that ended is still held")
	}
}

func TestADroppedRunEndsItsGoroutines(t *testing.T) {
	cleaned := 0
	workflow := Workflow("dropped", func(ctx *WorkflowContext, _ empty) (empty, error) {
		defer func() { cleaned++ }()
		defer ctx.Sleep(time.Second) // waits while it is being dropped
		ctx.Go(func(ctx *WorkflowContext) (empty, error) {
			defer func() { cleaned++ }()
			return empty{}, ctx.Sleep(time.Minute)
		})
		return empty{}, ctx.Sleep(time.Hour)
	})
	before := runtime.NumGoroutine()
	h := newHistory(t, workflow, "{}")
	h.next(true)
	h.runner.answer(&kernel.RunActivation{ReleaseRuns: []string{"r"}})
	if cleaned != 2 || len(h.runner.held) != 0 {
		t.Errorf("%d of 2 deferred functions ran, and %d runs are held", cleaned, len(h.runner.held))
	}
	for deadline := time.Now().Add(5 * time.Second); runtime.NumGoroutine() > before; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines, %d before", runtime.NumGoroutine(), before)
		}
	}
}

func TestCancellationIsLearnedAtTheFirstWaitWithNoEarlierOutcome(t *testing.T) {
	workflow := Workflow("cancel", func(ctx *WorkflowContext, _ empty) (string, error) {
		if _, err := ctx.ExecuteTask(testStep, "a").Get(); err != nil {
			return "", errors.New("the first step ended before the request, and was lost")
		}
		if _, err := ctx.ExecuteTask(testStep, "b").Get(); !errors.Is(err, ErrWorkflowCanceled) {
			return "", fmt.Errorf("the second wait returned %v", err)
		}
		return ctx.ExecuteTask(testStep, "cleanup").Get()
	})
	t.Run("before the second step was sent", func(t *testing.T) {
		h := newHistory(t, workflow, "{}")
		h.expect(false, "task-0 step")
		h.complete("task-0", `"a"`)
		h.cancel()
		h.expect(false, "task-0 step (known)", "task-2 step") // the second is never sent
		h.complete("task-2", `"done"`)
		h.expect(false, "task-0 step (known)", "task-2 step (known)", `complete "done"`)
	})
	t.Run("while the second step ran", func(t *testing.T) {
		h := newHistory(t, workflow, "{}")
		h.expect(false, "task-0 step")
		h.complete("task-0", `"a"`)
		h.expect(false, "task-0 step (known)", "task-1 step")
		h.cancel()
		h.complete("task-1", `"b"`) // too late
		h.expect(false, "task-0 step (known)", "task-1 step (known)", "task-2 step")
	})
	t.Run("a workflow that returns it is cancelled", func(t *testing.T) {
		h := newHistory(t, Workflow("cancelled", func(ctx *WorkflowContext, _ empty) (empty, error) {
			return empty{}, fmt.Errorf("sleeping: %w", ctx.Sleep(time.Hour))
		}), "{}")
		h.expect(true, "timer-0")
		h.cancel()
		h.expect(true, "cancelled")
	})
}

func TestAClosureRunsOnce(t *testing.T) {
	runs := 0
	workflow := Workflow("closure", func(ctx *WorkflowContext, fails bool) (string, error) {
		value, err := ctx.Execute("read", func() (int, error) {
			runs++
			if fails {
				return 0, NewApplicationError("Odd", "odd")
			}
			return 41 + runs, nil
		})
		if err := ctx.Sleep(time.Second); err != nil {
			return "", err
		}
		return fmt.Sprint(value, err), nil
	})
	for _, c := range []struct{ input, want string }{
		{"false", `complete "42 <nil>"`},
		{"true", `complete "0 step \"read\" failed: odd"`},
	} {
		runs = 0
		h := newHistory(t, workflow, c.input)
		checkpoints := 0
		h.runner.checkpoint = func(progress *kernel.RunActivationResult) {
			checkpoints += len(progress.GetCommands().GetCommands())
		}
		h.expect(false, "value-0", "timer-1")
		h.fire("timer-1")
		h.expect(false, "value-0 (known)", "timer-1 (known)", c.want)
		if runs != 1 || checkpoints != 1 {
			t.Errorf("it ran %d times and was handed over early %d times", runs, checkpoints)
		}
	}

	// A release check runs no closure that its history does not hold.
	runs = 0
	h := newHistory(t, workflow, "false")
	a := h.activation(false)
	a.Mode = kernel.ActivationMode_ACTIVATION_MODE_VERIFY
	if calls := h.runner.answer(a).GetCommands().GetCommands(); runs != 0 || len(calls) != 0 {
		t.Errorf("a release check ran it %d times and made %v", runs, calls)
	}
}

func TestCodeThatCannotGoOn(t *testing.T) {
	t.Run("it panics", func(t *testing.T) {
		newHistory(t, Workflow("panics", func(ctx *WorkflowContext, _ empty) (empty, error) {
			ctx.ExecuteTask(testStep, "a")
			panic("oh no")
		}), "{}").expect(false, "task-0 step", "fail workflow panicked: oh no")
	})
	t.Run("it panics beside the workflow", func(t *testing.T) {
		newHistory(t, Workflow("panics-beside", func(ctx *WorkflowContext, _ empty) (empty, error) {
			return ctx.Go(func(*WorkflowContext) (empty, error) { panic("oh no") }).Get()
		}), "{}").expect(false, "fail workflow panicked: oh no")
	})
	t.Run("it ends its goroutine", func(t *testing.T) {
		newHistory(t, Workflow("goexit", func(*WorkflowContext, empty) (empty, error) {
			runtime.Goexit()
			return empty{}, nil
		}), "{}").expect(false, "fail workflow panicked: it called runtime.Goexit")
	})
	t.Run("its input does not fit", func(t *testing.T) {
		h := newHistory(t, Workflow("input", func(_ *WorkflowContext, n int) (int, error) { return n, nil }), `"text"`)
		if failure := h.runner.answer(h.activation(false)).GetWorkflowFailed(); !failure.GetNonRetryable() || !strings.Contains(failure.GetMessage(), `workflow "input"`) {
			t.Errorf("got %v", failure)
		}
	})
	t.Run("it blocks", func(t *testing.T) {
		block := make(chan struct{})
		h := newHistory(t, Workflow("blocks", func(ctx *WorkflowContext, _ empty) (empty, error) {
			// Time in a closure does not count.
			if _, err := ctx.Execute("slow", func() (empty, error) { time.Sleep(150 * time.Millisecond); return empty{}, nil }); err != nil {
				return empty{}, err
			}
			<-block
			return empty{}, ctx.Sleep(time.Second)
		}), "{}")
		h.runner.stuckAfter = 100 * time.Millisecond
		began := time.Now()
		problem := h.runner.answer(h.activation(true)).GetProtocolError()
		if !strings.Contains(problem.GetMessage(), `workflow "blocks" ran for 100ms without waiting`) {
			t.Errorf("got %v", problem)
		}
		if took := time.Since(began); took < 250*time.Millisecond {
			t.Errorf("it was given up on after %v", took)
		}
		close(block)
	})
	t.Run("it uses its context from another goroutine", func(t *testing.T) {
		newHistory(t, Workflow("foreign", func(ctx *WorkflowContext, _ empty) (string, error) {
			errs := make(chan error)
			go func() {
				_, err := ctx.ExecuteTask(testStep, "a").Get()
				errs <- err
				errs <- ctx.Sleep(time.Second)
				_, err = ctx.Go(func(*WorkflowContext) (int, error) { return 1, nil }).Get()
				errs <- err
			}()
			for range 3 {
				if err := <-errs; !errors.Is(err, errForeignGoroutine) {
					return "", fmt.Errorf("got %v", err)
				}
			}
			return "refused", nil
		}), "{}").expect(false, `complete "refused"`)
	})
}

func TestTaskOptions(t *testing.T) {
	declared := Task("declared", func(TaskContext, int) (int, error) { return 0, nil }).
		Retry(5).Timeout(time.Minute).HeartbeatTimeout(10 * time.Second).Priority(2)
	h := newHistory(t, Workflow("options", func(ctx *WorkflowContext, _ empty) (string, error) {
		ctx.ExecuteTask(declared, 1)
		ctx.ExecuteTask(declared, 1).Priority(9).Timeout(time.Second).HeartbeatTimeout(2*time.Second).
			QueueTimeout(3*time.Second).RateLimit("openai/gpt-4o", 100).Header("tenant", "a").
			RetryPolicy(RetryPolicy{MaxAttempts: Unlimited, NonRetryableErrorTypes: []string{"Declined"}})
		_, bad := ctx.ExecuteTask(declared, 1).RateLimit("", 1).Priority(1).Get()
		_, worse := ctx.ExecuteTask(declared, 1).Timeout(-1).Get()
		late := ctx.ExecuteTask(declared, 1)
		if err := ctx.Sleep(time.Second); err != nil {
			return "", err
		}
		_, err := late.Priority(1).Get()
		return fmt.Sprint(bad, "; ", worse, "; ", err), nil
	}), "{}")
	calls := h.runner.answer(h.activation(false)).GetCommands().GetCommands()
	if len(calls) != 4 {
		t.Fatalf("%d calls, not the two whole ones, the late one and the timer", len(calls))
	}
	first, second := calls[0].GetRunTask(), calls[1].GetRunTask()
	if first.Priority != 2 || first.AttemptTimeout.AsDuration() != time.Minute || first.HeartbeatTimeout.AsDuration() != 10*time.Second ||
		first.RetryPolicy.MaxAttempts != 5 || first.RetryPolicy.FirstDelay.AsDuration() != time.Second || first.QueueTimeout != nil {
		t.Errorf("as declared: %v", first)
	}
	if second.Priority != 9 || second.AttemptTimeout.AsDuration() != time.Second || second.HeartbeatTimeout.AsDuration() != 2*time.Second ||
		second.QueueTimeout.AsDuration() != 3*time.Second || second.RateLimit.Key != "openai/gpt-4o" || second.RateLimit.Cost != 100 ||
		string(second.Headers["tenant"].Data) != `"a"` || second.RetryPolicy.MaxAttempts != 0 ||
		!slices.Equal(second.RetryPolicy.NeverRetryTypes, []string{"Declined"}) {
		t.Errorf("as called: %v", second)
	}

	h.recorded = []string{"task-0", "task-1", "task-4", "timer-5"}
	h.fire("timer-5")
	done := h.next(false)
	want := `orcher: task \"declared\": a rate limit needs a key; ` +
		`orcher: task \"declared\": a timeout must be above zero, got -1ns; ` +
		`orcher: task \"declared\": Priority was set after the task was sent; chain options onto ExecuteTask`
	if last := done[len(done)-1]; last != `complete "`+want+`"` {
		t.Errorf("got %s", last)
	}
	if !slices.Contains(done, "task-4 declared") {
		t.Errorf("the call whose option came late is gone: %q", done)
	}
}

// The values sdk-core publishes for its generator (random_v1.json), which
// every SDK must reproduce.
func TestRandomValuesAreSdkCores(t *testing.T) {
	data, err := os.ReadFile("testdata/random_v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var published struct {
		Cases []struct {
			Seed     string    `json:"seed"`
			Bits     []string  `json:"next_u64"`
			Below    []uint64  `json:"below_10"`
			Bools    []bool    `json:"next_bool"`
			Floats   []float64 `json:"next_f64"`
			Range    []int64   `json:"range_minus50_50"`
			Sample   []int     `json:"sample_5_of_20"`
			Shuffled []int     `json:"shuffle_0_to_9"`
			UUID     string    `json:"uuid"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(data, &published); err != nil {
		t.Fatal(err)
	}
	if len(published.Cases) == 0 {
		t.Fatal("no cases")
	}
	numbers := func(n int) []int {
		var all []int
		for i := range n {
			all = append(all, i)
		}
		return all
	}
	for _, c := range published.Cases {
		seed, err := hex.DecodeString(c.Seed)
		if err != nil {
			t.Fatal(err)
		}
		// The published values are drawn one after another, in this order.
		r := newRandom(seed)
		shuffled := numbers(10)
		check := func(name string, got, want any) {
			if !reflect.DeepEqual(got, want) {
				t.Errorf("seed %s: %s gives %v, not %v", c.Seed, name, got, want)
			}
		}
		check("next", repeat(len(c.Bits), func() string { return fmt.Sprint(r.next()) }), c.Bits)
		check("Random", repeat(len(c.Floats), r.Random), c.Floats)
		check("below", repeat(len(c.Below), func() uint64 { return r.below(10) }), c.Below)
		check("RandomRange", repeat(len(c.Range), func() int64 { return r.RandomRange(-50, 50) }), c.Range)
		check("Bool", repeat(len(c.Bools), r.Bool), c.Bools)
		r.Shuffle(shuffled)
		check("Shuffle", shuffled, c.Shuffled)
		check("ChooseMultiple", r.ChooseMultiple(numbers(20), 5), c.Sample)
		check("UUID", r.UUID(), c.UUID)
	}
}

func repeat[T any](n int, draw func() T) []T {
	var all []T
	for range n {
		all = append(all, draw())
	}
	return all
}
