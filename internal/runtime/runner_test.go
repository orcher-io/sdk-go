package runtime_test

import (
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	orcher "github.com/orcher-io/sdk-go"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	engine "github.com/orcher-io/sdk-go/internal/runtime"
)

var testStep = orcher.Task("step", func(_ orcher.TaskContext, in string) (string, error) { return in, nil })

// Two lines of steps race. Whichever order their steps end in, a replay that
// is given everything at once takes the steps in the order they first took.
func TestAReplayRepeatsTheOrderOfParallelSteps(t *testing.T) {
	workflow := orcher.Workflow("parallel", func(ctx *orcher.WorkflowContext, _ empty) ([]string, error) {
		line := func(name string) *orcher.Future[string] {
			return ctx.Go(func(ctx *orcher.WorkflowContext) (string, error) {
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
	live.Expect(true, "task-0 step", "task-1 step")
	live.Complete("task-1", `"b"`) // the second line goes first
	live.Expect(true, "task-2 step")
	live.Complete("task-0", `"a"`)
	live.Expect(true, "task-3 step")

	replayed.Resolutions, replayed.Recorded = live.Resolutions, live.Recorded
	replayed.Expect(false, "task-0 step (known)", "task-1 step (known)", "task-2 step", "task-3 step")
	replayed.Complete("task-3", `"A"`)
	replayed.Complete("task-2", `"B"`)
	replayed.Expect(false, "task-0 step (known)", "task-1 step (known)", "task-2 step (known)", "task-3 step (known)", `complete ["A","B"]`)
}

func TestAHeldRunGoesOnWhereItWaited(t *testing.T) {
	started := 0
	workflow := orcher.Workflow("held", func(ctx *orcher.WorkflowContext, _ empty) (string, error) {
		started++
		if err := ctx.Sleep(time.Second); err != nil {
			return "", err
		}
		return ctx.ExecuteTask(testStep, "x").Get()
	})
	h := newHistory(t, workflow, "{}")
	h.Expect(true, "timer-0")
	h.Fire("timer-0")
	h.Expect(true, "task-1 step")
	h.Complete("task-1", `"y"`)

	// A worker that does not hold it says so, and is sent it whole.
	other := newRunner(workflow)
	if kind := other.Answer(h.Activation(true)).GetProtocolError().GetKind(); kind != kernel.ProtocolErrorKind_PROTOCOL_ERROR_KIND_RUN_NOT_HELD {
		t.Errorf("a run not held was answered with %v", kind)
	}
	h.Expect(true, `complete "y"`)
	if started != 1 {
		t.Errorf("the code started %d times", started)
	}
	if h.Runner.Held() != 0 {
		t.Error("a run that ended is still held")
	}
}

func TestADroppedRunEndsItsGoroutines(t *testing.T) {
	cleaned := 0
	workflow := orcher.Workflow("dropped", func(ctx *orcher.WorkflowContext, _ empty) (empty, error) {
		defer func() { cleaned++ }()
		defer ctx.Sleep(time.Second) // waits while it is being dropped
		ctx.Go(func(ctx *orcher.WorkflowContext) (empty, error) {
			defer func() { cleaned++ }()
			return empty{}, ctx.Sleep(time.Minute)
		})
		return empty{}, ctx.Sleep(time.Hour)
	})
	before := runtime.NumGoroutine()
	h := newHistory(t, workflow, "{}")
	h.Next(true)
	h.Runner.Answer(&kernel.RunActivation{ReleaseRuns: []string{"r"}})
	if cleaned != 2 || h.Runner.Held() != 0 {
		t.Errorf("%d of 2 deferred functions ran, and %d runs are held", cleaned, h.Runner.Held())
	}
	for deadline := time.Now().Add(5 * time.Second); runtime.NumGoroutine() > before; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines, %d before", runtime.NumGoroutine(), before)
		}
	}
}

func TestCancellationIsLearnedAtTheFirstWaitWithNoEarlierOutcome(t *testing.T) {
	workflow := orcher.Workflow("cancel", func(ctx *orcher.WorkflowContext, _ empty) (string, error) {
		if _, err := ctx.ExecuteTask(testStep, "a").Get(); err != nil {
			return "", errors.New("the first step ended before the request, and was lost")
		}
		if _, err := ctx.ExecuteTask(testStep, "b").Get(); !errors.Is(err, orcher.ErrWorkflowCanceled) {
			return "", fmt.Errorf("the second wait returned %v", err)
		}
		return ctx.ExecuteTask(testStep, "cleanup").Get()
	})
	t.Run("before the second step was sent", func(t *testing.T) {
		h := newHistory(t, workflow, "{}")
		h.Expect(false, "task-0 step")
		h.Complete("task-0", `"a"`)
		h.Cancel()
		h.Expect(false, "task-0 step (known)", "task-2 step") // the second is never sent
		h.Complete("task-2", `"done"`)
		h.Expect(false, "task-0 step (known)", "task-2 step (known)", `complete "done"`)
	})
	t.Run("while the second step ran", func(t *testing.T) {
		h := newHistory(t, workflow, "{}")
		h.Expect(false, "task-0 step")
		h.Complete("task-0", `"a"`)
		h.Expect(false, "task-0 step (known)", "task-1 step")
		h.Cancel()
		h.Complete("task-1", `"b"`) // too late
		h.Expect(false, "task-0 step (known)", "task-1 step (known)", "task-2 step")
	})
	t.Run("a workflow that returns it is cancelled", func(t *testing.T) {
		h := newHistory(t, orcher.Workflow("cancelled", func(ctx *orcher.WorkflowContext, _ empty) (empty, error) {
			return empty{}, fmt.Errorf("sleeping: %w", ctx.Sleep(time.Hour))
		}), "{}")
		h.Expect(true, "timer-0")
		h.Cancel()
		h.Expect(true, "cancelled")
	})
}

func TestAClosureRunsOnce(t *testing.T) {
	runs := 0
	workflow := orcher.Workflow("closure", func(ctx *orcher.WorkflowContext, fails bool) (string, error) {
		value, err := ctx.Execute("read", func() (int, error) {
			runs++
			if fails {
				return 0, orcher.NewApplicationError("Odd", "odd")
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
		h.Runner.Checkpoint = func(progress *kernel.RunActivationResult) {
			checkpoints += len(progress.GetCommands().GetCommands())
		}
		h.Expect(false, "value-0", "timer-1")
		h.Fire("timer-1")
		h.Expect(false, "value-0 (known)", "timer-1 (known)", c.want)
		if runs != 1 || checkpoints != 1 {
			t.Errorf("it ran %d times and was handed over early %d times", runs, checkpoints)
		}
	}

	// A release check runs no closure that its history does not hold.
	runs = 0
	h := newHistory(t, workflow, "false")
	a := h.Activation(false)
	a.Mode = kernel.ActivationMode_ACTIVATION_MODE_VERIFY
	if calls := h.Runner.Answer(a).GetCommands().GetCommands(); runs != 0 || len(calls) != 0 {
		t.Errorf("a release check ran it %d times and made %v", runs, calls)
	}
}

func TestCodeThatCannotGoOn(t *testing.T) {
	t.Run("it panics", func(t *testing.T) {
		newHistory(t, orcher.Workflow("panics", func(ctx *orcher.WorkflowContext, _ empty) (empty, error) {
			ctx.ExecuteTask(testStep, "a")
			panic("oh no")
		}), "{}").Expect(false, "task-0 step", "fail workflow panicked: oh no")
	})
	t.Run("it panics beside the workflow", func(t *testing.T) {
		newHistory(t, orcher.Workflow("panics-beside", func(ctx *orcher.WorkflowContext, _ empty) (empty, error) {
			return ctx.Go(func(*orcher.WorkflowContext) (empty, error) { panic("oh no") }).Get()
		}), "{}").Expect(false, "fail workflow panicked: oh no")
	})
	t.Run("it ends its goroutine", func(t *testing.T) {
		newHistory(t, orcher.Workflow("goexit", func(*orcher.WorkflowContext, empty) (empty, error) {
			runtime.Goexit()
			return empty{}, nil
		}), "{}").Expect(false, "fail workflow panicked: it called runtime.Goexit")
	})
	t.Run("its input does not fit", func(t *testing.T) {
		h := newHistory(t, orcher.Workflow("input", func(_ *orcher.WorkflowContext, n int) (int, error) { return n, nil }), `"text"`)
		if failure := h.Runner.Answer(h.Activation(false)).GetWorkflowFailed(); !failure.GetNonRetryable() || !strings.Contains(failure.GetMessage(), `workflow "input"`) {
			t.Errorf("got %v", failure)
		}
	})
	t.Run("it blocks", func(t *testing.T) {
		block := make(chan struct{})
		h := newHistory(t, orcher.Workflow("blocks", func(ctx *orcher.WorkflowContext, _ empty) (empty, error) {
			// Time in a closure does not count.
			if _, err := ctx.Execute("slow", func() (empty, error) { time.Sleep(150 * time.Millisecond); return empty{}, nil }); err != nil {
				return empty{}, err
			}
			<-block
			return empty{}, ctx.Sleep(time.Second)
		}), "{}")
		h.Runner.StuckAfter = 100 * time.Millisecond
		began := time.Now()
		problem := h.Runner.Answer(h.Activation(true)).GetProtocolError()
		if !strings.Contains(problem.GetMessage(), `workflow "blocks" ran for 100ms without waiting`) {
			t.Errorf("got %v", problem)
		}
		if took := time.Since(began); took < 250*time.Millisecond {
			t.Errorf("it was given up on after %v", took)
		}
		close(block)
	})
	t.Run("it uses its context from another goroutine", func(t *testing.T) {
		newHistory(t, orcher.Workflow("foreign", func(ctx *orcher.WorkflowContext, _ empty) (string, error) {
			errs := make(chan error)
			go func() {
				_, err := ctx.ExecuteTask(testStep, "a").Get()
				errs <- err
				errs <- ctx.Sleep(time.Second)
				_, err = ctx.Go(func(*orcher.WorkflowContext) (int, error) { return 1, nil }).Get()
				errs <- err
			}()
			for range 3 {
				if err := <-errs; !errors.Is(err, engine.ErrForeignGoroutine) {
					return "", fmt.Errorf("got %v", err)
				}
			}
			return "refused", nil
		}), "{}").Expect(false, `complete "refused"`)
	})
}

func TestTaskOptions(t *testing.T) {
	declared := orcher.Task("declared", func(orcher.TaskContext, int) (int, error) { return 0, nil }).
		Retry(5).Timeout(time.Minute).HeartbeatTimeout(10 * time.Second).Priority(2)
	h := newHistory(t, orcher.Workflow("options", func(ctx *orcher.WorkflowContext, _ empty) (string, error) {
		ctx.ExecuteTask(declared, 1)
		ctx.ExecuteTask(declared, 1).Priority(9).Timeout(time.Second).HeartbeatTimeout(2*time.Second).
			QueueTimeout(3*time.Second).RateLimit("openai/gpt-4o", 100).Header("tenant", "a").
			RetryPolicy(orcher.RetryPolicy{MaxAttempts: orcher.Unlimited, NonRetryableErrorTypes: []string{"Declined"}})
		_, bad := ctx.ExecuteTask(declared, 1).RateLimit("", 1).Priority(1).Get()
		_, worse := ctx.ExecuteTask(declared, 1).Timeout(-1).Get()
		late := ctx.ExecuteTask(declared, 1)
		if err := ctx.Sleep(time.Second); err != nil {
			return "", err
		}
		_, err := late.Priority(1).Get()
		return fmt.Sprint(bad, "; ", worse, "; ", err), nil
	}), "{}")
	calls := h.Runner.Answer(h.Activation(false)).GetCommands().GetCommands()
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

	h.Recorded = []string{"task-0", "task-1", "task-4", "timer-5"}
	h.Fire("timer-5")
	done := h.Next(false)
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
