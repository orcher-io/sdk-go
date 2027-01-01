package orchertest_test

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
)

type none = struct{}

var (
	charge = orcher.Task[int, string]("charge", nil)

	order = orcher.Workflow("order", func(ctx *orcher.WorkflowContext, cents int) (string, error) {
		return ctx.ExecuteTask(charge, cents).RetryPolicy(orcher.RetryPolicy{
			MaxAttempts: 3, InitialInterval: time.Minute, BackoffCoefficient: 2, MaxInterval: time.Hour,
			NonRetryableErrorTypes: []string{"Declined"},
		}).Get()
	})
	week = orcher.Workflow("week", func(ctx *orcher.WorkflowContext, _ none) (time.Duration, error) {
		from := ctx.Time().Now()
		err := ctx.Sleep(7 * 24 * time.Hour)
		return ctx.Time().Now().Sub(from), err
	})

	items = orcher.Query[none, []string]("items", nil)
	add   = orcher.Update[string, int]("add", nil)
	cart  = orcher.Workflow("cart", func(ctx *orcher.WorkflowContext, _ none) (string, error) {
		var held []string
		if err := ctx.RegisterQueryHandler(items, func(none) ([]string, error) { return held, nil }); err != nil {
			return "", err
		}
		if err := ctx.RegisterUpdateHandler(add, func(item string) (int, error) {
			if item == "" {
				return 0, orcher.NewApplicationError("Nameless", "an item needs a name")
			}
			held = append(held, item)
			return len(held), ctx.SetState("held", held)
		}); err != nil {
			return "", err
		}
		address, err := ctx.WaitForEvent[string]("checkout")
		return fmt.Sprint(held, " to ", address), err
	})

	double = orcher.Workflow("double", func(ctx *orcher.WorkflowContext, n int) (int, error) {
		if n < 0 {
			return 0, orcher.NewNonRetryableError("Negative", "it is negative")
		}
		return 2 * n, ctx.Sleep(time.Hour)
	})
	waits = orcher.Workflow("waits", func(ctx *orcher.WorkflowContext, _ none) (string, error) {
		return ctx.WaitForEvent[string]("go")
	})
	distant = orcher.Workflow[int, int]("distant", nil)
	parent  = orcher.Workflow("parent", func(ctx *orcher.WorkflowContext, n int) (string, error) {
		doubled, err := ctx.ExecuteChildWorkflow(double, n).Get()
		if err != nil {
			return "", err
		}
		child, err := ctx.StartChildWorkflow(waits, none{}).WorkflowID("the-child").Get()
		if err != nil {
			return "", err
		}
		if err := child.SendEvent("go", "went"); err != nil {
			return "", err
		}
		said, err := child.Result()
		if err != nil {
			return "", err
		}
		far, err := ctx.ExecuteChildWorkflow(distant, doubled).Get()
		return fmt.Sprint(doubled, said, far), err
	})
)

func TestRetriesUseTheTestClock(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	start, calls := env.CurrentTime(), 0
	env.MockTask(charge).WithFn(func(cents int) (string, error) {
		if calls++; calls < 3 {
			return "", errors.New("busy")
		}
		return fmt.Sprint("paid ", cents), nil
	})
	if got, err := env.ExecuteWorkflow(order, 5); got != "paid 5" || err != nil {
		t.Errorf("got %q, %v", got, err)
	}
	if n := env.TaskCallCount(charge); n != 3 {
		t.Errorf("ran %d times", n)
	}
	if inputs, err := env.TaskCalls(charge); !slices.Equal(inputs, []int{5, 5, 5}) || err != nil {
		t.Errorf("ran with %v, %v", inputs, err)
	}
	if took := env.CurrentTime().Sub(start); took != 3*time.Minute {
		t.Errorf("took %v", took)
	}
}

func TestATaskThatFails(t *testing.T) {
	for name, c := range map[string]struct {
		mock  func(*orchertest.MockBuilder[int, string])
		calls int
		want  string
	}{
		"not mocked":    {nil, 1, `task "charge" has no mock`},
		"every attempt": {func(m *orchertest.MockBuilder[int, string]) { m.FailsWith(errors.New("busy")) }, 3, "busy"},
		"a type to stop at": {func(m *orchertest.MockBuilder[int, string]) {
			m.FailsWith(orcher.NewApplicationError("Declined", "no"))
		}, 1, "no"},
		"past a sequence": {func(m *orchertest.MockBuilder[int, string]) { m.ReturnsSequence() }, 1, "has 0 values"},
	} {
		t.Run(name, func(t *testing.T) {
			env := orchertest.NewTestWorkflowEnvironment()
			if c.mock != nil {
				c.mock(env.MockTask(charge))
			}
			_, err := env.ExecuteWorkflow(order, 5)
			var failed *orcher.WorkflowError
			if !errors.As(err, &failed) || failed.Code != orcher.CodeWorkflowExecutionFailed || !strings.Contains(err.Error(), c.want) {
				t.Errorf("got %v", err)
			}
			if n := env.TaskCallCount(charge); n != c.calls {
				t.Errorf("ran %d times", n)
			}
		})
	}
}

func TestTimePasses(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	if took, err := env.ExecuteWorkflow(week, none{}); took != 7*24*time.Hour || err != nil {
		t.Errorf("took %v, %v", took, err)
	}
	run, err := env.StartWorkflow(week, none{}, orcher.StartWorkflowOptions{})
	if err != nil {
		t.Fatal(err)
	}
	env.AdvanceTime(6 * 24 * time.Hour)
	if status := run.Status(); status != orcher.StatusRunning {
		t.Errorf("after six days it is %v", status)
	}
	env.AdvanceTime(24 * time.Hour)
	if status := run.Status(); status != orcher.StatusCompleted {
		t.Errorf("after seven days it is %v", status)
	}
}

func TestEventsQueriesAndUpdates(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	run, err := env.StartWorkflow(cart, none{}, orcher.StartWorkflowOptions{WorkflowID: "cart-1"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := run.Result(); err == nil || !strings.Contains(err.Error(), `waits for the event "checkout"`) {
		t.Errorf("with no event: %v", err)
	}
	for i, item := range []string{"tea", "milk"} {
		if n, err := run.Update(add, item); n != i+1 || err != nil {
			t.Errorf("adding %s: %d, %v", item, n, err)
		}
	}
	if _, err := run.Update(add, ""); err == nil || !strings.Contains(err.Error(), "an item needs a name") {
		t.Errorf("adding nothing: %v", err)
	} else if failed, ok := errors.AsType[*orcher.UpdateFailedError](err); !ok || failed.Rejected || failed.UpdateName != "add" || failed.ErrorType != "Nameless" {
		t.Errorf("adding nothing: %#v", err)
	}
	unknown := orcher.Update[string, int]("remove", nil)
	if _, err := run.Update(unknown, "tea"); err == nil {
		t.Error("an update that no handler takes was answered")
	} else if failed, ok := errors.AsType[*orcher.UpdateFailedError](err); !ok || !failed.Rejected || failed.UpdateName != "remove" {
		t.Errorf("an update that no handler takes: %#v", err)
	}
	if held, err := run.Query(items, none{}); !slices.Equal(held, []string{"tea", "milk"}) || err != nil {
		t.Errorf("it holds %v, %v", held, err)
	}
	if held, found, err := run.GetState[[]string]("held"); len(held) != 2 || !found || err != nil {
		t.Errorf("its state is %v, %v, %v", held, found, err)
	}
	if err := run.SendEvent("checkout", "home"); err != nil {
		t.Error(err)
	}
	if got, err := run.Result(); got != "[tea milk] to home" || err != nil {
		t.Errorf("got %q, %v", got, err)
	}
	if held, err := run.Query(items, none{}); len(held) != 2 || err != nil {
		t.Errorf("once over it holds %v, %v", held, err)
	}
	if err := run.SendEvent("checkout", "again"); err == nil {
		t.Error("a workflow that is over took an event")
	}
}

func TestChildren(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	env.MockChildWorkflow(distant).After(time.Hour).WithFn(func(n int) (int, error) { return n + 1, nil })
	start := env.CurrentTime()
	if got, err := env.ExecuteWorkflow(parent, 4); got != "8went9" || err != nil {
		t.Errorf("got %q, %v", got, err)
	}
	if took := env.CurrentTime().Sub(start); took != 2*time.Hour {
		t.Errorf("took %v", took)
	}
	if _, err := env.ExecuteWorkflow(parent, -1); err == nil || !strings.Contains(err.Error(), "it is negative") {
		t.Errorf("a child that fails: %v", err)
	}
	if _, err := orchertest.NewTestWorkflowEnvironment().ExecuteWorkflow(parent, 1); err == nil || !strings.Contains(err.Error(), "MockChildWorkflow") {
		t.Errorf("a child from elsewhere: %v", err)
	}
}

func TestAParentTakesItsChildrenWithIt(t *testing.T) {
	leaves := orcher.Workflow("leaves", func(ctx *orcher.WorkflowContext, policy orcher.OrphanPolicy) (none, error) {
		_, err := ctx.StartChildWorkflow(waits, none{}).WorkflowID("left").OrphanPolicy(policy).Get()
		return none{}, err
	})
	for _, policy := range []orcher.OrphanPolicy{orcher.OrphanTerminate, orcher.OrphanAbandon, orcher.OrphanCancel} {
		env := orchertest.NewTestWorkflowEnvironment()
		if _, err := env.ExecuteWorkflow(leaves, policy); err != nil {
			t.Errorf("%v: %v", policy, err)
		}
		_, err := env.StartWorkflow(waits, none{}, orcher.StartWorkflowOptions{WorkflowID: "left"})
		if running := err != nil; running != (policy == orcher.OrphanAbandon) {
			t.Errorf("%v: left running is %v", policy, running)
		}
	}
}

func TestEndings(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	start := func(o orcher.StartWorkflowOptions) *orchertest.TestWorkflowHandle[string] {
		run, err := env.StartWorkflow(waits, none{}, o)
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	cancelled, terminated := start(orcher.StartWorkflowOptions{}), start(orcher.StartWorkflowOptions{})
	late := start(orcher.StartWorkflowOptions{WorkflowExecutionTimeout: time.Hour})
	cancelled.Cancel()
	terminated.Terminate("enough")
	for code, run := range map[orcher.ErrorCode]*orchertest.TestWorkflowHandle[string]{
		orcher.CodeWorkflowCanceled: cancelled, orcher.CodeWorkflowTerminated: terminated, orcher.CodeWorkflowTimeout: late,
	} {
		_, err := run.Result()
		var failed *orcher.WorkflowError
		if !errors.As(err, &failed) || failed.Code != code {
			t.Errorf("want %v, got %v", code, err)
		}
	}
}

func TestRestartsAndRetries(t *testing.T) {
	countdown := orcher.Workflow("countdown", func(ctx *orcher.WorkflowContext, n int) (string, error) {
		if n == 0 {
			return "done", nil
		}
		return "", ctx.RestartFresh(n - 1)
	})
	forever := orcher.Workflow("forever", func(ctx *orcher.WorkflowContext, n int) (string, error) {
		return "", ctx.RestartFresh(n)
	})
	third := orcher.Workflow("third", func(ctx *orcher.WorkflowContext, _ none) (int, error) {
		if ctx.Attempt() < 3 {
			return 0, errors.New("not yet")
		}
		return ctx.Attempt(), nil
	})
	env := orchertest.NewTestWorkflowEnvironment()
	if got, err := env.ExecuteWorkflow(countdown, 3); got != "done" || err != nil {
		t.Errorf("got %q, %v", got, err)
	}
	if _, err := env.ExecuteWorkflow(forever, 3); err == nil || !strings.Contains(err.Error(), "10000 times") {
		t.Errorf("restarting for ever: %v", err)
	}
	run, err := env.StartWorkflow(third, none{}, orcher.StartWorkflowOptions{RetryPolicy: &orcher.RetryPolicy{MaxAttempts: 3}})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := run.Result(); got != 3 || err != nil {
		t.Errorf("got %d, %v", got, err)
	}
}

func TestConcurrentStepsPatchesAndSessions(t *testing.T) {
	both := orcher.Workflow("both", func(ctx *orcher.WorkflowContext, _ none) (string, error) {
		slow := ctx.ExecuteTask(charge, 1)
		quick := ctx.Go(func(ctx *orcher.WorkflowContext) (time.Time, error) {
			err := ctx.Sleep(time.Second)
			return ctx.Time().Now(), err
		})
		at, err := quick.Get()
		if err != nil {
			return "", err
		}
		ran, err := ctx.Execute("measure", func() (int, error) { return 7, nil })
		if err != nil {
			return "", err
		}
		session, err := ctx.CreateSession(orcher.SessionOptions{})
		if err != nil {
			return "", err
		}
		defer session.Complete()
		held, err := session.ExecuteTask(charge, 2).Get()
		if err != nil {
			return "", err
		}
		paid, err := slow.Get()
		_, late, _ := ctx.WaitForEventWithTimeout[string]("never", time.Hour)
		return fmt.Sprint(paid, " ", held, " ", ran, " ", ctx.Patched("new"), " ", late, " ", ctx.Time().Now().Sub(at)), err
	})
	env := orchertest.NewTestWorkflowEnvironment()
	env.MockTask(charge).After(time.Minute).WithFn(func(n int) (string, error) { return fmt.Sprint("#", n), nil })
	want := fmt.Sprint("#1 #2 7 true false ", time.Hour+time.Minute)
	if got, err := env.ExecuteWorkflow(both, none{}); got != want || err != nil {
		t.Errorf("got %q, %v; want %q", got, err, want)
	}
}

func TestCodeThatIsNotDeterministic(t *testing.T) {
	runs := 0
	changes := orcher.Workflow("changes", func(ctx *orcher.WorkflowContext, _ none) (string, error) {
		if runs++; runs > 1 {
			return ctx.WaitForEvent[string]("go")
		}
		return ctx.ExecuteTask(charge, 1).Get()
	})
	env := orchertest.NewTestWorkflowEnvironment()
	env.MockTask(charge).Returns("paid")
	if _, err := env.ExecuteWorkflow(changes, none{}); err == nil || !strings.Contains(err.Error(), `is not deterministic: run again on the same history, it called nothing where it had called task "charge"`) {
		t.Errorf("got %v", err)
	}
}

func TestATaskOnItsOwn(t *testing.T) {
	export := orcher.Task("export", func(ctx orcher.TaskContext, n int) (string, error) {
		for i := range n {
			if err := ctx.HeartbeatWithDetails(i); err != nil {
				return "", err
			}
			if _, err := ctx.Stream("rows").Write(fmt.Sprint("row ", i)); err != nil {
				return "", err
			}
		}
		return fmt.Sprint(ctx.WorkflowID(), " ", ctx.Attempt(), " ", ctx.HeartbeatTimeout()), ctx.Heartbeat()
	})
	ctx, probe := orchertest.NewTestTaskContext().Context(t.Context()).WorkflowID("w").Attempt(2).HeartbeatTimeout(time.Second).Build()
	if got, err := orchertest.RunTask(ctx, export, 2); got != "w 2 1s" || err != nil {
		t.Errorf("got %q, %v", got, err)
	}
	if n := probe.HeartbeatCount(); n != 3 {
		t.Errorf("%d heartbeats", n)
	}
	if details, err := probe.HeartbeatDetails[int](); !slices.Equal(details, []int{0, 1}) || err != nil {
		t.Errorf("details %v, %v", details, err)
	}
	if rows, err := probe.StreamValues[string]("rows"); !slices.Equal(rows, []string{"row 0", "row 1"}) || err != nil {
		t.Errorf("rows %v, %v", rows, err)
	}
	probe.Cancel()
	if _, err := orchertest.RunTask(ctx, export, 1); !errors.Is(err, orcher.ErrTaskCanceled) || !probe.IsCancelled() || !errors.Is(context.Cause(ctx), orcher.ErrTaskCanceled) {
		t.Errorf("cancelled: %v", err)
	}
}

func TestAnActorOnItsOwn(t *testing.T) {
	counter := orcher.Actor("counter")
	increase := counter.Operation("increase", func(ctx orcher.ActorContext, by int) (int, error) {
		if by == 0 {
			return 0, errors.New("by nothing")
		}
		if _, err := ctx.Stream("changes").Write(by); err != nil {
			return 0, err
		}
		return ctx.State().Update("n", func(n int) int { return n + by })
	})
	actor := orchertest.NewTestActor(counter, "a")
	if err := actor.SetState("n", 10); err != nil {
		t.Fatal(err)
	}
	for _, want := range []int{12, 14} {
		if n, err := actor.Invoke(increase, 2); n != want || err != nil {
			t.Errorf("got %d, %v", n, err)
		}
	}
	if _, err := actor.Invoke(increase, 0); err == nil || !strings.Contains(err.Error(), "by nothing") {
		t.Errorf("got %v", err)
	}
	if n, found, err := actor.GetState[int]("n"); n != 14 || !found || err != nil {
		t.Errorf("it keeps %d, %v, %v", n, found, err)
	}
	if changes, err := actor.StreamValues[int]("changes"); !slices.Equal(changes, []int{2, 2}) || err != nil {
		t.Errorf("changes %v, %v", changes, err)
	}
}

func TestElapsedTimeIsSinceTheRunsStart(t *testing.T) {
	type reading struct{ Started, Now, Elapsed string }
	read := func(ctx *orcher.WorkflowContext) reading {
		clock := ctx.Time()
		return reading{clock.StartedAt().UTC().Format(time.RFC3339), clock.Now().UTC().Format(time.RFC3339), clock.Elapsed().String()}
	}
	clock := orcher.Workflow("clock", func(ctx *orcher.WorkflowContext, run int) ([]reading, error) {
		seen := []reading{read(ctx)}
		if err := ctx.Sleep(time.Hour); err != nil {
			return nil, err
		}
		seen = append(seen, read(ctx))
		if run == 1 {
			return nil, ctx.RestartFresh(2)
		}
		err := ctx.Sleep(30 * time.Minute)
		return append(seen, read(ctx)), err
	})
	env := orchertest.NewTestWorkflowEnvironment()
	env.SetCurrentTime(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	const start = "2027-01-01T00:00:00Z"
	want := []reading{{start, start, "0s"}, {start, "2027-01-01T01:00:00Z", "1h0m0s"}, {start, "2027-01-01T01:30:00Z", "1h30m0s"}}
	if got, err := env.ExecuteWorkflow(clock, 2); !slices.Equal(got, want) || err != nil {
		t.Errorf("got  %v, %v\nwant %v", got, err, want)
	}

	env = orchertest.NewTestWorkflowEnvironment()
	env.SetCurrentTime(time.Date(2026, 12, 31, 23, 0, 0, 0, time.UTC))
	if got, err := env.ExecuteWorkflow(clock, 1); !slices.Equal(got, want) || err != nil {
		t.Errorf("restarted after an hour:\ngot  %v, %v\nwant %v", got, err, want)
	}
}
