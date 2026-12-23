package orchertest_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	orcher "github.com/orcher-io/sdk-go"
	"github.com/orcher-io/sdk-go/orchertest"
)

// between is a workflow waiting an hour to be retried.
func between(t *testing.T, timeout time.Duration) (*orchertest.TestWorkflowEnvironment, *orchertest.TestWorkflowHandle[string]) {
	t.Helper()
	retried := orcher.Workflow("retried", func(ctx *orcher.WorkflowContext, _ none) (string, error) {
		if err := ctx.RegisterUpdateHandler(add, func(string) (int, error) { return 1, nil }); err != nil {
			return "", err
		}
		if ctx.Attempt() == 1 {
			return "", errors.New("not yet")
		}
		return ctx.WaitForEvent[string]("go")
	})
	env := orchertest.NewTestWorkflowEnvironment()
	run, err := env.StartWorkflow(retried, none{}, orcher.StartWorkflowOptions{
		WorkflowExecutionTimeout: timeout,
		RetryPolicy:              &orcher.RetryPolicy{InitialInterval: time.Hour, MaxInterval: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	if status := run.Status(); status != orcher.StatusRunning {
		t.Fatalf("waiting to be retried it is %v", status)
	}
	return env, run
}

func code(err error) orcher.ErrorCode {
	var failed *orcher.WorkflowError
	if errors.As(err, &failed) {
		return failed.Code
	}
	return ""
}

func TestBetweenAttempts(t *testing.T) {
	env, run := between(t, 0)
	start := env.CurrentTime()
	if _, err := run.Update(add, "tea"); err == nil || !strings.Contains(err.Error(), "waits to be retried") {
		t.Errorf("an update: %v", err)
	}
	if err := run.SendEvent("go", "went"); err != nil {
		t.Error(err)
	}
	if got, err := run.Result(); got != "went" || err != nil || env.CurrentTime().Sub(start) != time.Hour {
		t.Errorf("an event: %q, %v at %v", got, err, env.CurrentTime().Sub(start))
	}

	_, run = between(t, 0)
	run.Terminate("enough")
	if _, err := run.Result(); code(err) != orcher.CodeWorkflowTerminated {
		t.Errorf("terminated: %v", err)
	}
	_, run = between(t, 0)
	run.Cancel()
	if _, err := run.Result(); code(err) != orcher.CodeWorkflowCanceled {
		t.Errorf("cancelled: %v", err)
	}
	_, run = between(t, time.Minute)
	if _, err := run.Result(); code(err) != orcher.CodeWorkflowTimeout {
		t.Errorf("timed out: %v", err)
	}
}

func TestCancelledWhileATaskWaitsToBeRetried(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	env.MockTask(charge).FailsWith(errors.New("busy"))
	run, err := env.StartWorkflow(order, 1, orcher.StartWorkflowOptions{})
	if err != nil {
		t.Fatal(err)
	}
	run.Cancel()
	if _, err := run.Result(); code(err) != orcher.CodeWorkflowCanceled {
		t.Errorf("got %v", err)
	}
	env.AdvanceTime(24 * time.Hour)
	if n := env.TaskCallCount(charge); n != 1 {
		t.Errorf("the task ran %d times", n)
	}
}

func TestAMockCanUseTheEnvironment(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	other, err := env.StartWorkflow(waits, none{}, orcher.StartWorkflowOptions{})
	if err != nil {
		t.Fatal(err)
	}
	env.MockTask(charge).WithFn(func(int) (string, error) { return "paid", other.SendEvent("go", "from the mock") })
	if got, err := env.ExecuteWorkflow(order, 1); got != "paid" || err != nil {
		t.Errorf("got %q, %v", got, err)
	}
	if got, err := other.Result(); got != "from the mock" || err != nil {
		t.Errorf("the other got %q, %v", got, err)
	}
}

func TestUpdatesStayWhereTheyWereAnswered(t *testing.T) {
	log := orcher.Workflow("log", func(ctx *orcher.WorkflowContext, _ none) (string, error) {
		said := ""
		if err := ctx.RegisterUpdateHandler(add, func(s string) (int, error) { said += s; return len(said), nil }); err != nil {
			return "", err
		}
		for range 2 {
			if err := ctx.Sleep(time.Hour); err != nil {
				return "", err
			}
			said += "|"
		}
		return said, nil
	})
	env := orchertest.NewTestWorkflowEnvironment()
	run, err := env.StartWorkflow(log, none{}, orcher.StartWorkflowOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i, s := range []string{"a", "b"} {
		if n, err := run.Update(add, s); n != 1+2*i || err != nil {
			t.Errorf("%s: %d, %v", s, n, err)
		}
		env.AdvanceTime(time.Hour)
	}
	if got, err := run.Result(); got != "a|b|" || err != nil {
		t.Errorf("got %q, %v", got, err)
	}
}

func TestDefinitionsWithoutAFunction(t *testing.T) {
	if _, err := orchertest.NewTestWorkflowEnvironment().ExecuteWorkflow(distant, 1); err == nil || !strings.Contains(err.Error(), "another program runs it") {
		t.Errorf("a workflow: %v", err)
	}
	ctx, _ := orchertest.NewTestTaskContext().Build()
	if _, err := orchertest.RunTask(ctx, charge, 1); err == nil || !strings.Contains(err.Error(), "another program runs it") {
		t.Errorf("a task: %v", err)
	}
}
