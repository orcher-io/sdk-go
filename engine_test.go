package orcher

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// These tests run a worker and a client against an engine. ORCHER_TEST_SERVER
// is its URL; without it they are skipped.

type order struct {
	ID    string
	Email string
}

type counter struct{ calls atomic.Int32 }

func (c *counter) Count(_ TaskContext, by int) (int, error) { return int(c.calls.Add(int32(by))), nil }

var (
	engineSend = Task("engine-send", func(ctx TaskContext, o order) (string, error) {
		ctx.RecordUsage(120, 40).FinishReason("stop").Cost(0.0041, "USD")
		return "sent to " + o.Email, nil
	}).Retry(3)
	engineDouble = Task("engine-double", func(_ TaskContext, n int) (int, error) { return 2 * n, nil })
	engineCount  = TaskMethod("engine-count", (*counter).Count)
	engineFlaky  = Task("engine-flaky", func(ctx TaskContext, _ empty) (int, error) {
		if ctx.Attempt() < 3 {
			return 0, errors.New("not yet")
		}
		return ctx.Attempt(), nil
	}).RetryPolicy(RetryPolicy{MaxAttempts: 3, InitialInterval: 100 * time.Millisecond})
	engineDecline = Task("engine-decline", func(TaskContext, empty) (empty, error) {
		return empty{}, fmt.Errorf("charging: %w", NewNonRetryableError("CardDeclined", "card declined"))
	})
	enginePanic = Task("engine-panic", func(TaskContext, empty) (empty, error) {
		panic("a test panic")
	}).Retry(1)
	engineStopped = make(chan error, 1)
	engineWaits   = Task("engine-waits", func(ctx TaskContext, _ empty) (empty, error) {
		<-ctx.Done()
		engineStopped <- context.Cause(ctx)
		return empty{}, ctx.Err()
	}).Retry(1)

	engineConfirm = Workflow("engine-confirm", func(ctx *WorkflowContext, o order) (string, error) {
		return ctx.ExecuteTask(engineSend, o).Header("tenant", "!").RateLimit("email", 1).Priority(5).Get()
	})
	engineClosures atomic.Int32
	engineEach     = Workflow("engine-each", func(ctx *WorkflowContext, n int) ([]int, error) {
		first, second := ctx.ExecuteTask(engineDouble, n), ctx.ExecuteTask(engineDouble, n+1)
		third := ctx.Go(func(ctx *WorkflowContext) (int, error) {
			if err := ctx.Sleep(50 * time.Millisecond); err != nil {
				return 0, err
			}
			return ctx.ExecuteTask(engineDouble, n+2).Get()
		})
		noted, err := ctx.Execute("note", func() (int, error) { return int(engineClosures.Add(1)), nil })
		if err != nil {
			return nil, err
		}
		b, err := second.Get()
		if err != nil {
			return nil, err
		}
		a, err := first.Get()
		if err != nil {
			return nil, err
		}
		c, err := third.Get()
		return []int{a, b, c, noted}, err
	})
	engineSteady = Workflow("engine-steady", func(ctx *WorkflowContext, _ empty) (bool, error) {
		id, now := ctx.Random().UUID(), ctx.Time().Now()
		recorded, err := ctx.Execute("first", func() ([2]string, error) {
			return [2]string{id, now.Format(time.RFC3339Nano)}, nil
		})
		if err != nil {
			return false, err
		}
		if err := ctx.Sleep(10 * time.Millisecond); err != nil {
			return false, err
		}
		if !ctx.Time().Now().After(now) {
			return false, errors.New("the clock did not move over a wait")
		}
		return recorded == [2]string{id, now.Format(time.RFC3339Nano)}, nil
	})
	engineFailures = Workflow("engine-failures", func(ctx *WorkflowContext, _ empty) ([]string, error) {
		attempts, err := ctx.ExecuteTask(engineFlaky, empty{}).Get()
		seen := []string{fmt.Sprint(attempts, err)}
		for _, task := range []*TaskDef[empty, empty]{engineDecline, enginePanic} {
			_, err := ctx.ExecuteTask(task, empty{}).Get()
			failed, ok := errors.AsType[*TaskFailedError](err)
			if !ok {
				return nil, fmt.Errorf("%s: %w", task.Name(), err)
			}
			seen = append(seen, fmt.Sprint(failed.ErrorType, "/", failed.Attempts, "/", failed.Code, "/", failed.Reason))
		}
		for range 2 {
			_, err = ctx.Execute("fails", func() (int, error) { return 0, NewApplicationError("Odd", "odd") })
			seen = append(seen, err.Error())
			if err := ctx.Sleep(time.Millisecond); err != nil {
				return nil, err
			}
		}
		return seen, nil
	})
	engineFails = Workflow("engine-fails", func(ctx *WorkflowContext, _ empty) (empty, error) {
		return empty{}, errors.New("the workflow gave up")
	})
	engineCancelled = Workflow("engine-cancelled", func(ctx *WorkflowContext, cleanUp bool) (string, error) {
		_, err := ctx.ExecuteTask(engineWaits, empty{}).Get()
		if errors.Is(err, ErrWorkflowCanceled) && cleanUp {
			n, err := ctx.ExecuteTask(engineDouble, 21).Get()
			return fmt.Sprint("cleaned up ", n, ctx.IsCancelRequested()), err
		}
		return "", err
	})
	engineLong = Workflow("engine-long", func(ctx *WorkflowContext, steps int) (int, error) {
		sum := 0
		for i := range steps {
			n, err := ctx.ExecuteTask(engineCount, 1).Get()
			if err != nil {
				return 0, err
			}
			if n > 0 {
				sum += i
			}
		}
		return sum, nil
	})
)

var (
	engineChild = Workflow("engine-child", func(ctx *WorkflowContext, n int) (int, error) {
		if n < 0 {
			return 0, errors.New("it is negative")
		}
		by, err := ctx.WaitForEvent[int]("by")
		return n * by, err
	})
	engineParent = Workflow("engine-parent", func(ctx *WorkflowContext, _ empty) (string, error) {
		child, err := ctx.StartChildWorkflow(engineChild, 6).WorkflowID(ctx.WorkflowID() + "/mine").Get()
		if err != nil {
			return "", err
		}
		stopped, err := ctx.StartChildWorkflow(engineChild, 1).Get()
		if err != nil {
			return "", err
		}
		_, negative := ctx.ExecuteChildWorkflow(engineChild, -1).Get()
		if err := child.SendEvent("by", 7); err != nil {
			return "", err
		}
		product, err := child.Result()
		if err != nil {
			return "", err
		}
		if err := stopped.Cancel(); err != nil {
			return "", err
		}
		_, cancelled := stopped.Result()
		codes := ""
		for _, err := range []error{negative, cancelled} {
			failed, ok := errors.AsType[*ChildWorkflowFailedError](err)
			if !ok {
				return "", fmt.Errorf("a child ended with %v", err)
			}
			codes += fmt.Sprint(" ", failed.Reason, ";")
		}
		return fmt.Sprint(product, codes, " ", child.RunID() != ""), nil
	})
	engineItems = Query("engine-items", func(ctx *WorkflowContext, _ empty) ([]string, error) {
		items, _, err := ctx.GetState[[]string]("items")
		return items, err
	})
	engineAdd = Update("engine-add", func(ctx *WorkflowContext, item string) (int, error) {
		if item == "" {
			return 0, errors.New("an item needs a name")
		}
		items, _, err := ctx.GetState[[]string]("items")
		if err != nil {
			return 0, err
		}
		items = append(items, item)
		return len(items), ctx.SetState("items", items)
	})
	engineCart = Workflow("engine-cart", func(ctx *WorkflowContext, _ empty) ([]string, error) {
		_, early, err := ctx.WaitForEventWithTimeout[string]("pay", 200*time.Millisecond)
		if err != nil || early {
			return nil, fmt.Errorf("paid early: %v, %w", early, err)
		}
		card, paid, err := ctx.WaitForEventWithTimeout[string]("pay", time.Minute)
		if err != nil || !paid {
			return nil, fmt.Errorf("paid: %v, %w", paid, err)
		}
		items, _, err := ctx.GetState[[]string]("items")
		return append(items, card), err
	})
	engineRestarts = Workflow("engine-restarts", func(ctx *WorkflowContext, n int) (string, error) {
		if !ctx.Patched("counting") {
			return "", errors.New("a new run is not patched")
		}
		if err := ctx.Sleep(time.Millisecond); err != nil {
			return "", err
		}
		if n < 3 {
			return "", ctx.RestartFresh(n + 1)
		}
		return fmt.Sprint("run ", n, ctx.Patched("counting")), nil
	})
)

func TestOnAnEngine(t *testing.T) {
	server := os.Getenv("ORCHER_TEST_SERVER")
	if server == "" {
		t.Skip("ORCHER_TEST_SERVER is not set")
	}
	for _, live := range []int{0, 50} {
		t.Run(fmt.Sprintf("holding %d runs", live), func(t *testing.T) { onAnEngine(t, server, live) })
	}
}

func onAnEngine(t *testing.T, server string, live int) {
	queue := "go-" + newUUID()
	worker, err := NewWorkerBuilder().ServerURL(server).TaskQueue(queue).MaxLiveRuns(live).
		Workflows(engineConfirm, engineEach, engineSteady, engineFailures, engineFails, engineCancelled, engineLong,
			engineChild, engineParent, engineCart, engineRestarts).
		Tasks(engineSend, engineDouble, engineCount, engineFlaky, engineDecline, enginePanic, engineWaits).
		Build(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.Run(t.Context()); err == nil || !strings.Contains(err.Error(), "engine-count") {
		t.Fatalf("a worker with no counter ran: %v", err)
	}
	if err := worker.RegisterTaskInstance(&counter{}); err != nil {
		t.Fatal(err)
	}
	ran := make(chan error, 1)
	ctx, stop := context.WithCancel(t.Context())
	go func() { ran <- worker.Run(ctx) }()
	defer func() {
		stop()
		if err := <-ran; err != nil {
			t.Errorf("the worker did not stop cleanly: %v", err)
		}
	}()

	client, err := NewClient(ctx, ClientConfig{ServerURL: server})
	if err != nil {
		t.Fatal(err)
	}
	options := StartWorkflowOptions{TaskQueue: queue}
	limited, done := context.WithTimeout(ctx, 60*time.Second)
	defer done()

	t.Run("work", func(t *testing.T) {
		t.Run("a task", func(t *testing.T) {
			t.Parallel()
			check(t, limited, client, engineConfirm, order{"1", "<a@b.c>"}, options, "sent to <a@b.c>")
		})
		t.Run("steps at once", func(t *testing.T) {
			t.Parallel()
			got := result(t, limited, client, engineEach, 10, options)
			if !slices.Equal(got[:3], []int{20, 22, 24}) {
				t.Errorf("got %v", got)
			}
		})
		t.Run("time and random values", func(t *testing.T) {
			t.Parallel()
			check(t, limited, client, engineSteady, empty{}, options, true)
		})
		t.Run("failures", func(t *testing.T) {
			t.Parallel()
			got := result(t, limited, client, engineFailures, empty{}, options)
			want := []string{
				"3 <nil>",
				"CardDeclined/1/application/charging: card declined",
				"TaskExecutionError/1/application/task panicked: a test panic",
				`step "fails" failed: odd`,
				`step "fails" failed: odd`,
			}
			if !slices.Equal(got, want) {
				t.Errorf("got  %q\nwant %q", got, want)
			}
		})
		t.Run("a workflow that fails", func(t *testing.T) {
			t.Parallel()
			handle, err := client.StartWorkflow(limited, engineFails, empty{}, options)
			if err != nil {
				t.Fatal(err)
			}
			_, err = handle.Result(limited)
			failed, ok := errors.AsType[*WorkflowError](err)
			if !ok || failed.Code != CodeWorkflowExecutionFailed || !strings.Contains(failed.Message, "gave up") {
				t.Errorf("got %#v", err)
			}
			if status, err := handle.Status(limited); err != nil || status != StatusFailed {
				t.Errorf("its status is %v, %v", status, err)
			}
		})
		t.Run("children", func(t *testing.T) {
			t.Parallel()
			check(t, limited, client, engineParent, empty{}, options, "42 it is negative; Child workflow was cancelled; true")
		})
		t.Run("a restart", func(t *testing.T) {
			t.Parallel()
			check(t, limited, client, engineRestarts, 1, options, "run 3 true")
		})
		t.Run("events, a query and updates", func(t *testing.T) {
			t.Parallel()
			cart, err := client.StartWorkflow(limited, engineCart, empty{}, options)
			if err != nil {
				t.Fatal(err)
			}
			for i, item := range []string{"tea", "milk"} {
				if n, err := cart.Update(limited, engineAdd, item); err != nil || n != i+1 {
					t.Errorf("adding %s: %d, %v", item, n, err)
				}
			}
			if _, err := cart.Update(limited, engineAdd, ""); err == nil || !strings.Contains(err.Error(), "an item needs a name") {
				t.Errorf("adding nothing: %v", err)
			}
			if items, err := cart.Query(limited, engineItems, empty{}); err != nil || !slices.Equal(items, []string{"tea", "milk"}) {
				t.Errorf("asked, it has %q, %v", items, err)
			}
			time.Sleep(300 * time.Millisecond) // past its first wait
			if err := cart.SendEvent(limited, "pay", "visa"); err != nil {
				t.Fatal(err)
			}
			if items, err := cart.Result(limited); err != nil || !slices.Equal(items, []string{"tea", "milk", "visa"}) {
				t.Errorf("it ended with %q, %v", items, err)
			}
		})
		t.Run("a long history", func(t *testing.T) {
			t.Parallel()
			check(t, limited, client, engineLong, 60, options, 60*59/2)
		})
	})

	for _, cleanUp := range []bool{true, false} {
		t.Run(fmt.Sprintf("cancelled, cleaning up %v", cleanUp), func(t *testing.T) {
			handle, err := client.StartWorkflow(limited, engineCancelled, cleanUp, options)
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second) // the task is running
			if err := handle.Cancel(limited); err != nil {
				t.Fatal(err)
			}
			got, err := handle.Result(limited)
			if cleanUp {
				if got != "cleaned up 42 true" || err != nil {
					t.Errorf("got %q, %v", got, err)
				}
			} else if cancelled, ok := errors.AsType[*WorkflowError](err); !ok || cancelled.Code != CodeWorkflowCanceled {
				t.Errorf("got %q, %v", got, err)
			}
			select {
			case cause := <-engineStopped:
				if !errors.Is(cause, ErrTaskCanceled) {
					t.Errorf("the task's context ended for %v", cause)
				}
			case <-limited.Done():
				t.Error("the task was not told to stop")
			}
		})
	}

	t.Run("a deadline and a taken id", func(t *testing.T) {
		named := StartWorkflowOptions{TaskQueue: "nobody-" + queue, WorkflowID: newUUID()}
		handle, err := client.StartWorkflow(limited, engineConfirm, order{}, named)
		if err != nil {
			t.Fatal(err)
		}
		short, done := context.WithTimeout(limited, 300*time.Millisecond)
		defer done()
		if _, err := handle.Result(short); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("waiting past the deadline: %v", err)
		}
		_, err = client.StartWorkflow(limited, engineConfirm, order{}, named)
		taken, ok := errors.AsType[*WorkflowError](err)
		if !ok || taken.Code != CodeWorkflowAlreadyExists || taken.RunID != handle.RunID() {
			t.Errorf("starting it again: %#v", err)
		}
		if err := handle.Terminate(limited, "the test is over"); err != nil {
			t.Error(err)
		}
		_, err = client.GetWorkflowHandle(engineConfirm, newUUID()).Result(limited)
		if err == nil || !strings.Contains(err.Error(), "not found") {
			t.Errorf("a workflow that does not exist: %v", err)
		}
	})
}

func result[I, O any](t *testing.T, ctx context.Context, client *Client, workflow *WorkflowDef[I, O], input I, options StartWorkflowOptions) O {
	t.Helper()
	handle, err := client.StartWorkflow(ctx, workflow, input, options)
	if err != nil {
		t.Fatal(err)
	}
	got, err := handle.Result(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func check[I any, O comparable](t *testing.T, ctx context.Context, client *Client, workflow *WorkflowDef[I, O], input I, options StartWorkflowOptions, want O) {
	t.Helper()
	if got := result(t, ctx, client, workflow, input, options); got != want {
		t.Errorf("got %v, want %v", got, want)
	}
}
