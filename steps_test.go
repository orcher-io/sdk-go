package orcher

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

func (h *history) event(name, value string) {
	h.resolve("", &kernel.Resolution{What: &kernel.Resolution_Event{Event: &kernel.EventArrived{Name: name, Payload: payloadOf([]byte(value))}}})
}

func (h *history) childEnds(id string, end kernel.End, value string) {
	outcome := &kernel.Outcome{End: end, Result: &kernel.Outcome_Value{Value: payloadOf([]byte(value))}}
	if end != kernel.End_END_COMPLETED {
		outcome.Result = &kernel.Outcome_Failure{Failure: &kernel.Failure{Message: value}}
	}
	h.resolve("", &kernel.Resolution{What: &kernel.Resolution_Child{Child: &kernel.ChildSettled{ChildWorkflowId: id, ChildRunId: "run-" + id, Outcome: outcome}}})
}

func (h *history) update(name, args string, recorded bool) {
	h.resolve("", &kernel.Resolution{What: &kernel.Resolution_Update{Update: &kernel.UpdateArrived{UpdateId: "u", Name: name, Args: []*kernel.Payload{payloadOf([]byte(args))}}}})
	if !recorded {
		h.resolutions[len(h.resolutions)-1].At = nil
	}
}

func TestEventsAreTakenOldestFirst(t *testing.T) {
	workflow := Workflow("events", func(ctx *WorkflowContext, _ empty) ([]any, error) {
		var seen []any
		for range 2 {
			value, arrived, err := ctx.WaitForEventWithTimeout[int]("n", time.Minute)
			if err != nil {
				return nil, err
			}
			seen = append(seen, value, arrived, ctx.Time().Now().Unix())
		}
		last, err := ctx.WaitForEvent[string]("s")
		return append(seen, last), err
	})
	for _, hold := range []bool{false, true} {
		t.Run(fmt.Sprint("held ", hold), func(t *testing.T) {
			h := newHistory(t, workflow, "{}")
			h.event("s", `"early"`)
			h.expect(hold, "await-0", "timer-1")
			h.event("n", "1")
			known := func(calls ...string) []string {
				if hold {
					return calls[2:] // told before
				}
				return calls
			}
			h.expect(hold, known("await-0 (known)", "timer-1 (known)", "await-2", "timer-3")...)
			h.fire("timer-1") // the first wait's, which has no use for it
			h.fire("timer-3")
			h.event("n", "2")
			done := `complete [1,true,3,0,false,5,"early"]`
			if hold {
				h.expect(hold, "await-4 (known)", done)
			} else {
				h.expect(hold, "await-0 (known)", "timer-1 (known)", "await-2 (known)", "timer-3 (known)", "await-4 (known)", done)
			}
		})
	}

	t.Run("one that is there needs no timer", func(t *testing.T) {
		h := newHistory(t, workflow, "{}")
		h.event("n", "1")
		h.event("n", "2")
		h.event("s", `"x"`)
		// The first wait began before any was given.
		h.expect(false, "await-0 (known)", "await-2 (known)", "await-4 (known)", `complete [1,true,2,2,true,3,"x"]`)
	})
	t.Run("a cancellation comes first", func(t *testing.T) {
		h := newHistory(t, workflow, "{}")
		h.expect(false, "await-0", "timer-1")
		h.cancel()
		h.event("n", "1")
		h.expect(false, "timer-1 (known)", "cancelled")
	})
}

func TestChildWorkflows(t *testing.T) {
	child := Workflow[int, string]("child", nil)
	runs := 0
	workflow := Workflow("parent", func(ctx *WorkflowContext, _ empty) (string, error) {
		runs++
		started, err := ctx.StartChildWorkflow(child, 1).WorkflowID("mine").TaskQueue("other").
			OrphanPolicy(OrphanAbandon).ExecutionTimeout(time.Hour).RetryPolicy(RetryPolicy{MaxAttempts: 2}).Get()
		if err != nil {
			return "", err
		}
		if before := started.RunID(); before != "" {
			return "", errors.New("it has a run id already")
		}
		called := ctx.ExecuteChildWorkflow(child, 2)
		if err := started.SendEvent("go", true); err != nil {
			return "", err
		}
		first, err := called.Get()
		if err != nil {
			return "", err
		}
		if err := started.Cancel(); err != nil {
			return "", err
		}
		_, err = started.Result()
		failed, _ := errors.AsType[*ChildWorkflowFailedError](err)
		if failed == nil {
			return "", err
		}
		_, empty := ctx.StartChildWorkflow(child, 3).WorkflowID("").Get()
		return fmt.Sprint(first, "; ", started.WorkflowID(), " ", started.RunID(), " ", failed.Code, " ", failed, "; ", empty), nil
	})
	h := newHistory(t, workflow, "{}")
	calls := h.runner.answer(h.activation(false)).GetCommands().GetCommands()
	if len(calls) != 4 {
		t.Fatalf("got %v", calls)
	}
	first, second := calls[0].GetStartChild(), calls[1].GetStartChild()
	if first.WorkflowId != "mine" || first.WorkflowType != "child" || first.TaskQueue != "other" || string(first.Input[0].Data) != "1" ||
		first.OrphanPolicy != kernel.OrphanPolicy_ORPHAN_POLICY_ABANDON || first.ExecutionTimeout.AsDuration() != time.Hour || first.RetryPolicy.MaxAttempts != 2 {
		t.Errorf("as called: %v", first)
	}
	if second.WorkflowId != "lineage-child-1" || second.TaskQueue != "q" || second.OrphanPolicy != kernel.OrphanPolicy_ORPHAN_POLICY_CANCEL || second.RetryPolicy != nil {
		t.Errorf("by default: %v", second)
	}
	if sent := calls[3].GetSendEvent(); calls[2].StepId != "value-2" || sent.GetWorkflowId() != "mine" || sent.GetName() != "go" || string(sent.GetPayload().GetData()) != "true" {
		t.Errorf("the event: %v", calls[2:])
	}

	h.recorded = []string{"mine", "lineage-child-1", "value-2"}
	h.complete("value-2", "null")
	h.childEnds("lineage-child-1", kernel.End_END_COMPLETED, `"done"`)
	calls = h.runner.answer(h.activation(false)).GetCommands().GetCommands()
	if len(calls) != 5 || !calls[1].Satisfied || calls[1].GetStartChild().WorkflowType != "child" || !calls[2].Satisfied ||
		calls[3].StepId != "value-3" || calls[4].GetCancelChild().GetStepId() != "mine" {
		t.Errorf("after the first ended: %v", calls)
	}

	h.recorded = append(h.recorded, "value-3")
	h.complete("value-3", "null")
	h.childEnds("mine", kernel.End_END_CANCELLED, "")
	calls = h.runner.answer(h.activation(false)).GetCommands().GetCommands()
	want := `"done; mine run-mine cancelled child workflow \"child\" (mine) failed: it was cancelled; orcher: child workflow \"child\": the workflow id is empty"`
	if got := string(calls[len(calls)-1].GetCompleteRun().GetResult().GetData()); got != want || len(calls) != 5 {
		t.Errorf("%d calls, got\n%s\nwant\n%s", len(calls), got, want)
	}
	if runs != 3 {
		t.Errorf("it ran %d times", runs)
	}
}

// A value recorded early, so that a crash does not run its closure again, must
// not say that an event was sent when it was not.
func TestACheckpointLeavesOutWhatTheEngineIsToDo(t *testing.T) {
	child := Workflow[int, int]("child", nil)
	h := newHistory(t, Workflow("checkpoint", func(ctx *WorkflowContext, _ empty) (int, error) {
		started, err := ctx.StartChildWorkflow(child, 1).Get()
		if err != nil {
			return 0, err
		}
		if err := started.SendEvent("go", nil); err != nil {
			return 0, err
		}
		if _, err := ctx.Execute("read", func() (int, error) { return 1, nil }); err != nil {
			return 0, err
		}
		return started.Result()
	}), "{}")
	var early []string
	h.runner.checkpoint = func(progress *kernel.RunActivationResult) {
		for _, c := range progress.GetCommands().GetCommands() {
			early = append(early, fmt.Sprintf("%T", c.What)+c.StepId)
		}
	}
	answer := h.runner.answer(h.activation(false)).GetCommands().GetCommands()
	if want := []string{"*kernel.Command_StartChild", "*kernel.Command_RecordValuevalue-2"}; !slices.Equal(early, want) {
		t.Errorf("handed over early: %q", early)
	}
	if len(answer) != 4 || answer[1].StepId != "value-1" || answer[2].GetSendEvent() == nil {
		t.Errorf("answered %v", answer)
	}
}

func TestQueriesAndUpdates(t *testing.T) {
	status := Query("t-status", func(ctx *WorkflowContext, _ empty) (string, error) {
		s, _, err := ctx.GetState[string]("status")
		return s, err
	})
	own := Query[int, int]("t-own", nil)
	bad := Query("t-bad", func(ctx *WorkflowContext, how string) (int, error) {
		switch how {
		case "waits":
			return 0, ctx.Sleep(time.Second)
		case "changes":
			return 0, ctx.SetState("status", "changed")
		case "panics":
			panic("oh no")
		}
		return ctx.Random().ChooseMultiple([]int{1, 2, 3}, 1)[0], nil
	})
	rename := Update("t-rename", func(ctx *WorkflowContext, name string) (string, error) {
		if name == "" {
			return "", errors.New("a name is needed")
		}
		before, _, err := ctx.GetState[string]("status")
		if err != nil {
			return "", err
		}
		return before, ctx.SetState("status", name)
	})
	workflow := Workflow("asked", func(ctx *WorkflowContext, _ empty) (string, error) {
		factor := 3
		if err := ctx.RegisterQueryHandler(own, func(n int) (int, error) { return n * factor, nil }); err != nil {
			return "", err
		}
		if err := ctx.SetState("status", "waiting"); err != nil {
			return "", err
		}
		if err := ctx.Sleep(time.Second); err != nil {
			return "", err
		}
		status, _, err := ctx.GetState[string]("status")
		return fmt.Sprint(status, " ", ctx.Random().RandomRange(0, 1000)), err
	})
	h := newHistory(t, workflow, "{}")
	h.runner.handlers([]*handlerDefinition{status.definition, own.definition, bad.definition}, []*handlerDefinition{rename.definition})

	ask := func(names ...string) []string {
		t.Helper()
		a := h.activation(true)
		for _, name := range names {
			name, args, _ := strings.Cut(name, " ")
			a.Queries = append(a.Queries, &kernel.QueryAsked{QueryId: name, Name: name, Args: []*kernel.Payload{payloadOf([]byte(args))}})
		}
		answer := h.runner.answer(a)
		h.sent, h.held = len(h.resolutions), len(h.runner.held) == 1
		var got []string
		for _, q := range answer.Queries {
			got = append(got, string(q.GetValue().GetData())+q.GetFailure().GetMessage())
		}
		for _, u := range answer.Updates {
			got = append(got, "value "+string(u.GetValue().GetData())+"; rejected "+u.GetRejected().GetMessage()+"; failed "+u.GetFailed().GetMessage())
		}
		return got
	}
	expect := func(got []string, want ...string) {
		t.Helper()
		if !slices.Equal(got, want) {
			t.Errorf("got  %q\nwant %q", got, want)
		}
	}
	expect(ask("t-status", "t-own 14", `t-own "x"`, "t-none", `t-bad "waits"`, `t-bad "changes"`, `t-bad "panics"`)[:2], `"waiting"`, "42")
	h.recorded = []string{"timer-0"}
	expect(ask(`t-bad "waits"`, `t-bad "changes"`, `t-bad "panics"`, "t-none"),
		errInHandler.Error(), "orcher: a query cannot change the workflow's state; an update can", "query panicked: oh no",
		`workflow "asked" has no handler for the query "t-none"`)
	ask(`t-bad "random"`) // leaves the workflow's values as they were

	h.update("t-rename", `""`, false)
	expect(ask(), "value ; rejected ; failed a name is needed")
	if h.held {
		t.Error("a run that answered an update goes on from where it was")
	}
	h.resolutions = h.resolutions[:1]
	h.update("t-gone", `""`, false)
	expect(ask(), `value ; rejected workflow "asked" has no handler for the update "t-gone"; failed `)
	h.resolutions = h.resolutions[:1]
	h.update("t-rename", `"packed"`, false)
	expect(ask("t-status"), `"waiting"`, `value "waiting"; rejected ; failed `)

	// From here history holds the update, and a replay applies it again.
	h.resolutions[1].At = timestamppb.New(time.Unix(2, 0))
	expect(ask("t-status"), `"packed"`)
	h.fire("timer-0")
	want := newRandom(make([]byte, 32)).RandomRange(0, 1000)
	h.expect(true, fmt.Sprintf(`complete "packed %d"`, want))
}

func TestPatched(t *testing.T) {
	workflow := Workflow("patched", func(ctx *WorkflowContext, _ empty) (string, error) {
		first := ctx.Patched("first")
		if err := ctx.Sleep(time.Second); err != nil {
			return "", err
		}
		second := ctx.Patched("second")
		return fmt.Sprint(first, second, ctx.Patched("first"), ctx.Patched("second")), ctx.Sleep(time.Second)
	})
	patches := func(h *history, recorded ...string) string {
		t.Helper()
		a := h.activation(false)
		a.RecordedPatches = recorded
		var got []string
		for _, c := range h.runner.answer(a).GetCommands().GetCommands() {
			if p := c.GetPatch(); p != nil {
				got = append(got, fmt.Sprint(p.PatchId, " ", p.Taken, " at ", c.Seq))
			}
		}
		return strings.Join(got, ", ")
	}
	h := newHistory(t, workflow, "{}")
	if got := patches(h); got != "first true at 0" {
		t.Errorf("a new run: %s", got)
	}
	h.recorded = []string{"timer-0"}
	h.fire("timer-0")
	if got := patches(h); got != "first false at 0, second true at 1" {
		t.Errorf("a run from before the change: %s", got)
	}
	if got := patches(h, "first"); got != "first true at 0, second true at 1" {
		t.Errorf("a run that took the change: %s", got)
	}
}

func TestRestartFresh(t *testing.T) {
	workflow := Workflow("restarts", func(ctx *WorkflowContext, n int) (int, error) {
		switch n {
		case 0:
			return 0, ctx.RestartFresh(1)
		case 1:
			return 0, fmt.Errorf("again: %w", ctx.RestartFresh(2).WorkflowType("v2").TaskQueue("new").Timeout(time.Hour).RetryPolicy(RetryPolicy{}))
		case 2:
			return 0, ctx.RestartFresh(1).Timeout(-1)
		}
		return 0, ctx.RestartFresh(func() {})
	})
	run := func(n string) *kernel.RunActivationResult {
		h := newHistory(t, workflow, n)
		return h.runner.answer(h.activation(false))
	}
	restart := func(n string) *kernel.RestartFresh {
		t.Helper()
		calls := run(n).GetCommands().GetCommands()
		if len(calls) != 1 || calls[0].GetRestartFresh() == nil {
			t.Fatalf("got %v", calls)
		}
		return calls[0].GetRestartFresh()
	}
	if r := restart("0"); string(r.Input[0].Data) != "1" || r.WorkflowType != "" || r.TaskQueue != "" || r.RetryPolicy != nil {
		t.Errorf("by default: %v", r)
	}
	if r := restart("1"); string(r.Input[0].Data) != "2" || r.WorkflowType != "v2" || r.TaskQueue != "new" ||
		r.ExecutionTimeout.AsDuration() != time.Hour || r.RetryPolicy.MaxAttempts != 3 {
		t.Errorf("as asked: %v", r)
	}
	for n, want := range map[string]string{"2": "above zero", "3": "unsupported type"} {
		if got := run(n).GetWorkflowFailed().GetMessage(); !strings.Contains(got, want) {
			t.Errorf("a restart that cannot be: %q", got)
		}
	}
}

func TestIsReplaying(t *testing.T) {
	var seen []bool
	workflow := Workflow("replaying", func(ctx *WorkflowContext, _ empty) (empty, error) {
		seen = nil
		for range 3 {
			seen = append(seen, ctx.IsReplaying())
			if err := ctx.Sleep(time.Second); err != nil {
				return empty{}, err
			}
		}
		return empty{}, nil
	})
	h := newHistory(t, workflow, "{}")
	h.next(false)
	if !slices.Equal(seen, []bool{false}) {
		t.Errorf("at first: %v", seen)
	}
	h.fire("timer-0")
	h.fire("timer-1")
	h.resolutions[0].Replaying, h.resolutions[1].Replaying = true, true
	h.next(false)
	if !slices.Equal(seen, []bool{true, true, false}) {
		t.Errorf("replayed: %v", seen)
	}
}
