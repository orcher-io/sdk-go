// Package runtimetest tests workflow code against a history made by hand.
package runtimetest

import (
	"slices"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// History plays the engine and sdk-core to one run: it records the calls the
// code makes and gives it their outcomes.
type History struct {
	t           *testing.T
	Runner      *runtime.Runner
	name        string
	Resolutions []*kernel.Resolution
	Recorded    []string
	// Sent is how many resolutions the run held has been given.
	Sent int
	Held bool
}

// New is a run of the workflow of that name of runner, given input.
func New(t *testing.T, runner *runtime.Runner, name, input string) *History {
	h := &History{t: t, name: name, Runner: runner}
	h.Resolve("", &kernel.Resolution{What: &kernel.Resolution_Started{Started: &kernel.RunStarted{
		Input:          []*kernel.Payload{runtime.Payload([]byte(input))},
		StepIds:        kernel.StepIdScheme_STEP_ID_SCHEME_KERNEL,
		HistoryLineage: "lineage",
		RandomSeed:     make([]byte, 32),
	}}})
	return h
}

func (h *History) Resolve(id string, resolution *kernel.Resolution) {
	n := uint64(len(h.Resolutions) + 1)
	resolution.StepId, resolution.Sequence = id, n
	resolution.At = timestamppb.New(time.Unix(int64(n), 0))
	h.Resolutions = append(h.Resolutions, resolution)
}

func (h *History) Complete(id, value string) {
	h.Resolve(id, &kernel.Resolution{What: &kernel.Resolution_Step{Step: &kernel.StepSettled{Outcome: &kernel.Outcome{
		End: kernel.End_END_COMPLETED, Attempts: 1, Result: &kernel.Outcome_Value{Value: runtime.Payload([]byte(value))},
	}}}})
}

func (h *History) Fire(id string) {
	h.Resolve(id, &kernel.Resolution{What: &kernel.Resolution_Timer{Timer: &kernel.TimerElapsed{}}})
}

func (h *History) Cancel() {
	h.Resolve("", &kernel.Resolution{What: &kernel.Resolution_Cancel{Cancel: &kernel.CancelAsked{}}})
}

func (h *History) Activation(hold bool) *kernel.RunActivation {
	a := &kernel.RunActivation{
		ActivationId:  []byte{1},
		Run:           &kernel.RunRef{WorkflowId: "w", RunId: "r", WorkflowType: h.name, TaskQueue: "q"},
		Resolutions:   h.Resolutions,
		RecordedSteps: h.Recorded,
		Hold:          hold,
	}
	if hold && h.Held {
		a.Continues, a.ResumesAfter = true, uint64(h.Sent)
		a.Resolutions = h.Resolutions[h.Sent:]
	}
	return a
}

// Next runs an activation and returns what the code did, each call as its
// number, its kind and whether history answered it.
func (h *History) Next(hold bool) []string {
	h.t.Helper()
	answer := h.Runner.Answer(h.Activation(hold))
	h.Sent, h.Held = len(h.Resolutions), hold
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
		} else if c.StepId != "" && c.GetAwaitEvent() == nil && !slices.Contains(h.Recorded, c.StepId) {
			h.Recorded = append(h.Recorded, c.StepId)
			if value := c.GetRecordValue(); value != nil {
				h.Resolve(c.StepId, &kernel.Resolution{What: &kernel.Resolution_Step{Step: &kernel.StepSettled{Outcome: value.Outcome}}})
			}
		}
		did = append(did, what)
	}
	return did
}

func (h *History) Expect(hold bool, want ...string) {
	h.t.Helper()
	if got := h.Next(hold); !slices.Equal(got, want) {
		h.t.Fatalf("got  %q\nwant %q", got, want)
	}
}

func (h *History) Event(name, value string) {
	h.Resolve("", &kernel.Resolution{What: &kernel.Resolution_Event{Event: &kernel.EventArrived{Name: name, Payload: runtime.Payload([]byte(value))}}})
}

func (h *History) ChildEnds(id string, end kernel.End, value string) {
	outcome := &kernel.Outcome{End: end, Result: &kernel.Outcome_Value{Value: runtime.Payload([]byte(value))}}
	if end != kernel.End_END_COMPLETED {
		outcome.Result = &kernel.Outcome_Failure{Failure: &kernel.Failure{Message: value}}
	}
	h.Resolve("", &kernel.Resolution{What: &kernel.Resolution_Child{Child: &kernel.ChildSettled{ChildWorkflowId: id, ChildRunId: "run-" + id, Outcome: outcome}}})
}

func (h *History) Update(name, args string, recorded bool) {
	h.Resolve("", &kernel.Resolution{What: &kernel.Resolution_Update{Update: &kernel.UpdateArrived{UpdateId: "u", Name: name, Args: []*kernel.Payload{runtime.Payload([]byte(args))}}}})
	if !recorded {
		h.Resolutions[len(h.Resolutions)-1].At = nil
	}
}
