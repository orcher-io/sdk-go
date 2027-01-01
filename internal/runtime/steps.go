package runtime

import (
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// This file is what package orcher builds a workflow's context from.

// Ref names the run and what it is of.
func (r *Run) Ref() *kernel.RunRef { return r.ref }

// Attempt is which attempt at the workflow the run is, from 1.
func (r *Run) Attempt() int { return int(max(r.started.GetAttempt(), 1)) }

// Replaying says the code only repeats what an earlier activation did.
func (r *Run) Replaying() bool { return !r.novel }

// CancelDelivered says the code has been told of a request to cancel.
func (r *Run) CancelDelivered() bool { return r.cancelDelivered }

// Now is the workflow's clock.
func (r *Run) Now() time.Time { return r.now }

// StartedAt is when the run started, as the engine recorded it.
func (r *Run) StartedAt() time.Time { return r.startedAt }

// InQuery says a query's handler is running.
func (r *Run) InQuery() bool { return r.current != nil && r.current.handler == "query" }

// Random is where the code's random values come from.
func (r *Run) Random() *Random {
	if r.InQuery() {
		// A replay does not run the query, so it must not take values that
		// the workflow would have had.
		values := *r.random
		return &values
	}
	return r.random
}

// State is the values the code keeps for queries, encoded, by key.
func (r *Run) State() map[string][]byte { return r.state }

// ChildRunID is the run id of a child the code has been told started, or empty.
func (r *Run) ChildRunID(workflowID string) string { return r.children[workflowID] }

// HandleQueries has h answer the queries of that name asked of this run.
func (r *Run) HandleQueries(name string, h Handler) {
	if r.queryHandlers == nil {
		r.queryHandlers = make(map[string]Handler)
	}
	r.queryHandlers[name] = h
}

// HandleUpdates has h answer the updates of that name sent to this run.
func (r *Run) HandleUpdates(name string, h Handler) {
	if r.updateHandlers == nil {
		r.updateHandlers = make(map[string]Handler)
	}
	r.updateHandlers[name] = h
}

// ID is what the engine names the step by: a child's is its workflow id.
func (c *Call) ID() string { return c.id }

// Run is the run that made the call.
func (c *Call) Run() *Run { return c.run }

// Sequence is the call's number in the run.
func (c *Call) Sequence() uint64 { return c.sequence }

// Outcome is how the step ended, once Wait has returned nil.
func (c *Call) Outcome() *kernel.Outcome { return c.outcome.outcome }

// Sealed says the call's options no longer change.
func (c *Call) Sealed() bool { return c.sealed }

// Seal fixes the call's options.
func (c *Call) Seal() { c.sealed = true }

// Keep has the call sent whether or not it is waited for.
func (c *Call) Keep() { c.kept = true }

// RecordValue runs f, records what it returned and returns that, or returns
// what history recorded and does not run f. The engine is to do also, if it
// is set, once: when the value is recorded.
func (r *Run) RecordValue(stepName string, also *kernel.Command, f func() ([]byte, error)) *kernel.Outcome {
	var how *kernel.Outcome
	call := r.Issue(StepValue, stepName, func(satisfied bool) *kernel.Command {
		if how == nil {
			return nil // its function is running or did not run
		}
		record := &kernel.RecordValue{}
		if !satisfied {
			record.Outcome = how
		}
		return &kernel.Command{What: &kernel.Command_RecordValue{RecordValue: record}}
	})
	if recorded := r.outcomes[call.key()]; recorded != nil {
		how = recorded.outcome
		return how
	}
	if r.verify {
		// A release check runs nothing its history does not hold.
		r.Park(func() bool { return false })
	}
	since := r.busySince.Swap(0)
	data, err := f()
	r.busySince.Store(max(since, time.Now().UnixNano()))
	how = &kernel.Outcome{Attempts: 1}
	if err == nil {
		how.End = kernel.End_END_COMPLETED
		how.Result = &kernel.Outcome_Value{Value: Payload(data)}
	} else {
		how.End = kernel.End_END_FAILED
		how.Result = &kernel.Outcome_Failure{Failure: r.runner.Failure(err)}
	}
	call.also = also
	if also == nil {
		r.checkpoint()
	}
	return how
}

// WaitForEvent takes the oldest event of that name. arrived is false when the
// timeout passes first, if there is one.
func (r *Run) WaitForEvent(name string, timeout time.Duration) (payload []byte, arrived bool, err error) {
	wait := r.Issue(StepAwait, name, func(bool) *kernel.Command {
		return &kernel.Command{What: &kernel.Command_AwaitEvent{AwaitEvent: &kernel.AwaitEvent{Name: name, Timeout: OptionalDuration(timeout)}}}
	})
	// A deadline is a timer of its own, which takes its number whether or not
	// the event is here already.
	var deadline *Call
	if timeout > 0 {
		deadline = r.Issue(StepTimer, "event_timeout_"+name, func(bool) *kernel.Command {
			return &kernel.Command{What: &kernel.Command_StartTimer{StartTimer: &kernel.StartTimer{Duration: durationpb.New(timeout)}}}
		})
	}
	for {
		var passed *outcome
		if deadline != nil {
			passed = deadline.outcome
		}
		if events := r.events[name]; len(events) > 0 && !r.cancelledBy(events[0].sequence) &&
			(passed == nil || events[0].sequence < passed.sequence) {
			r.events[name] = events[1:]
			r.observe(events[0].at)
			wait.reached = true
			if deadline != nil && passed == nil {
				deadline.abandon()
			}
			return events[0].payload, true, nil
		}
		if passed != nil && !r.cancelledBy(passed.sequence) {
			r.observe(passed.at)
			wait.reached = true
			return nil, false, nil
		}
		if r.cancelling() {
			r.cancelDelivered = true
			wait.abandon()
			if deadline != nil {
				deadline.abandon()
			}
			return nil, false, ErrCanceled
		}
		r.Park(func() bool {
			return len(r.events[name]) > 0 || deadline != nil && deadline.outcome != nil || r.cancelling()
		})
	}
}

// Patched says whether the run takes the new side of a change to its code.
func (r *Run) Patched(patchID string) bool {
	if first, asked := r.answers[patchID]; asked {
		return first
	}
	taken := r.patches[patchID]
	if !taken {
		taken = true
		for id := range r.recorded {
			taken = taken && r.named[id]
		}
	}
	r.answers[patchID] = taken
	// It takes no number, so adding or removing one renames no step.
	r.issued = append(r.issued, &Call{run: r, sequence: r.sequence, kept: true, what: func(bool) *kernel.Command {
		return &kernel.Command{What: &kernel.Command_Patch{Patch: &kernel.Patch{PatchId: patchID, Taken: taken}}}
	}})
	return taken
}
