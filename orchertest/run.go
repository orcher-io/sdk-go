package orchertest

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	orcher "github.com/orcher-io/sdk-go"
	"github.com/orcher-io/sdk-go/internal/bridge"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// chain is what a workflow's runs share: its retries and its restarts.
type chain struct {
	timeout, runTimeout time.Duration
	policy              *kernel.RetryPolicy
	deadline            *timer
	// settled is told how the last run ended.
	settled func(ended)
	parent  *kernel.RunRef
	orphan  kernel.OrphanPolicy
}

// ended is how a run ended.
type ended struct {
	end     kernel.End
	result  []byte
	failure *kernel.Failure
	err     error
}

func (d *ended) status() orcher.WorkflowStatus {
	switch d.end {
	case kernel.End_END_COMPLETED:
		return orcher.StatusCompleted
	case kernel.End_END_CANCELLED:
		return orcher.StatusCancelled
	case kernel.End_END_TERMINATED:
		return orcher.StatusTerminated
	case kernel.End_END_TIMED_OUT:
		return orcher.StatusTimedOut
	default:
		return orcher.StatusFailed
	}
}

// step is a step that history records.
type step struct {
	what string
	// pending stops what the step waits for, and is nil once it has settled.
	pending func()
}

// testRun is one run of a workflow, with the history an engine would keep.
type testRun struct {
	env        *TestWorkflowEnvironment
	chain      *chain
	definition any
	name       string
	workflowID string
	runID      string
	queue      string
	input      []byte
	attempt    uint32

	history  []*kernel.Resolution
	seen     int
	steps    map[string]*step
	order    []string
	patches  []string
	children []string
	// waiting is the events the code waits for.
	waiting []string
	state   map[string][]byte
	ready   bool
	// asleep is a retry whose code starts later. The run takes events until
	// then.
	asleep  bool
	timeout *timer
	ended   *ended
}

// start starts a run of a workflow whose id is free. Its code starts d from now.
func (e *TestWorkflowEnvironment) start(r *testRun, d time.Duration) {
	e.started++
	r.env = e
	r.runID = fmt.Sprintf("test-run-%d", e.started)
	r.attempt = max(r.attempt, 1)
	r.steps = make(map[string]*step)
	e.runs[r.workflowID] = r
	if r.chain.timeout > 0 && r.chain.deadline == nil {
		r.chain.deadline = e.after(r.chain.timeout, func() { e.runs[r.workflowID].timeOut("execution timeout") })
	}
	// The same on every run of the test.
	seed := sha256.Sum256([]byte(r.workflowID + "/" + r.runID))
	started := &kernel.RunStarted{
		Input:          []*kernel.Payload{payload(r.input)},
		Attempt:        r.attempt,
		RandomSeed:     seed[:],
		Parent:         r.chain.parent,
		StepIds:        kernel.StepIdScheme_STEP_ID_SCHEME_KERNEL,
		HistoryLineage: r.runID,
	}
	r.asleep = d > 0
	r.give("", &kernel.Resolution{What: &kernel.Resolution_Started{Started: started}})
	begin := func() {
		if r.ended != nil {
			return
		}
		r.asleep = false
		now := timestamppb.New(e.now)
		started.StartedAt = now
		for _, resolution := range r.history {
			resolution.At = now
		}
		if r.chain.runTimeout > 0 {
			r.timeout = e.after(r.chain.runTimeout, func() { r.timeOut("run timeout") })
		}
		r.wake()
	}
	if r.asleep {
		e.after(d, begin)
	} else {
		begin()
	}
}

func (r *testRun) timeOut(what string) {
	r.end(ended{end: kernel.End_END_TIMED_OUT, failure: &kernel.Failure{
		Message: "the workflow ran past its " + what, Code: kernel.FailureCode_FAILURE_CODE_TIMED_OUT,
	}})
}

// wake has the run's code go on.
func (r *testRun) wake() {
	if !r.ready && !r.asleep {
		r.ready = true
		r.env.ready = append(r.env.ready, r)
	}
}

// record adds to the run's history.
func (r *testRun) record(stepID string, resolution *kernel.Resolution) {
	resolution.StepId = stepID
	resolution.At = timestamppb.New(r.env.now)
	resolution.Sequence = uint64(len(r.history) + 1)
	r.history = append(r.history, resolution)
}

// give records something that the code is to go on from.
func (r *testRun) give(stepID string, resolution *kernel.Resolution) {
	if r.ended != nil {
		return
	}
	r.record(stepID, resolution)
	r.wake()
}

func (r *testRun) ref() *kernel.RunRef {
	return &kernel.RunRef{WorkflowId: r.workflowID, RunId: r.runID, WorkflowType: r.name, TaskQueue: r.queue, Namespace: "default"}
}

// activation is the run's whole history, for its code to run from the start.
func (r *testRun) activation() *kernel.RunActivation {
	for i, resolution := range r.history {
		resolution.Replaying = i < r.seen
	}
	return &kernel.RunActivation{
		ActivationId:    []byte("test"),
		Run:             r.ref(),
		Resolutions:     slices.Clone(r.history),
		RecordedPatches: r.patches,
		RecordedSteps:   slices.Clone(r.order),
	}
}

// ask runs the code again to answer a query. It returns nil when the code gave
// no answer.
func (r *testRun) ask(query *kernel.QueryAsked) *kernel.QueryAnswer {
	a := r.activation()
	a.Queries = []*kernel.QueryAsked{query}
	result := bridge.Runner(r.definition).Answer(a)
	if len(result.GetQueries()) == 0 {
		return nil
	}
	return result.GetQueries()[0]
}

// update runs the code again with an update, and keeps the update if it was
// applied. It returns nil when the code gave no answer.
func (r *testRun) update(update *kernel.UpdateArrived) *kernel.UpdateAnswer {
	result := r.activate(update)
	if len(result.GetUpdates()) == 0 {
		return nil
	}
	return result.GetUpdates()[0]
}

// activate runs the code from the start and does what it asks for.
func (r *testRun) activate(update *kernel.UpdateArrived) *kernel.RunActivationResult {
	if r.ended != nil {
		return nil
	}
	a := r.activation()
	if update != nil {
		a.Resolutions = append(a.Resolutions, &kernel.Resolution{What: &kernel.Resolution_Update{Update: update}})
	}
	runner := bridge.Runner(r.definition)
	r.state = nil
	runner.Observe = func(run *runtime.Run) { r.state = run.State() }
	result := runner.Answer(a)
	r.seen = len(r.history)
	if update != nil && len(result.GetUpdates()) > 0 && result.GetUpdates()[0].GetRejected() == nil {
		r.record("", &kernel.Resolution{What: &kernel.Resolution_Update{Update: update}})
		r.seen++
	}
	if problem := result.GetProtocolError(); problem != nil {
		r.end(ended{err: fmt.Errorf("orchertest: %s", problem.GetMessage())})
		return result
	}
	commands := result.GetCommands().GetCommands()
	if result.GetWorkflowFailed() != nil {
		commands = result.GetCallsBeforeFailure().GetCommands()
	}
	if err := r.changed(commands); err != nil {
		r.end(ended{err: err})
		return result
	}
	r.waiting = nil
	for _, command := range commands {
		r.do(command)
		if r.ended != nil {
			return result
		}
	}
	if failure := result.GetWorkflowFailed(); failure != nil {
		r.end(ended{end: kernel.End_END_FAILED, failure: failure})
	}
	return result
}

// identity is a command's step and what it does, or "" for one that is not a
// step.
func identity(command *kernel.Command) (id, what string) {
	switch c := command.GetWhat().(type) {
	case *kernel.Command_RunTask:
		return command.GetStepId(), fmt.Sprintf("task %q", c.RunTask.GetTaskType())
	case *kernel.Command_StartTimer:
		return command.GetStepId(), "a timer"
	case *kernel.Command_RecordValue:
		return command.GetStepId(), "a call of Execute"
	case *kernel.Command_StartChild:
		return "child:" + c.StartChild.GetWorkflowId(), fmt.Sprintf("child workflow %q", c.StartChild.GetWorkflowType())
	}
	return "", ""
}

// changed says how the code's steps differ from those it took before.
func (r *testRun) changed(commands []*kernel.Command) error {
	now := make(map[string]string, len(commands))
	for _, command := range commands {
		if id, what := identity(command); id != "" {
			now[id] = what
		}
	}
	for _, id := range r.order {
		before, after := r.steps[id].what, now[id]
		if before == after {
			continue
		}
		if after == "" {
			after = "nothing"
		}
		return fmt.Errorf("orchertest: workflow %q is not deterministic: run again on the same history, it called %s where it had called %s. "+
			"Take time and random values from the context, and read anything else in a task or in ctx.Execute", r.name, after, before)
	}
	return nil
}

// do does what one command asks.
func (r *testRun) do(command *kernel.Command) {
	id, what := identity(command)
	if id != "" {
		if known := r.steps[id]; known != nil {
			if command.GetSatisfied() && known.pending != nil {
				// The code no longer waits for it.
				known.pending()
				known.pending = nil
			}
			return
		}
		if command.GetSatisfied() {
			return
		}
		r.steps[id] = &step{what: what}
		r.order = append(r.order, id)
	}
	switch c := command.GetWhat().(type) {
	case *kernel.Command_RunTask:
		r.runTask(id, c.RunTask, 1)
	case *kernel.Command_StartTimer:
		r.later(id, c.StartTimer.GetDuration().AsDuration(), func() {
			r.settle(id, &kernel.Resolution{What: &kernel.Resolution_Timer{Timer: &kernel.TimerElapsed{}}})
		})
	case *kernel.Command_RecordValue:
		// The code has the value already.
		r.record(id, &kernel.Resolution{What: &kernel.Resolution_Step{Step: &kernel.StepSettled{Outcome: c.RecordValue.GetOutcome()}}})
		r.seen = len(r.history)
	case *kernel.Command_StartChild:
		r.startChild(id, c.StartChild)
	case *kernel.Command_CancelChild:
		if child := r.env.runs[c.CancelChild.GetStepId()]; child != nil {
			child.cancel()
		}
	case *kernel.Command_SendEvent:
		r.env.sendEvent(c.SendEvent.GetWorkflowId(), c.SendEvent.GetName(), c.SendEvent.GetPayload())
	case *kernel.Command_AwaitEvent:
		if !command.GetSatisfied() {
			r.waiting = append(r.waiting, c.AwaitEvent.GetName())
		}
	case *kernel.Command_Patch:
		if patch := c.Patch; patch.GetTaken() && !slices.Contains(r.patches, patch.GetPatchId()) {
			r.patches = append(r.patches, patch.GetPatchId())
		}
	case *kernel.Command_CompleteRun:
		r.end(ended{end: kernel.End_END_COMPLETED, result: c.CompleteRun.GetResult().GetData()})
	case *kernel.Command_EndCancelled:
		r.end(ended{end: kernel.End_END_CANCELLED, failure: &kernel.Failure{
			Message: "the workflow was cancelled", Code: kernel.FailureCode_FAILURE_CODE_CANCELLED,
		}})
	case *kernel.Command_RestartFresh:
		r.restart(c.RestartFresh)
	}
}

// later has the step wait for do, d from now.
func (r *testRun) later(id string, d time.Duration, do func()) {
	t := r.env.after(d, do)
	r.steps[id].pending = func() { t.stopped = true }
}

// settle records how a step ended.
func (r *testRun) settle(id string, resolution *kernel.Resolution) {
	r.steps[id].pending = nil
	r.give(id, resolution)
}

// retryAfter is how long to wait before attempt+1, and whether there is one.
func retryAfter(policy *kernel.RetryPolicy, attempt uint32, failure *kernel.Failure) (time.Duration, bool) {
	if policy == nil || failure.GetNonRetryable() ||
		policy.GetMaxAttempts() > 0 && attempt >= policy.GetMaxAttempts() ||
		failure.GetErrorType() != "" && slices.Contains(policy.GetNeverRetryTypes(), failure.GetErrorType()) {
		return 0, false
	}
	delay := policy.GetFirstDelay().AsDuration().Seconds() * math.Pow(max(policy.GetDelayMultiplier(), 1), float64(attempt-1))
	if longest := policy.GetMaxDelay().AsDuration().Seconds(); longest > 0 {
		delay = min(delay, longest)
	}
	return time.Duration(delay * float64(time.Second)), true
}

func (r *testRun) runTask(id string, task *kernel.RunTask, attempt uint32) {
	var input []byte
	if len(task.GetInput()) > 0 {
		input = task.GetInput()[0].GetData()
	}
	name := task.GetTaskType()
	settle := func(outcome *kernel.Outcome) {
		outcome.Attempts = attempt
		r.settle(id, &kernel.Resolution{What: &kernel.Resolution_Step{Step: &kernel.StepSettled{Outcome: outcome}}})
	}
	if strings.HasPrefix(name, "__orcher_") {
		settle(sessionTask(name, input, task.GetTaskQueue()))
		return
	}
	m := r.env.mock("task ", name)
	outcome, mocked := m.outcome(input)
	if !mocked {
		settle(&kernel.Outcome{End: kernel.End_END_FAILED, Result: &kernel.Outcome_Failure{Failure: &kernel.Failure{
			Message:   fmt.Sprintf("task %q has no mock; say what it answers with env.MockTask", name),
			ErrorType: "NotMocked", NonRetryable: true, Code: kernel.FailureCode_FAILURE_CODE_APPLICATION,
		}}})
		return
	}
	r.later(id, m.delay, func() {
		if failure := outcome.GetFailure(); failure != nil {
			if wait, again := retryAfter(task.GetRetryPolicy(), attempt, failure); again {
				r.later(id, wait, func() { r.runTask(id, task, attempt+1) })
				return
			}
		}
		settle(outcome)
	})
}

// sessionTask answers the tasks that workers run themselves for a session.
func sessionTask(name string, input []byte, queue string) *kernel.Outcome {
	answer := []byte("{}")
	if name == "__orcher_create_session" {
		var session struct {
			ID string `json:"session_id"`
		}
		_ = json.Unmarshal(input, &session) // the SDK encoded it
		answer, _ = json.Marshal(map[string]string{
			"session_id": session.ID, "session_queue": queue + "__session__test", "worker_identity": "test", "state": "Open",
		})
	}
	return &kernel.Outcome{End: kernel.End_END_COMPLETED, Result: &kernel.Outcome_Value{Value: payload(answer)}}
}

func (r *testRun) startChild(id string, start *kernel.StartChild) {
	var input []byte
	if len(start.GetInput()) > 0 {
		input = start.GetInput()[0].GetData()
	}
	name, workflowID := start.GetWorkflowType(), start.GetWorkflowId()
	r.children = append(r.children, workflowID)
	settle := func(runID string, outcome *kernel.Outcome) {
		outcome.Attempts = 1
		r.settle(id, &kernel.Resolution{What: &kernel.Resolution_Child{Child: &kernel.ChildSettled{
			ChildWorkflowId: workflowID, ChildRunId: runID, Outcome: outcome,
		}}})
	}
	fail := func(errorType, message string) {
		settle("", &kernel.Outcome{End: kernel.End_END_FAILED, Result: &kernel.Outcome_Failure{Failure: &kernel.Failure{
			Message: message, ErrorType: errorType, Code: kernel.FailureCode_FAILURE_CODE_APPLICATION,
		}}})
	}
	started := func(runID string) {
		r.give(id, &kernel.Resolution{What: &kernel.Resolution_ChildStarted{ChildStarted: &kernel.ChildStarted{
			ChildWorkflowId: workflowID, ChildRunId: runID,
		}}})
	}
	if m := r.env.mocks["child "+name]; m != nil && m.answer != nil {
		outcome, _ := m.outcome(input)
		started("mocked")
		r.later(id, m.delay, func() { settle("mocked", outcome) })
		return
	}
	definition := bridge.Workflow(name)
	if definition == nil {
		fail("NotMocked", fmt.Sprintf("child workflow %q has no function here and no mock; say what it answers with env.MockChildWorkflow", name))
		return
	}
	if open := r.env.runs[workflowID]; open != nil && open.ended == nil {
		fail("ChildWorkflowIdInUse", fmt.Sprintf("a workflow with the id %q is running", workflowID))
		return
	}
	child := &testRun{
		chain: &chain{
			timeout: start.GetExecutionTimeout().AsDuration(),
			policy:  start.GetRetryPolicy(),
			parent:  r.ref(),
			orphan:  start.GetOrphanPolicy(),
		},
		definition: definition,
		name:       name,
		workflowID: workflowID,
		queue:      start.GetTaskQueue(),
		input:      input,
	}
	child.chain.settled = func(how ended) {
		outcome := &kernel.Outcome{End: how.end}
		if how.end == kernel.End_END_COMPLETED {
			outcome.Result = &kernel.Outcome_Value{Value: payload(how.result)}
		} else {
			outcome.Result = &kernel.Outcome_Failure{Failure: how.failure}
		}
		settle(r.env.runs[workflowID].runID, outcome)
	}
	r.env.start(child, 0)
	started(child.runID)
}

func (e *TestWorkflowEnvironment) sendEvent(workflowID, name string, value *kernel.Payload) {
	if r := e.runs[workflowID]; r != nil {
		r.give("", &kernel.Resolution{What: &kernel.Resolution_Event{Event: &kernel.EventArrived{
			EventId: fmt.Sprintf("event-%d", len(r.history)), Name: name, Payload: value,
		}}})
	}
}

func (r *testRun) cancel() {
	r.give("", &kernel.Resolution{What: &kernel.Resolution_Cancel{Cancel: &kernel.CancelAsked{RequestedAt: timestamppb.New(r.env.now)}}})
}

// stop ends what the run waits for and what times it.
func (r *testRun) stop() {
	for _, s := range r.steps {
		if s.pending != nil {
			s.pending()
			s.pending = nil
		}
	}
	if r.timeout != nil {
		r.timeout.stopped = true
	}
}

func (r *testRun) restart(restart *kernel.RestartFresh) {
	next := &testRun{chain: r.chain, definition: r.definition, name: r.name, workflowID: r.workflowID, queue: r.queue}
	if len(restart.GetInput()) > 0 {
		next.input = restart.GetInput()[0].GetData()
	}
	if name := restart.GetWorkflowType(); name != "" && name != r.name {
		next.name, next.definition = name, bridge.Workflow(name)
		if next.definition == nil {
			r.end(ended{err: fmt.Errorf("orchertest: workflow %q restarted as %q, which has no function here", r.name, name)})
			return
		}
	}
	if queue := restart.GetTaskQueue(); queue != "" {
		next.queue = queue
	}
	if policy := restart.GetRetryPolicy(); policy != nil {
		r.chain.policy = policy
	}
	r.ended = &ended{end: kernel.End_END_COMPLETED}
	r.stop()
	r.env.start(next, 0)
}

// end ends the run, and the workflow with it unless it is retried.
func (r *testRun) end(how ended) {
	if how.end == kernel.End_END_FAILED {
		if wait, again := retryAfter(r.chain.policy, r.attempt, how.failure); again {
			r.ended = &how
			r.stop()
			r.env.start(&testRun{
				chain: r.chain, definition: r.definition, name: r.name, workflowID: r.workflowID,
				queue: r.queue, input: r.input, attempt: r.attempt + 1,
			}, wait)
			return
		}
	}
	if how.failure == nil && how.err != nil {
		how.end = kernel.End_END_FAILED
		how.failure = &kernel.Failure{Message: how.err.Error(), Code: kernel.FailureCode_FAILURE_CODE_APPLICATION}
	} else if how.failure != nil {
		how.err = &orcher.WorkflowError{Code: errorCode(how.end), Message: how.failure.GetMessage(), WorkflowID: r.workflowID, RunID: r.runID}
	}
	r.ended = &how
	r.stop()
	if r.chain.deadline != nil {
		r.chain.deadline.stopped = true
	}
	for _, id := range r.children {
		child := r.env.runs[id]
		if child == nil || child.chain.parent.GetRunId() != r.runID || child.ended != nil {
			continue
		}
		switch child.chain.orphan {
		case kernel.OrphanPolicy_ORPHAN_POLICY_ABANDON:
		case kernel.OrphanPolicy_ORPHAN_POLICY_TERMINATE:
			child.end(ended{end: kernel.End_END_TERMINATED, failure: &kernel.Failure{Message: "its parent ended", Code: kernel.FailureCode_FAILURE_CODE_TERMINATED}})
		default:
			child.cancel()
		}
	}
	if r.chain.settled != nil {
		r.chain.settled(how)
	}
}

func errorCode(end kernel.End) orcher.ErrorCode {
	switch end {
	case kernel.End_END_CANCELLED:
		return orcher.CodeWorkflowCanceled
	case kernel.End_END_TERMINATED:
		return orcher.CodeWorkflowTerminated
	case kernel.End_END_TIMED_OUT:
		return orcher.CodeWorkflowTimeout
	default:
		return orcher.CodeWorkflowExecutionFailed
	}
}

// terminate ends the run at once.
func (r *testRun) terminate(reason string) {
	r.end(ended{end: kernel.End_END_TERMINATED, failure: &kernel.Failure{Message: reason, Code: kernel.FailureCode_FAILURE_CODE_TERMINATED}})
}

// stuck says what the run waits for, when nothing is left that could end the
// wait.
func (r *testRun) stuck() error {
	if len(r.waiting) > 0 {
		return fmt.Errorf("orchertest: workflow %q waits for the event %q, and nothing is left that sends it. "+
			"Start the workflow with StartWorkflow and send the event with SendEvent before asking for the result", r.name, strings.Join(r.waiting, `", "`))
	}
	for _, id := range r.children {
		if child := r.env.runs[id]; child != nil && child.ended == nil {
			return fmt.Errorf("orchertest: workflow %q waits for its child: %w", r.name, child.stuck())
		}
	}
	return fmt.Errorf("orchertest: workflow %q waits, and nothing is left that could end the wait", r.name)
}
