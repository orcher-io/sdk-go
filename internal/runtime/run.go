package runtime

import (
	"errors"
	"iter"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// Run is a workflow run whose code this worker is running.
//
// The code runs as coroutines, one at a time: the workflow's function, and
// one for each Start. Each runs until it waits for something.
// Once all of them wait, the run is given the next outcome its history holds
// and they run again. Outcomes are given one by one, in the order they were
// recorded, whether they came in one activation or in several. So the code
// takes its steps in the same order when it is replayed as when it first ran.
type Run struct {
	runner    *Runner
	ref       *kernel.RunRef
	started   *kernel.RunStarted
	random    *Random
	startedAt time.Time
	now       time.Time
	state     map[string][]byte
	verify    bool
	activity  []byte // the activation being answered, by its id

	coroutines []*coroutine
	current    *coroutine
	// dropped ends the code: nothing it does from here on is kept.
	dropped bool

	// outcomes are the outcomes of the run's steps, by the key of the call,
	// including those the code has not been given yet.
	outcomes map[string]*outcome
	// queue holds the resolutions the code has not been given yet.
	queue []*kernel.Resolution
	// given is the sequence of the last resolution the code was given, and
	// loaded of the last one that came.
	given, loaded uint64
	// recorded is every step the history records.
	recorded map[string]bool
	// events are the events the code has been given and has not taken, oldest
	// first, by name.
	events map[string][]*event
	// children is the run id of each child the code has been told started, by
	// workflow id.
	children map[string]string
	// patches is every patch the history records, and answers what Patched
	// has answered.
	patches, answers map[string]bool
	// asked is every update waiting to be answered in this activation.
	asked []*kernel.UpdateArrived
	// queries and updates are the answers to what was asked.
	queries []*kernel.QueryAnswer
	updates []*kernel.UpdateAnswer
	// queryHandlers and updateHandlers are those the code registered.
	queryHandlers, updateHandlers map[string]Handler
	// novel says the code is past what an earlier activation ran.
	novel bool

	sequence uint64
	// waiting is every call with no outcome yet, by key.
	waiting map[string][]*Call
	// named is every step the code has called for, as recorded names them.
	named map[string]bool
	// issued is every call made in this activation, in order.
	issued []*Call
	// open is every call whose options can still change.
	open []*Call

	cancelAsked     bool
	cancelSequence  uint64
	cancelDelivered bool

	ended   bool
	result  []byte
	failure error

	// busySince is when the code was last let run, in Unix nanoseconds, or 0
	// while it waits or runs a closure.
	busySince atomic.Int64
}

// outcome is how a step ended.
type outcome struct {
	sequence uint64
	at       time.Time
	// outcome is nil for a timer.
	outcome *kernel.Outcome
}

// StepKind is a kind of durable call, as its step id names it.
type StepKind string

const (
	StepTask  StepKind = "task"
	StepTimer StepKind = "timer"
	StepValue StepKind = "value"
	StepAwait StepKind = "await"
	StepChild StepKind = "child"
)

// event is an event sent to the run.
type event struct {
	sequence uint64
	at       time.Time
	payload  []byte
}

// kernelStepID is the id sdk-core gives the call.
func kernelStepID(kind StepKind, sequence uint64, _ string) string {
	return string(kind) + "-" + strconv.FormatUint(sequence, 10)
}

// kernelChildID is the workflow id sdk-core gives a child with no other.
func kernelChildID(r *Run, sequence uint64) string {
	return r.started.GetHistoryLineage() + "-child-" + strconv.FormatUint(sequence, 10)
}

// Call is a durable call the code made.
type Call struct {
	run *Run
	// id is what the engine names the step by: a child's is its workflow id.
	id       string
	kind     StepKind
	sequence uint64
	// what is the call as sdk-core takes it: identified only (its kind and
	// what it called for) when history answers it, whole otherwise.
	what func(satisfied bool) *kernel.Command
	// also is what the engine is to do once, with recording a value.
	also *kernel.Command
	// outcome is set once the code can have it.
	outcome *outcome
	// sent says the engine has been told of the call, or soon will be.
	sent bool
	// reached is a call that history records and that the workflow stopped
	// waiting for when it was cancelled: it is named, and not sent again.
	reached bool
	// kept is a call that is sent whether or not it is waited for.
	kept bool
	// withdrawn is a call that was never sent, since what it was for is
	// settled: the workflow learned it was cancelled where it would have
	// waited for it.
	withdrawn bool
	// sealed is a call whose options no longer change.
	sealed bool
}

// ErrCanceled is the error of the wait at which a workflow learns that it was
// asked to cancel.
var ErrCanceled = errors.New("workflow was canceled")

// Restart is the error of a workflow that ends to start again.
type Restart struct {
	Command *kernel.RestartFresh
	// Err is why it cannot, if it cannot.
	Err error
}

func (*Restart) Error() string { return "the workflow restarts with a fresh history" }

// runDropped unwinds the code of a run that is dropped.
type runDropped struct{}

// ErrForeignGoroutine is the error of a context used where it cannot be.
var ErrForeignGoroutine = errors.New("orcher: a workflow's context was used from a goroutine the workflow did not start with ctx.Go")

// ErrInHandler is the error of a step in a query's or an update's handler.
var ErrInHandler = errors.New("orcher: a query or update handler only reads and changes the workflow's state, and cannot run steps or wait")

// coroutine is one line of the workflow's code.
type coroutine struct {
	resume    func() (struct{}, bool)
	stop      func()
	yield     func(struct{}) bool
	goroutine uint64
	// ready says whether what it waits for has come; nil when it waits for
	// nothing.
	ready func() bool
	done  bool
	// handler is "query" or "update" for the handler of one, which never
	// waits.
	handler string
}

// Start adds a coroutine running body. It first runs when its turn comes.
func (r *Run) Start(body func()) {
	c := &coroutine{}
	c.resume, c.stop = iter.Pull(func(yield func(struct{}) bool) {
		c.yield = yield
		c.goroutine = goroutineID()
		defer func() {
			c.done = true
			switch p := recover().(type) {
			case nil, runDropped:
			default:
				r.fail(&Panicked{What: "workflow", Value: p})
				r.runner.Log.Error("workflow panicked",
					"workflow", r.ref.GetWorkflowType(), "workflow_id", r.ref.GetWorkflowId(),
					"panic", p, "stack", stack())
			}
		}()
		body()
	})
	r.coroutines = append(r.coroutines, c)
}

// Usable says whether the code calling can run steps and wait.
func (r *Run) Usable() error {
	if err := r.OnTurn(); err != nil {
		return err
	}
	if r.current.handler != "" {
		return ErrInHandler
	}
	return nil
}

// OnTurn says whether the code calling is the coroutine whose turn it is.
// Anything else must not touch the run, and switching from it would crash the
// program.
func (r *Run) OnTurn() error {
	if c := r.current; c == nil || c.goroutine != goroutineID() {
		return ErrForeignGoroutine
	}
	if r.dropped {
		panic(runDropped{})
	}
	return nil
}

// Park gives up the turn until ready.
func (r *Run) Park(ready func() bool) {
	r.seal()
	c := r.current
	c.ready = ready
	if !c.yield(struct{}{}) || r.dropped {
		panic(runDropped{})
	}
}

// seal fixes the options of every call made so far.
func (r *Run) seal() {
	for _, c := range r.open {
		c.sealed = true
	}
	r.open = r.open[:0]
}

// fail ends the run with a failure.
func (r *Run) fail(err error) {
	if !r.ended {
		r.ended, r.failure = true, err
	}
}

// advance runs the code until it ends or has nothing left to go on.
func (r *Run) advance() {
	for {
		r.takeTurns()
		if r.ended || len(r.queue) == 0 {
			return
		}
		next := r.queue[0]
		r.queue = r.queue[1:]
		r.give(next)
	}
}

// takeTurns runs each coroutine that can go on, in the order they were
// started, until none can.
func (r *Run) takeTurns() {
	for progress := true; progress; {
		progress = false
		// A coroutine may start others while it runs.
		for i := 0; i < len(r.coroutines); i++ {
			c := r.coroutines[i]
			if c.ready != nil && !c.ready() {
				continue
			}
			progress = true
			c.ready = nil
			r.current = c
			r.busySince.Store(time.Now().UnixNano())
			c.resume()
			r.busySince.Store(0)
			r.current = nil
			if r.ended {
				return
			}
		}
		r.coroutines = slices.DeleteFunc(r.coroutines, func(c *coroutine) bool { return c.done })
	}
}

// give lets the code have what a resolution says.
func (r *Run) give(resolution *kernel.Resolution) {
	r.given = resolution.GetSequence()
	if !resolution.GetReplaying() {
		r.novel = true
	}
	switch what := resolution.GetWhat().(type) {
	case *kernel.Resolution_Step, *kernel.Resolution_Timer:
		r.answerCalls(resolution.GetStepId())
	case *kernel.Resolution_Child:
		id := what.Child.GetChildWorkflowId()
		if run := what.Child.GetChildRunId(); run != "" {
			r.children[id] = run
		}
		r.answerCalls(childKey(id))
	case *kernel.Resolution_ChildStarted:
		r.children[what.ChildStarted.GetChildWorkflowId()] = what.ChildStarted.GetChildRunId()
	case *kernel.Resolution_Event:
		name := what.Event.GetName()
		r.events[name] = append(r.events[name], &event{
			sequence: resolution.GetSequence(),
			at:       resolution.GetAt().AsTime(),
			payload:  what.Event.GetPayload().GetData(),
		})
	case *kernel.Resolution_Update:
		if resolution.GetAt() == nil {
			// History does not hold it: it waits for this activation's
			// answer.
			r.asked = append(r.asked, what.Update)
			return
		}
		// It was answered here before. It runs again for what it changed.
		r.update(what.Update)
	case *kernel.Resolution_Cancel:
		// Only the first request is delivered.
		if !r.cancelAsked {
			r.cancelAsked = true
			r.cancelSequence = resolution.GetSequence()
		}
	}
}

func (r *Run) answerCalls(key string) {
	for _, c := range r.waiting[key] {
		c.outcome = r.outcomes[key]
	}
	delete(r.waiting, key)
}

// childKey is a child's key: its workflow id, which the code may choose, kept
// apart from the ids of steps.
func childKey(workflowID string) string { return "child:" + workflowID }

func (c *Call) key() string {
	if c.kind == StepChild {
		return childKey(c.id)
	}
	return c.id
}

// load takes in what an activation adds to what the run holds.
func (r *Run) load(a *kernel.RunActivation) error {
	r.activity = a.GetActivationId()
	r.verify = a.GetMode() == kernel.ActivationMode_ACTIVATION_MODE_VERIFY
	r.recorded = make(map[string]bool, len(a.GetRecordedSteps()))
	for _, id := range a.GetRecordedSteps() {
		r.recorded[id] = true
	}
	r.patches = make(map[string]bool, len(a.GetRecordedPatches()))
	for _, id := range a.GetRecordedPatches() {
		r.patches[id] = true
	}
	for _, resolution := range a.GetResolutions() {
		if resolution.GetWhat() == nil {
			return &protocolError{
				kind:    kernel.ProtocolErrorKind_PROTOCOL_ERROR_KIND_UNKNOWN_RESOLUTION,
				message: "the activation holds an outcome this SDK does not know",
			}
		}
		if resolution.Sequence == 0 {
			// Not numbered: it keeps its place in the list.
			resolution.Sequence = r.loaded + 1
		}
		r.loaded = max(r.loaded, resolution.Sequence)
		switch what := resolution.GetWhat().(type) {
		case *kernel.Resolution_Started:
			continue
		case *kernel.Resolution_Step:
			r.settle(resolution.GetStepId(), resolution, what.Step.GetOutcome())
		case *kernel.Resolution_Timer:
			r.settle(resolution.GetStepId(), resolution, nil)
		case *kernel.Resolution_Child:
			r.settle(childKey(what.Child.GetChildWorkflowId()), resolution, what.Child.GetOutcome())
		}
		r.queue = append(r.queue, resolution)
	}
	return nil
}

func (r *Run) settle(key string, resolution *kernel.Resolution, how *kernel.Outcome) {
	if _, settled := r.outcomes[key]; settled {
		return // the first is the one the run observes
	}
	r.outcomes[key] = &outcome{sequence: resolution.GetSequence(), at: resolution.GetAt().AsTime(), outcome: how}
}

// Issue makes a durable call. It takes its number whether or not history
// answers it, so the calls after it are named the same on every replay.
func (r *Run) Issue(kind StepKind, name string, what func(satisfied bool) *kernel.Command) *Call {
	c := &Call{run: r, kind: kind, sequence: r.sequence, what: what}
	r.sequence++
	r.issued = append(r.issued, c)
	r.open = append(r.open, c)
	if kind == StepChild {
		c.SetID(r.runner.ChildID(r, c.sequence))
	} else {
		c.SetID(r.runner.StepID(kind, c.sequence, name))
	}
	return c
}

// SetID gives the call the id its step is known by, and what came of that step.
func (c *Call) SetID(id string) {
	r := c.run
	if c.id != "" {
		delete(r.named, c.id)
		r.waiting[c.key()] = slices.DeleteFunc(r.waiting[c.key()], func(other *Call) bool { return other == c })
	}
	c.id = id
	r.named[id] = true
	if settled := r.outcomes[c.key()]; settled != nil && settled.sequence <= r.given {
		c.outcome = settled
	} else if c.kind != StepValue && c.kind != StepAwait {
		r.waiting[c.key()] = append(r.waiting[c.key()], c)
	}
}

// Answered says whether history holds the call's outcome, whether or not the
// code has been given it.
func (c *Call) Answered() bool { return c.run.outcomes[c.key()] != nil }

// Wait waits for the call's outcome. It returns ErrCanceled when this
// is the wait at which the workflow learns that it was asked to cancel: the
// first one that did not have its outcome before the request came.
func (c *Call) Wait() error {
	r := c.run
	if err := r.Usable(); err != nil {
		return err
	}
	for {
		if c.withdrawn {
			return ErrCanceled
		}
		if c.outcome != nil && !r.cancelledBy(c.outcome.sequence) {
			r.observe(c.outcome.at)
			return nil
		}
		if r.cancelling() {
			r.cancelDelivered = true
			c.abandon()
			return ErrCanceled
		}
		r.Park(func() bool { return c.outcome != nil || r.cancelling() })
	}
}

// cancelling says the run was asked to cancel and its code has not been told.
func (r *Run) cancelling() bool { return r.cancelAsked && !r.cancelDelivered }

// cancelledBy says the code is to be told of a cancellation before what
// history holds at sequence.
func (r *Run) cancelledBy(sequence uint64) bool {
	return r.cancelling() && r.cancelSequence < sequence
}

// observe moves the workflow's clock to when what its code learned happened.
func (r *Run) observe(at time.Time) {
	if at.After(r.now) {
		r.now = at
	}
}

// abandon stops waiting for the call.
func (c *Call) abandon() {
	if c.run.recorded[c.id] {
		c.reached = true
	} else if !c.sent && !c.kept {
		c.withdrawn = true
	}
}

// commands is every call made in this activation, as sdk-core takes them.
// With ahead they are for a checkpoint, which records values and does nothing
// else: a value recorded with something for the engine to do is left out, or a
// crash after it would leave that undone.
func (r *Run) commands(ahead bool) []*kernel.Command {
	commands := make([]*kernel.Command, 0, len(r.issued)+1)
	for _, c := range r.issued {
		if c.withdrawn || ahead && c.also != nil {
			continue
		}
		satisfied := c.Answered() || c.reached
		command := c.what(satisfied)
		if command == nil {
			continue
		}
		command.Seq, command.Satisfied = c.sequence, satisfied
		if c.kind != StepChild {
			command.StepId = c.id
		}
		commands = append(commands, command)
		if c.also != nil {
			// sdk-core names the step by the call's number, and the engine takes a
			// second one of the same name for a repeat: it needs its own.
			c.also.Seq = c.sequence
			commands = append(commands, c.also)
		}
	}
	return commands
}

// checkpoint tells the engine what the run has done so far, so that a crash
// later in the activation does not run a closure again.
func (r *Run) checkpoint() {
	if r.runner.Checkpoint == nil || r.verify {
		return
	}
	r.seal()
	for _, c := range r.issued {
		c.sent = true
	}
	r.runner.Checkpoint(&kernel.RunActivationResult{
		ActivationId: r.activity,
		Outcome:      &kernel.RunActivationResult_Commands{Commands: &kernel.Commands{Commands: r.commands(true)}},
	})
}

// answer is what the activation did.
func (r *Run) answer(a *kernel.RunActivation) *kernel.RunActivationResult {
	result := &kernel.RunActivationResult{ActivationId: a.GetActivationId(), Queries: r.queries, Updates: r.updates}
	r.queries, r.updates = nil, nil

	commands := r.commands(false)
	var restart *Restart
	if errors.As(r.failure, &restart) && restart.Err != nil {
		r.failure, restart = restart.Err, nil
	}
	switch {
	case !r.ended:
	case r.failure == nil:
		commands = append(commands, &kernel.Command{What: &kernel.Command_CompleteRun{
			CompleteRun: &kernel.CompleteRun{Result: Payload(r.result)},
		}})
	case restart != nil:
		commands = append(commands, &kernel.Command{What: &kernel.Command_RestartFresh{RestartFresh: restart.Command}})
	case r.cancelDelivered && errors.Is(r.failure, ErrCanceled):
		commands = append(commands, &kernel.Command{What: &kernel.Command_EndCancelled{
			EndCancelled: &kernel.EndCancelled{},
		}})
	default:
		failure := r.runner.Failure(r.failure)
		// The engine names a workflow's failure by its message alone, as the
		// other SDKs report it.
		failure.ErrorType = ""
		result.Outcome = &kernel.RunActivationResult_WorkflowFailed{WorkflowFailed: failure}
		result.CallsBeforeFailure = &kernel.Commands{Commands: commands}
		return result
	}
	result.Outcome = &kernel.RunActivationResult_Commands{Commands: &kernel.Commands{Commands: commands}}
	r.issued = nil
	return result
}

// drop ends the run's code where it waits. What its deferred functions do is
// not kept.
func (r *Run) drop() {
	r.dropped = true
	for _, c := range r.coroutines {
		r.current = c
		c.stop()
	}
	r.coroutines = nil
}
