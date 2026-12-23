package orcher

import (
	"errors"
	"fmt"
	"iter"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// run is a workflow run whose code this worker is running.
//
// The code runs as coroutines, one at a time: the workflow's function, and
// one for each WorkflowContext.Go. Each runs until it waits for something.
// Once all of them wait, the run is given the next outcome its history holds
// and they run again. Outcomes are given one by one, in the order they were
// recorded, whether they came in one activation or in several. So the code
// takes its steps in the same order when it is replayed as when it first ran.
type run struct {
	runner   *workflowRunner
	ref      *kernel.RunRef
	started  *kernel.RunStarted
	random   *WorkflowRandom
	now      time.Time
	state    map[string][]byte
	verify   bool
	activity []byte // the activation being answered, by its id

	coroutines []*coroutine
	current    *coroutine
	// dropped ends the code: nothing it does from here on is kept.
	dropped bool

	// outcomes are the outcomes of the run's steps, by step id, including
	// those the code has not been given yet.
	outcomes map[string]*outcome
	// queue holds the resolutions the code has not been given yet.
	queue []*kernel.Resolution
	// given is the sequence of the last resolution the code was given, and
	// loaded of the last one that came.
	given, loaded uint64
	// recorded is every step the history records.
	recorded map[string]bool

	sequence uint64
	// waiting is every call with no outcome yet, by step id.
	waiting map[string]*call
	// issued is every call made in this activation, in order.
	issued []*call
	// open is every call whose options can still change.
	open []*call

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

// stepKind is a kind of durable call, as its step id names it.
type stepKind string

const (
	stepTask  stepKind = "task"
	stepTimer stepKind = "timer"
	stepValue stepKind = "value"
)

// kernelStepID is the id sdk-core gives the call.
func kernelStepID(kind stepKind, sequence uint64, _ string) string {
	return string(kind) + "-" + strconv.FormatUint(sequence, 10)
}

// call is a durable call the code made.
type call struct {
	run      *run
	id       string
	sequence uint64
	// what is the call as sdk-core takes it: identified only (its kind and
	// what it called for) when history answers it, whole otherwise.
	what func(satisfied bool) *kernel.Command
	// outcome is set once the code can have it.
	outcome *outcome
	// sent says the engine has been told of the call, or soon will be.
	sent bool
	// reached is a call that history records and that the workflow stopped
	// waiting for when it was cancelled: it is named, and not sent again.
	reached bool
	// withdrawn is a call that was never sent, since the workflow learned it
	// was cancelled where it would have waited for it.
	withdrawn bool
	// sealed is a call whose options no longer change.
	sealed bool
}

// runDropped unwinds the code of a run that is dropped.
type runDropped struct{}

// errForeignGoroutine is the error of a context used where it cannot be.
var errForeignGoroutine = errors.New("orcher: a workflow's context was used from a goroutine the workflow did not start with ctx.Go")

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
}

// start adds a coroutine running body. It first runs when its turn comes.
func (r *run) start(body func()) {
	c := &coroutine{}
	c.resume, c.stop = iter.Pull(func(yield func(struct{}) bool) {
		c.yield = yield
		c.goroutine = goroutineID()
		defer func() {
			c.done = true
			switch p := recover().(type) {
			case nil, runDropped:
			default:
				r.fail(&panicked{what: "workflow", value: p})
				r.runner.log.Error("workflow code panicked",
					"workflow", r.ref.GetWorkflowType(), "workflow_id", r.ref.GetWorkflowId(),
					"panic", p, "stack", stack())
			}
		}()
		body()
	})
	r.coroutines = append(r.coroutines, c)
}

// goroutineID is the running goroutine's number.
func goroutineID() uint64 {
	var buffer [64]byte
	text := string(buffer[:runtime.Stack(buffer[:], false)])
	id, _, _ := strings.Cut(strings.TrimPrefix(text, "goroutine "), " ")
	n, _ := strconv.ParseUint(id, 10, 64)
	return n
}

// usable says whether the code calling is the coroutine whose turn it is.
// Anything else must not touch the run, and switching from it would crash the
// program.
func (r *run) usable() error {
	if c := r.current; c == nil || c.goroutine != goroutineID() {
		return errForeignGoroutine
	}
	if r.dropped {
		panic(runDropped{})
	}
	return nil
}

// park gives up the turn until ready.
func (r *run) park(ready func() bool) {
	r.seal()
	c := r.current
	c.ready = ready
	if !c.yield(struct{}{}) || r.dropped {
		panic(runDropped{})
	}
}

// seal fixes the options of every call made so far.
func (r *run) seal() {
	for _, c := range r.open {
		c.sealed = true
	}
	r.open = r.open[:0]
}

// fail ends the run with a failure.
func (r *run) fail(err error) {
	if !r.ended {
		r.ended, r.failure = true, err
	}
}

// advance runs the code until it ends or has nothing left to go on.
func (r *run) advance() {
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
func (r *run) takeTurns() {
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
func (r *run) give(resolution *kernel.Resolution) {
	r.given = resolution.GetSequence()
	switch what := resolution.GetWhat().(type) {
	case *kernel.Resolution_Step, *kernel.Resolution_Timer:
		id := resolution.GetStepId()
		if c := r.waiting[id]; c != nil {
			c.outcome = r.outcomes[id]
			delete(r.waiting, id)
		}
	case *kernel.Resolution_Cancel:
		// Only the first request is delivered.
		if !r.cancelAsked {
			r.cancelAsked = true
			r.cancelSequence = resolution.GetSequence()
		}
	default:
		_ = what // nothing in this version of the SDK waits for the rest
	}
}

// load takes in what an activation adds to what the run holds.
func (r *run) load(a *kernel.RunActivation) error {
	r.activity = a.GetActivationId()
	r.verify = a.GetMode() == kernel.ActivationMode_ACTIVATION_MODE_VERIFY
	r.recorded = make(map[string]bool, len(a.GetRecordedSteps()))
	for _, id := range a.GetRecordedSteps() {
		r.recorded[id] = true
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
			r.settle(resolution, what.Step.GetOutcome())
		case *kernel.Resolution_Timer:
			r.settle(resolution, nil)
		}
		r.queue = append(r.queue, resolution)
	}
	return nil
}

func (r *run) settle(resolution *kernel.Resolution, how *kernel.Outcome) {
	id := resolution.GetStepId()
	if _, settled := r.outcomes[id]; settled {
		return // the first is the one the run observes
	}
	r.outcomes[id] = &outcome{sequence: resolution.GetSequence(), at: resolution.GetAt().AsTime(), outcome: how}
}

// issue makes a durable call. It takes its number whether or not history
// answers it, so the calls after it are named the same on every replay.
func (r *run) issue(kind stepKind, name string, what func(satisfied bool) *kernel.Command) *call {
	c := &call{run: r, sequence: r.sequence, id: r.runner.stepID(kind, r.sequence, name), what: what}
	r.sequence++
	r.issued = append(r.issued, c)
	r.open = append(r.open, c)
	if settled := r.outcomes[c.id]; settled != nil && settled.sequence <= r.given {
		c.outcome = settled
	} else if kind != stepValue {
		r.waiting[c.id] = c
	}
	return c
}

// answered says whether history holds the call's outcome, whether or not the
// code has been given it.
func (c *call) answered() bool { return c.run.outcomes[c.id] != nil }

// wait waits for the call's outcome. It returns ErrWorkflowCanceled when this
// is the wait at which the workflow learns that it was asked to cancel: the
// first one that did not have its outcome before the request came.
func (c *call) wait() error {
	r := c.run
	if err := r.usable(); err != nil {
		return err
	}
	for {
		if c.withdrawn {
			return ErrWorkflowCanceled
		}
		cancelling := r.cancelAsked && !r.cancelDelivered
		if c.outcome != nil && (!cancelling || c.outcome.sequence < r.cancelSequence) {
			if c.outcome.at.After(r.now) {
				r.now = c.outcome.at
			}
			return nil
		}
		if cancelling {
			r.cancelDelivered = true
			if r.recorded[c.id] {
				c.reached = true
			} else if !c.sent {
				c.withdrawn = true
			}
			return ErrWorkflowCanceled
		}
		r.park(func() bool { return c.outcome != nil || r.cancelAsked && !r.cancelDelivered })
	}
}

// commands is every call made in this activation, as sdk-core takes them.
func (r *run) commands() []*kernel.Command {
	commands := make([]*kernel.Command, 0, len(r.issued)+1)
	for _, c := range r.issued {
		if c.withdrawn {
			continue
		}
		satisfied := c.answered() || c.reached
		command := c.what(satisfied)
		if command == nil {
			continue
		}
		command.Seq, command.StepId, command.Satisfied = c.sequence, c.id, satisfied
		commands = append(commands, command)
	}
	return commands
}

// checkpoint tells the engine what the run has done so far, so that a crash
// later in the activation does not run a closure again.
func (r *run) checkpoint() {
	if r.runner.checkpoint == nil || r.verify {
		return
	}
	r.seal()
	for _, c := range r.issued {
		c.sent = true
	}
	r.runner.checkpoint(&kernel.RunActivationResult{
		ActivationId: r.activity,
		Outcome:      &kernel.RunActivationResult_Commands{Commands: &kernel.Commands{Commands: r.commands()}},
	})
}

// answer is what the activation did.
func (r *run) answer(a *kernel.RunActivation) *kernel.RunActivationResult {
	result := &kernel.RunActivationResult{ActivationId: a.GetActivationId()}
	for _, query := range a.GetQueries() {
		result.Queries = append(result.Queries, &kernel.QueryAnswer{
			QueryId: query.GetQueryId(),
			Answer: &kernel.QueryAnswer_Failure{Failure: &kernel.Failure{
				Message: fmt.Sprintf("workflow %q has no query %q", r.ref.GetWorkflowType(), query.GetName()),
			}},
		})
	}
	for _, resolution := range a.GetResolutions() {
		if update := resolution.GetUpdate(); update != nil {
			result.Updates = append(result.Updates, &kernel.UpdateAnswer{
				UpdateId: update.GetUpdateId(),
				Answer: &kernel.UpdateAnswer_Rejected{Rejected: &kernel.Failure{
					Message: fmt.Sprintf("workflow %q has no update %q", r.ref.GetWorkflowType(), update.GetName()),
				}},
			})
		}
	}

	commands := r.commands()
	switch {
	case !r.ended:
	case r.failure == nil:
		commands = append(commands, &kernel.Command{What: &kernel.Command_CompleteRun{
			CompleteRun: &kernel.CompleteRun{Result: payloadOf(r.result)},
		}})
	case r.cancelDelivered && errors.Is(r.failure, ErrWorkflowCanceled):
		commands = append(commands, &kernel.Command{What: &kernel.Command_EndCancelled{
			EndCancelled: &kernel.EndCancelled{},
		}})
	default:
		failure := failureOf(r.failure)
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
func (r *run) drop() {
	r.dropped = true
	for _, c := range r.coroutines {
		r.current = c
		c.stop()
	}
	r.coroutines = nil
}
