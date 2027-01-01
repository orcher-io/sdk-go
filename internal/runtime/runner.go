package runtime

import (
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// Workflow runs the code of a workflow on its encoded input.
type Workflow func(r *Run, input []byte) ([]byte, error)

// Runner runs workflow activations. Its fields are set before it runs any.
type Runner struct {
	// Workflows is the workflows it runs, by name.
	Workflows map[string]Workflow
	// Queries and Updates answer those of every workflow, by name.
	Queries, Updates map[string]Handler
	// Failure is an error of the code as the engine is told it.
	Failure func(error) *kernel.Failure
	Log     *slog.Logger
	// Checkpoint hands over an activation's progress; nil keeps it.
	Checkpoint func(*kernel.RunActivationResult)
	// StuckAfter is how long workflow code may run without waiting. Code past
	// it is taken to be blocked on something that Orcher does not know about.
	StuckAfter time.Duration
	// Observe is shown each run once its code has gone as far as it can.
	Observe func(*Run)
	// StepID names steps. It is sdk-core's rule except in the test that
	// replays runs recorded before that rule existed.
	StepID func(kind StepKind, sequence uint64, name string) string
	// ChildID is the workflow id of a child the code does not name, by the
	// same rule.
	ChildID func(r *Run, sequence uint64) string
	// AnyScheme runs those recorded runs, which have no lineage or seed.
	AnyScheme bool

	mu sync.Mutex
	// held is the runs whose code waits here between activations, by run id.
	held map[string]*Run
}

// NewRunner is a runner of workflows that names steps as sdk-core does.
func NewRunner(workflows map[string]Workflow, failure func(error) *kernel.Failure, log *slog.Logger) *Runner {
	return &Runner{
		Workflows:  workflows,
		Failure:    failure,
		Log:        log,
		StuckAfter: 10 * time.Second,
		StepID:     kernelStepID,
		ChildID:    kernelChildID,
		held:       make(map[string]*Run),
	}
}

// protocolError is an activation that could not be processed. It never fails
// the run: sdk-core hands the run to another worker, or sends it again whole.
type protocolError struct {
	kind    kernel.ProtocolErrorKind
	message string
}

func (e *protocolError) Error() string { return e.message }

func (e *protocolError) answer(a *kernel.RunActivation) *kernel.RunActivationResult {
	return &kernel.RunActivationResult{
		ActivationId: a.GetActivationId(),
		Outcome: &kernel.RunActivationResult_ProtocolError{ProtocolError: &kernel.ProtocolError{
			Message: e.message,
			Kind:    e.kind,
		}},
	}
}

// Answer runs an activation.
func (w *Runner) Answer(a *kernel.RunActivation) *kernel.RunActivationResult {
	for _, id := range a.GetReleaseRuns() {
		if r := w.take(id); r != nil {
			r.drop()
		}
	}
	r, refused := w.runFor(a)
	if refused == nil {
		refused = r.load(a)
	}
	if refused != nil {
		if r != nil {
			r.drop()
		}
		return asProtocolError(refused).answer(a)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		returned := false
		defer func() {
			if !returned {
				// runtime.Goexit, which testing.T.FailNow calls, ends this
				// goroutine too.
				r.fail(&Panicked{What: "workflow", Value: "it called runtime.Goexit"})
			}
		}()
		r.advance()
		r.answerAsked(a.GetQueries())
		returned = true
	}()
	if stuck := w.watch(r, done); stuck {
		// The code still runs, and is dropped where it next waits.
		go func() {
			<-done
			r.drop()
		}()
		message := fmt.Sprintf("workflow %q ran for %v without waiting for anything Orcher knows about. "+
			"It may be blocked on a channel, a lock or a call that belongs in a task, in ctx.Execute or in ctx.Go",
			r.ref.GetWorkflowType(), w.StuckAfter)
		w.Log.Error(message, "workflow_id", r.ref.GetWorkflowId(), "run_id", r.ref.GetRunId())
		return (&protocolError{message: message}).answer(a)
	}

	// The engine records an update where it gets the answer, which is not
	// where the code has got to: a run that answers one is replayed next.
	replayNext := len(r.updates) > 0
	result := r.answer(a)
	if w.Observe != nil {
		w.Observe(r)
	}
	if a.GetHold() && !r.ended && !replayNext {
		w.keep(r)
	} else {
		r.drop()
	}
	return result
}

// watch waits for the code to give up its turn, or to have had it too long.
func (w *Runner) watch(r *Run, done <-chan struct{}) (stuck bool) {
	timer := time.NewTimer(w.StuckAfter)
	defer timer.Stop()
	for {
		select {
		case <-done:
			return false
		case <-timer.C:
		}
		left := w.StuckAfter
		if since := r.busySince.Load(); since != 0 {
			left -= time.Since(time.Unix(0, since))
		}
		if left <= 0 {
			return true
		}
		timer.Reset(left)
	}
}

// runFor is the run an activation is for: the one held here when it goes on
// from there, and otherwise a new one that runs its code from the start.
func (w *Runner) runFor(a *kernel.RunActivation) (*Run, error) {
	ref := a.GetRun()
	if ref == nil {
		return nil, &protocolError{message: "the activation names no run"}
	}
	held := w.take(ref.GetRunId())
	if a.GetContinues() {
		if held != nil {
			held.novel = true
		}
		if held == nil || held.loaded != a.GetResumesAfter() {
			return held, &protocolError{
				kind:    kernel.ProtocolErrorKind_PROTOCOL_ERROR_KIND_RUN_NOT_HELD,
				message: "this worker does not hold the run where the activation goes on",
			}
		}
		return held, nil
	}
	if held != nil {
		held.drop()
	}

	workflow := w.Workflows[ref.GetWorkflowType()]
	if workflow == nil {
		return nil, &protocolError{message: fmt.Sprintf("this worker has no workflow %q", ref.GetWorkflowType())}
	}
	var started *kernel.RunStarted
	var at time.Time
	var replaying bool
	for _, resolution := range a.GetResolutions() {
		if started = resolution.GetStarted(); started != nil {
			at, replaying = resolution.GetAt().AsTime(), resolution.GetReplaying()
			break
		}
	}
	if started == nil {
		return nil, &protocolError{message: "the activation does not say how the run started"}
	}
	if started.GetStartedAt() != nil {
		at = started.GetStartedAt().AsTime()
	}
	seed := started.GetRandomSeed()
	if w.AnyScheme {
		seed = make([]byte, 32)
	} else if started.GetStepIds() != kernel.StepIdScheme_STEP_ID_SCHEME_KERNEL {
		return nil, &protocolError{
			kind:    kernel.ProtocolErrorKind_PROTOCOL_ERROR_KIND_UNSUPPORTED_VERSION,
			message: fmt.Sprintf("the run names its steps by %v, which this SDK cannot replay", started.GetStepIds()),
		}
	} else if len(seed) != 32 {
		return nil, &protocolError{message: fmt.Sprintf("the run's random seed is %d bytes, not 32", len(seed))}
	}

	r := &Run{
		runner:    w,
		ref:       ref,
		started:   started,
		random:    NewRandom(seed),
		startedAt: at,
		now:       at,
		state:     make(map[string][]byte),
		outcomes:  make(map[string]*outcome),
		waiting:   make(map[string][]*Call),
		named:     make(map[string]bool),
		events:    make(map[string][]*event),
		children:  make(map[string]string),
		answers:   make(map[string]bool),
		novel:     !replaying,
	}
	r.Start(func() {
		result, err := workflow(r, FirstPayload(started.GetInput()))
		if !r.ended {
			r.ended, r.result, r.failure = true, result, err
		}
	})
	return r, nil
}

func asProtocolError(err error) *protocolError {
	if refused, ok := err.(*protocolError); ok {
		return refused
	}
	return &protocolError{message: err.Error()}
}

func (w *Runner) take(id string) *Run {
	w.mu.Lock()
	defer w.mu.Unlock()
	r := w.held[id]
	delete(w.held, id)
	return r
}

func (w *Runner) keep(r *Run) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.held[r.ref.GetRunId()] = r
}

// Held is how many runs wait here.
func (w *Runner) Held() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.held)
}

// DropAll drops every run held.
func (w *Runner) DropAll() {
	w.mu.Lock()
	held := w.held
	w.held = make(map[string]*Run)
	w.mu.Unlock()
	for _, r := range held {
		r.drop()
	}
}
