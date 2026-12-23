package orcher

import (
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// stuckAfter is how long workflow code may run without waiting. Code past it
// is taken to be blocked on something that Orcher does not know about.
const stuckAfter = 10 * time.Second

// workflowRunner runs workflow activations.
type workflowRunner struct {
	workflows map[string]*workflowDefinition
	// queryHandlers and updateHandlers answer those of every workflow.
	queryHandlers, updateHandlers map[string]*handlerDefinition
	log                           *slog.Logger
	within                        []around[*WorkflowContext]
	// pluginTasks is the tasks that plugins gave the worker, by name, whose
	// options take the place of those of their definitions.
	pluginTasks map[string]*taskDefinition
	// checkpoint hands over an activation's progress; nil keeps it.
	checkpoint func(*kernel.RunActivationResult)
	stuckAfter time.Duration
	// observe is shown each run once its code has gone as far as it can.
	observe func(*run)
	// stepID names steps. It is sdk-core's rule except in the test that
	// replays runs recorded before that rule existed.
	stepID func(kind stepKind, sequence uint64, name string) string
	// childID is the workflow id of a child the code does not name, by the
	// same rule.
	childID func(r *run, sequence uint64) string
	// anyScheme runs those recorded runs, which have no lineage or seed.
	anyScheme bool

	mu sync.Mutex
	// held is the runs whose code waits here between activations, by run id.
	held map[string]*run
}

func newWorkflowRunner(workflows []*workflowDefinition, log *slog.Logger) *workflowRunner {
	w := &workflowRunner{
		workflows:  make(map[string]*workflowDefinition, len(workflows)),
		log:        log,
		stuckAfter: stuckAfter,
		stepID:     kernelStepID,
		childID:    kernelChildID,
		held:       make(map[string]*run),
	}
	for _, d := range workflows {
		w.workflows[d.name] = d
	}
	return w
}

// handlers has the runner answer the queries and updates given, for every
// workflow.
func (w *workflowRunner) handlers(queries, updates []*handlerDefinition) *workflowRunner {
	w.queryHandlers = make(map[string]*handlerDefinition, len(queries))
	for _, d := range queries {
		w.queryHandlers[d.name] = d
	}
	w.updateHandlers = make(map[string]*handlerDefinition, len(updates))
	for _, d := range updates {
		w.updateHandlers[d.name] = d
	}
	return w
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

// answer runs an activation.
func (w *workflowRunner) answer(a *kernel.RunActivation) *kernel.RunActivationResult {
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
				r.fail(&panicked{what: "workflow", value: "it called runtime.Goexit"})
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
			r.ref.GetWorkflowType(), w.stuckAfter)
		w.log.Error(message, "workflow_id", r.ref.GetWorkflowId(), "run_id", r.ref.GetRunId())
		return (&protocolError{message: message}).answer(a)
	}

	// The engine records an update where it gets the answer, which is not
	// where the code has got to: a run that answers one is replayed next.
	replayNext := len(r.updates) > 0
	result := r.answer(a)
	if w.observe != nil {
		w.observe(r)
	}
	if a.GetHold() && !r.ended && !replayNext {
		w.keep(r)
	} else {
		r.drop()
	}
	return result
}

// watch waits for the code to give up its turn, or to have had it too long.
func (w *workflowRunner) watch(r *run, done <-chan struct{}) (stuck bool) {
	timer := time.NewTimer(w.stuckAfter)
	defer timer.Stop()
	for {
		select {
		case <-done:
			return false
		case <-timer.C:
		}
		left := w.stuckAfter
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
func (w *workflowRunner) runFor(a *kernel.RunActivation) (*run, error) {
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

	d := w.workflows[ref.GetWorkflowType()]
	if d == nil {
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
	if w.anyScheme {
		seed = make([]byte, 32)
	} else if started.GetStepIds() != kernel.StepIdScheme_STEP_ID_SCHEME_KERNEL {
		return nil, &protocolError{
			kind:    kernel.ProtocolErrorKind_PROTOCOL_ERROR_KIND_UNSUPPORTED_VERSION,
			message: fmt.Sprintf("the run names its steps by %v, which this SDK cannot replay", started.GetStepIds()),
		}
	} else if len(seed) != 32 {
		return nil, &protocolError{message: fmt.Sprintf("the run's random seed is %d bytes, not 32", len(seed))}
	}

	r := &run{
		runner:   w,
		ref:      ref,
		started:  started,
		random:   newRandom(seed),
		now:      at,
		state:    make(map[string][]byte),
		outcomes: make(map[string]*outcome),
		waiting:  make(map[string][]*call),
		named:    make(map[string]bool),
		events:   make(map[string][]*event),
		children: make(map[string]string),
		answers:  make(map[string]bool),
		novel:    !replaying,
	}
	ctx := &WorkflowContext{r}
	r.start(func() {
		result, err := d.run(ctx, firstPayload(started.GetInput()), w.within)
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

func (w *workflowRunner) take(id string) *run {
	w.mu.Lock()
	defer w.mu.Unlock()
	r := w.held[id]
	delete(w.held, id)
	return r
}

func (w *workflowRunner) keep(r *run) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.held[r.ref.GetRunId()] = r
}

// dropAll drops every run held.
func (w *workflowRunner) dropAll() {
	w.mu.Lock()
	held := w.held
	w.held = make(map[string]*run)
	w.mu.Unlock()
	for _, r := range held {
		r.drop()
	}
}

// stack is the running goroutine's stack, for a log.
func stack() string { return string(debug.Stack()) }
