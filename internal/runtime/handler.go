package runtime

import (
	"errors"
	"fmt"
	"time"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// Handler answers a query or an update of a run.
type Handler func(r *Run, args []byte) ([]byte, error)

// refused is the error of an update that was not applied.
type refused struct{ error }

// Refuse is err as the reason not to apply an update.
func Refuse(err error) error { return &refused{err} }

func (e *refused) Unwrap() error { return e.error }

// handle runs the handler of what was asked of the run.
func (r *Run) handle(what, name string, registered, defined map[string]Handler, args []byte) ([]byte, error) {
	f := registered[name]
	if f == nil {
		f = defined[name]
	}
	if f == nil {
		return nil, Refuse(fmt.Errorf("workflow %q has no handler for the %s %q", r.ref.GetWorkflowType(), what, name))
	}
	var data []byte
	err := error(&Panicked{What: what, Value: "it called runtime.Goexit"})
	done := make(chan struct{})
	r.busySince.Store(time.Now().UnixNano())
	defer r.busySince.Store(0)
	// A goroutine of its own, which is all that ends with it.
	go func() {
		defer close(done)
		defer func() {
			if p := recover(); p != nil {
				err = &Panicked{What: what, Value: p}
				r.runner.Log.Error("a workflow's handler panicked",
					"workflow", r.ref.GetWorkflowType(), "workflow_id", r.ref.GetWorkflowId(),
					what, name, "panic", p, "stack", stack())
			}
		}()
		r.current = &coroutine{goroutine: goroutineID(), handler: what}
		data, err = f(r, args)
	}()
	<-done
	r.current = nil
	return data, err
}

// update applies an update.
func (r *Run) update(update *kernel.UpdateArrived) ([]byte, error) {
	return r.handle("update", update.GetName(), r.updateHandlers, r.runner.Updates, FirstPayload(update.GetArgs()))
}

// answerAsked answers the queries and updates asked in this activation, once
// the code has gone as far as it can. Those of a run that failed go
// unanswered, as in the other SDKs.
func (r *Run) answerAsked(queries []*kernel.QueryAsked) {
	asked := r.asked
	r.asked = nil
	var restart *Restart
	if r.failure != nil && !errors.As(r.failure, &restart) && !errors.Is(r.failure, ErrCanceled) {
		return
	}
	for _, query := range queries {
		answer := &kernel.QueryAnswer{QueryId: query.GetQueryId()}
		data, err := r.handle("query", query.GetName(), r.queryHandlers, r.runner.Queries, FirstPayload(query.GetArgs()))
		if err != nil {
			answer.Answer = &kernel.QueryAnswer_Failure{Failure: r.runner.Failure(err)}
		} else {
			answer.Answer = &kernel.QueryAnswer_Value{Value: Payload(data)}
		}
		r.queries = append(r.queries, answer)
	}
	for _, update := range asked {
		answer := &kernel.UpdateAnswer{UpdateId: update.GetUpdateId()}
		data, err := r.update(update)
		var rejected *refused
		switch {
		case errors.As(err, &rejected):
			answer.Answer = &kernel.UpdateAnswer_Rejected{Rejected: r.runner.Failure(err)}
		case err != nil:
			answer.Answer = &kernel.UpdateAnswer_Failed{Failed: r.runner.Failure(err)}
		default:
			answer.Answer = &kernel.UpdateAnswer_Value{Value: Payload(data)}
		}
		r.updates = append(r.updates, answer)
	}
}
