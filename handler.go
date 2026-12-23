package orcher

import (
	"errors"
	"fmt"
	"time"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// handler answers a query or an update of a run.
type handler func(ctx *WorkflowContext, args []byte) ([]byte, error)

// handlerDefinition is a query or an update without its types.
type handlerDefinition struct {
	name string
	site string
	// run is nil when the definition was given no function: the workflows
	// that answer it register one.
	run handler
}

func newHandler[A, R any](what, name string, f func(*WorkflowContext, A) (R, error)) handler {
	if f == nil {
		return nil
	}
	return func(ctx *WorkflowContext, args []byte) ([]byte, error) {
		value, err := decode[A](args)
		if err != nil {
			return nil, &refused{named("the argument of "+what, name, err)}
		}
		result, err := f(ctx, value)
		if err != nil {
			return nil, err
		}
		data, err := encode(result)
		if err != nil {
			return nil, named("the answer of "+what, name, err)
		}
		return data, nil
	}
}

// refused is the error of an update that was not applied.
type refused struct{ error }

func (e *refused) Unwrap() error { return e.error }

// QueryDef is a query taking an A and answered with an R.
type QueryDef[A, R any] struct{ definition *handlerDefinition }

// Query defines a query, a question a client asks a running workflow with
// WorkflowHandle.Query, and registers it. It is answered from the workflow's
// state:
//
//	var GetStatus = orcher.Query("get-status",
//		func(ctx *orcher.WorkflowContext, _ struct{}) (string, error) {
//			status, _, err := ctx.GetState[string]("status")
//			return status, err
//		})
//
// The function changes nothing, and cannot run steps or wait. With a nil
// function the query is answered by the workflows that give it one, with
// WorkflowContext.RegisterQueryHandler.
func Query[A, R any](name string, f func(*WorkflowContext, A) (R, error)) *QueryDef[A, R] {
	d := &handlerDefinition{name: name, site: callSite(), run: newHandler("query", name, f)}
	definitions.addHandler(&definitions.queries, d)
	return &QueryDef[A, R]{d}
}

// Name is the name the query is asked by.
func (q *QueryDef[A, R]) Name() string { return q.definition.name }

// UpdateDef is an update taking an A and returning an R.
type UpdateDef[A, R any] struct{ definition *handlerDefinition }

// Update defines an update, a change a client asks of a running workflow with
// WorkflowHandle.Update, and registers it:
//
//	var ChangeAddress = orcher.Update("change-address",
//		func(ctx *orcher.WorkflowContext, address Address) (bool, error) {
//			return true, ctx.SetState("address", address)
//		})
//
// The function runs again on every replay, where the update first came, so
// what it does to the workflow's state lasts. It only reads and changes that
// state, and cannot run steps or wait. With a nil function the update is
// handled by the workflows that give it one, with
// WorkflowContext.RegisterUpdateHandler.
func Update[A, R any](name string, f func(*WorkflowContext, A) (R, error)) *UpdateDef[A, R] {
	d := &handlerDefinition{name: name, site: callSite(), run: newHandler("update", name, f)}
	definitions.addHandler(&definitions.updates, d)
	return &UpdateDef[A, R]{d}
}

// Name is the name the update is asked by.
func (u *UpdateDef[A, R]) Name() string { return u.definition.name }

// RegisterQueryHandler answers the query in this run with f, which can read
// the workflow's own variables. It takes the place of the function the query
// was defined with.
func (c *WorkflowContext) RegisterQueryHandler[A, R any](query *QueryDef[A, R], f func(A) (R, error)) error {
	return register(c.run, &c.run.queryHandlers, "query", query.definition.name, f)
}

// RegisterUpdateHandler handles the update in this run with f, which can read
// and change the workflow's own variables. It takes the place of the function
// the update was defined with.
func (c *WorkflowContext) RegisterUpdateHandler[A, R any](update *UpdateDef[A, R], f func(A) (R, error)) error {
	return register(c.run, &c.run.updateHandlers, "update", update.definition.name, f)
}

func register[A, R any](r *run, handlers *map[string]handler, what, name string, f func(A) (R, error)) error {
	if err := r.usable(); err != nil {
		return err
	}
	if f == nil {
		return named(what, name, errors.New("its handler is nil"))
	}
	if *handlers == nil {
		*handlers = make(map[string]handler)
	}
	(*handlers)[name] = newHandler(what, name, func(_ *WorkflowContext, args A) (R, error) { return f(args) })
	return nil
}

// handle runs the handler of what was asked of the run.
func (r *run) handle(what, name string, registered map[string]handler, defined map[string]*handlerDefinition, args []byte) ([]byte, error) {
	f := registered[name]
	if d := defined[name]; f == nil && d != nil {
		f = d.run
	}
	if f == nil {
		return nil, &refused{fmt.Errorf("workflow %q has no handler for the %s %q", r.ref.GetWorkflowType(), what, name)}
	}
	var data []byte
	err := error(&panicked{what: what, value: "it called runtime.Goexit"})
	done := make(chan struct{})
	r.busySince.Store(time.Now().UnixNano())
	defer r.busySince.Store(0)
	// A goroutine of its own, which is all that ends with it.
	go func() {
		defer close(done)
		defer func() {
			if p := recover(); p != nil {
				err = &panicked{what: what, value: p}
				r.runner.log.Error("a workflow's handler panicked",
					"workflow", r.ref.GetWorkflowType(), "workflow_id", r.ref.GetWorkflowId(),
					what, name, "panic", p, "stack", stack())
			}
		}()
		r.current = &coroutine{goroutine: goroutineID(), handler: what}
		data, err = f(&WorkflowContext{r}, args)
	}()
	<-done
	r.current = nil
	return data, err
}

// update applies an update.
func (r *run) update(update *kernel.UpdateArrived) ([]byte, error) {
	return r.handle("update", update.GetName(), r.updateHandlers, r.runner.updateHandlers, firstPayload(update.GetArgs()))
}

// answerAsked answers the queries and updates asked in this activation, once
// the code has gone as far as it can. Those of a run that failed go
// unanswered, as in the other SDKs.
func (r *run) answerAsked(queries []*kernel.QueryAsked) {
	asked := r.asked
	r.asked = nil
	var restart *RestartFreshCall
	if r.failure != nil && !errors.As(r.failure, &restart) && !errors.Is(r.failure, ErrWorkflowCanceled) {
		return
	}
	for _, query := range queries {
		answer := &kernel.QueryAnswer{QueryId: query.GetQueryId()}
		data, err := r.handle("query", query.GetName(), r.queryHandlers, r.runner.queryHandlers, firstPayload(query.GetArgs()))
		if err != nil {
			answer.Answer = &kernel.QueryAnswer_Failure{Failure: failureOf(err)}
		} else {
			answer.Answer = &kernel.QueryAnswer_Value{Value: payloadOf(data)}
		}
		r.queries = append(r.queries, answer)
	}
	for _, update := range asked {
		answer := &kernel.UpdateAnswer{UpdateId: update.GetUpdateId()}
		data, err := r.update(update)
		var rejected *refused
		switch {
		case errors.As(err, &rejected):
			answer.Answer = &kernel.UpdateAnswer_Rejected{Rejected: failureOf(err)}
		case err != nil:
			answer.Answer = &kernel.UpdateAnswer_Failed{Failed: failureOf(err)}
		default:
			answer.Answer = &kernel.UpdateAnswer_Value{Value: payloadOf(data)}
		}
		r.updates = append(r.updates, answer)
	}
}
