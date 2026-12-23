package orcher

import (
	"errors"

	"github.com/orcher-io/sdk-go/internal/runtime"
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
		value, err := runtime.Decode[A](args)
		if err != nil {
			return nil, runtime.Refuse(runtime.Named("the argument of "+what, name, err))
		}
		result, err := f(ctx, value)
		if err != nil {
			return nil, err
		}
		data, err := runtime.Encode(result)
		if err != nil {
			return nil, runtime.Named("the answer of "+what, name, err)
		}
		return data, nil
	}
}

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
	d := &handlerDefinition{name: name, site: runtime.CallSite(), run: newHandler("query", name, f)}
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
	d := &handlerDefinition{name: name, site: runtime.CallSite(), run: newHandler("update", name, f)}
	definitions.addHandler(&definitions.updates, d)
	return &UpdateDef[A, R]{d}
}

// Name is the name the update is asked by.
func (u *UpdateDef[A, R]) Name() string { return u.definition.name }

// RegisterQueryHandler answers the query in this run with f, which can read
// the workflow's own variables. It takes the place of the function the query
// was defined with.
func (c *WorkflowContext) RegisterQueryHandler[A, R any](query *QueryDef[A, R], f func(A) (R, error)) error {
	return register(c.run, c.run.HandleQueries, "query", query.definition.name, f)
}

// RegisterUpdateHandler handles the update in this run with f, which can read
// and change the workflow's own variables. It takes the place of the function
// the update was defined with.
func (c *WorkflowContext) RegisterUpdateHandler[A, R any](update *UpdateDef[A, R], f func(A) (R, error)) error {
	return register(c.run, c.run.HandleUpdates, "update", update.definition.name, f)
}

func register[A, R any](r *runtime.Run, handle func(string, runtime.Handler), what, name string, f func(A) (R, error)) error {
	if err := r.Usable(); err != nil {
		return err
	}
	if f == nil {
		return runtime.Named(what, name, errors.New("its handler is nil"))
	}
	h := newHandler(what, name, func(_ *WorkflowContext, args A) (R, error) { return f(args) })
	handle(name, func(_ *runtime.Run, args []byte) ([]byte, error) { return h(nil, args) })
	return nil
}
