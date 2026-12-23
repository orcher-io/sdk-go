// Package orcher runs workflows that survive crashes, written as plain Go.
//
// A workflow is a function that calls tasks. The engine records each step it
// takes, so when the process running it stops, another goes on from there.
//
//	var SendConfirmation = orcher.Task("send-confirmation",
//		func(ctx orcher.TaskContext, order Order) (string, error) {
//			return mailer.Send(ctx, order.Email)
//		}).Retry(3)
//
//	var ConfirmOrder = orcher.Workflow("confirm-order",
//		func(ctx *orcher.WorkflowContext, order Order) (string, error) {
//			return ctx.ExecuteTask(SendConfirmation, order).Get()
//		})
//
// Definitions register themselves: a worker made with NewWorkerBuilder runs all
// that the program defines. A Client starts workflows and works with them, from
// the same program or another. Package orchertest tests them without an engine.
//
// The function of a workflow runs again from its start to rebuild its state, so
// it must do the same each time. What touches the outside world belongs in a
// task or in WorkflowContext.Execute, and time, random values and concurrency
// come from the context.
package orcher
