// Package guide is the code of the README, which a test holds to it.
package guide

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	orcher "github.com/orcher-io/sdk-go"
)

type Order struct {
	ID    string `json:"id"`
	Email string `json:"email"`
}

var SendConfirmation = orcher.Task("send-confirmation",
	func(ctx orcher.TaskContext, order Order) (string, error) {
		return fmt.Sprintf("sent confirmation for %s to %s", order.ID, order.Email), nil
	}).Retry(3)

var ConfirmOrder = orcher.Workflow("confirm-order",
	func(ctx *orcher.WorkflowContext, order Order) (string, error) {
		return ctx.ExecuteTask(SendConfirmation, order).Get()
	})

func runWorker(ctx context.Context) error {
	worker, err := orcher.NewWorkerBuilder().
		ServerURL("http://localhost:50051").
		Namespace("default").
		TaskQueue("orders").
		Build(ctx)
	if err != nil {
		return err
	}
	return worker.Run(ctx) // until ctx ends
}

func confirm(ctx context.Context) (string, error) {
	client, err := orcher.NewClient(ctx, orcher.ClientConfig{ServerURL: "http://localhost:50051"})
	if err != nil {
		return "", err
	}
	handle, err := client.StartWorkflow(ctx, ConfirmOrder, Order{ID: "order-1", Email: "ada@example.com"},
		orcher.StartWorkflowOptions{TaskQueue: "orders"})
	if err != nil {
		return "", err
	}
	return handle.Result(ctx) // a string, as ConfirmOrder returns
}

var PriceItem = orcher.Task("price-item",
	func(ctx orcher.TaskContext, item string) (int, error) { return len(item), nil })

var PriceOrder = orcher.Workflow("price-order",
	func(ctx *orcher.WorkflowContext, items []string) (int, error) {
		var prices []*orcher.TaskCall[int]
		for _, item := range items {
			prices = append(prices, ctx.ExecuteTask(PriceItem, item))
		}
		total := 0
		for _, price := range prices {
			cents, err := price.Get()
			if err != nil {
				return 0, err
			}
			total += cents
		}
		return total, nil
	})

var SendTrialEnded = orcher.Task("send-trial-ended",
	func(ctx orcher.TaskContext, email string) (bool, error) { return true, nil })

var Trial = orcher.Workflow("trial",
	func(ctx *orcher.WorkflowContext, email string) (bool, error) {
		if err := ctx.Sleep(14 * 24 * time.Hour); err != nil {
			return false, err
		}
		return ctx.ExecuteTask(SendTrialEnded, email).Get()
	})

var Approval = orcher.Workflow("approval",
	func(ctx *orcher.WorkflowContext, requestID string) (string, error) {
		approved, arrived, err := ctx.WaitForEventWithTimeout[bool]("approved", 72*time.Hour)
		switch {
		case err != nil:
			return "", err
		case !arrived:
			return requestID + " expired", nil
		case approved:
			return requestID + " approved", nil
		default:
			return requestID + " rejected", nil
		}
	})

func approve(ctx context.Context, client *orcher.Client) error {
	return client.GetWorkflowHandle(Approval, "approval-42").SendEvent(ctx, "approved", true)
}

var PrintLabel = orcher.Workflow("print-label",
	func(ctx *orcher.WorkflowContext, orderID string) (string, error) { return "label-" + orderID, nil })

var ShipOrder = orcher.Workflow("ship-order",
	func(ctx *orcher.WorkflowContext, orderID string) (string, error) {
		label, err := ctx.ExecuteChildWorkflow(PrintLabel, orderID).Get()
		if err != nil {
			return "", err
		}
		return orderID + " shipped with " + label, nil
	})

var Charge = orcher.Task("charge",
	func(ctx orcher.TaskContext, orderID string) (string, error) {
		return "", orcher.NewApplicationError("CardDeclined", "card declined for "+orderID)
	}).RetryPolicy(orcher.RetryPolicy{MaxAttempts: 5, NonRetryableErrorTypes: []string{"CardDeclined"}})

var GetStatus = orcher.Query("get-status",
	func(ctx *orcher.WorkflowContext, _ struct{}) (string, error) {
		status, _, err := ctx.GetState[string]("status")
		return status, err
	})

var ChangeAddress = orcher.Update("change-address",
	func(ctx *orcher.WorkflowContext, address string) (bool, error) {
		if address == "" {
			return false, errors.New("an address is needed")
		}
		return true, ctx.SetState("address", address)
	})

func ask(ctx context.Context, client *orcher.Client) error {
	handle := client.GetWorkflowHandle(ShipOrder, "order-1")
	status, err := handle.Query(ctx, GetStatus, struct{}{})
	if err != nil {
		return err
	}
	slog.Info("the order", "status", status)
	_, err = handle.Update(ctx, ChangeAddress, "1 New Street")
	return err
}

type Trip struct{ Hotel, Flight string }

var BookHotel = orcher.Task("book-hotel",
	func(ctx orcher.TaskContext, hotel string) (string, error) { return "hotel-" + hotel, nil })

var CancelHotel = orcher.Task("cancel-hotel",
	func(ctx orcher.TaskContext, hotel string) (bool, error) { return true, nil })

var BookFlight = orcher.Task("book-flight",
	func(ctx orcher.TaskContext, flight string) (string, error) { return "flight-" + flight, nil })

var BookTrip = orcher.Workflow("book-trip",
	func(ctx *orcher.WorkflowContext, trip Trip) (string, error) {
		var saga orcher.Saga
		hotel, err := saga.AddStep(ctx.ExecuteTask(BookHotel, trip.Hotel).Get).
			WithCompensation(func() (bool, error) { return ctx.ExecuteTask(CancelHotel, trip.Hotel).Get() }).
			Execute()
		if err != nil {
			return "", err
		}
		flight, err := saga.AddStep(ctx.ExecuteTask(BookFlight, trip.Flight).Get).Execute()
		if err != nil {
			return "", err // the hotel is cancelled by now
		}
		saga.Commit()
		return hotel + " and " + flight, nil
	})

type Payments struct{ APIKey string }

func (p *Payments) Refund(ctx orcher.TaskContext, chargeID string) (string, error) {
	return "refunded " + chargeID, nil
}

var Refund = orcher.TaskMethod("refund", (*Payments).Refund)

func givePayments(worker *orcher.Worker, key string) error {
	return worker.RegisterTaskInstance(&Payments{APIKey: key})
}

var Cart = orcher.Actor("Cart")

var AddItem = Cart.Operation("add_item",
	func(ctx orcher.ActorContext, item string) (int, error) {
		items, err := ctx.State().Update("items", func(items []string) []string { return append(items, item) })
		return len(items), err
	})

var CountItems = Cart.SharedOperation("count_items",
	func(ctx orcher.SharedActorContext, _ struct{}) (int, error) {
		items, _, err := ctx.State().Get[[]string]("items")
		return len(items), err
	})

func addTea(ctx context.Context, client *orcher.Client) (int, error) {
	return client.Actor(Cart, "user-42").Invoke(ctx, AddItem, "tea")
}

func createNamespace(ctx context.Context, client *orcher.Client) error {
	_, err := client.CreateNamespace(ctx, "orders", orcher.CreateNamespaceOptions{
		Description:   "Order workflows",
		RetentionDays: 30, // the default is the engine's own period
	})
	return err
}

func encrypted(ctx context.Context, key []byte) (*orcher.Client, *orcher.Worker, error) {
	encryption := &orcher.Encryption{Key: key, KeyID: "2026-12"}
	client, err := orcher.NewClient(ctx, orcher.ClientConfig{Encryption: encryption})
	if err != nil {
		return nil, nil, err
	}
	worker, err := orcher.NewWorkerBuilder().Encryption(encryption).TaskQueue("orders").Build(ctx)
	return client, worker, err
}

var Timing = orcher.Interceptor{
	Name: "timing",
	Task: func(ctx orcher.TaskContext, input any, next orcher.TaskNext) (any, error) {
		start := time.Now()
		result, err := next(ctx, input)
		ctx.Logger().Info("ran", "took", time.Since(start), "error", err)
		return result, err
	},
}

var Generate = orcher.Task[string, string]("ai.generate", nil)

type Models struct {
	APIKey  string
	Timeout time.Duration
}

func (m *Models) Name() string { return "ai" }

func (m *Models) Setup(setup *orcher.PluginSetup) error {
	setup.Task(Generate, m.generate).Timeout(m.Timeout)
	return nil
}

func (m *Models) generate(ctx orcher.TaskContext, prompt string) (string, error) {
	return "an answer to " + prompt, nil
}

func withModels(key string) *orcher.WorkerBuilder {
	return orcher.NewWorkerBuilder().
		TaskQueue("orders").
		Interceptor(orcher.NewLoggingInterceptor(orcher.LoggingOptions{})).
		Interceptor(Timing).
		Plugin(&Models{APIKey: key, Timeout: time.Minute})
}
