// Quickstart is the smallest whole program: two tasks and a workflow, with a
// worker and a client in one process. In production they are usually apart.
//
//	go run ./examples/quickstart
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	orcher "github.com/orcher-io/sdk-go"
)

// ChargeRequest is what ChargePayment is asked to do. An input or a result is
// any value that encoding/json handles.
type ChargeRequest struct {
	Amount   float64 `json:"amount"`
	Currency string  `json:"currency"`
}

// Payment is a charge that was made.
type Payment struct {
	ChargeID string `json:"charge_id"`
	Status   string `json:"status"`
}

// ChargePayment runs at most three times. A real one would call a payment
// provider.
var ChargePayment = orcher.Task("charge_payment",
	func(_ orcher.TaskContext, request ChargeRequest) (Payment, error) {
		fmt.Printf("  charge_payment: %.2f %s\n", request.Amount, request.Currency)
		return Payment{ChargeID: "ch_12345", Status: "succeeded"}, nil
	}).Retry(3)

// ReserveInventory takes an order's id.
var ReserveInventory = orcher.Task("reserve_inventory",
	func(_ orcher.TaskContext, orderID string) (string, error) {
		fmt.Println("  reserve_inventory:", orderID)
		return "rsv_" + orderID, nil
	})

// OrderInput is the order to process.
type OrderInput struct {
	OrderID string  `json:"order_id"`
	Amount  float64 `json:"amount"`
}

// OrderOutput is a processed order.
type OrderOutput struct {
	OrderID       string `json:"order_id"`
	ChargeID      string `json:"charge_id"`
	ReservationID string `json:"reservation_id"`
}

// ProcessOrder calls both tasks. The engine records each result, so if the
// worker stops half way another one goes on from there and charges nothing
// twice.
var ProcessOrder = orcher.Workflow("process_order",
	func(ctx *orcher.WorkflowContext, order OrderInput) (OrderOutput, error) {
		payment, err := ctx.ExecuteTask(ChargePayment, ChargeRequest{Amount: order.Amount, Currency: "USD"}).Get()
		if err != nil {
			return OrderOutput{}, err
		}
		reservation, err := ctx.ExecuteTask(ReserveInventory, order.OrderID).Get()
		if err != nil {
			return OrderOutput{}, err
		}
		return OrderOutput{OrderID: order.OrderID, ChargeID: payment.ChargeID, ReservationID: reservation}, nil
	})

func main() {
	if err := run(context.Background(), os.Getenv("ORCHER_SERVER_URL")); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, serverURL string) error {
	const namespace, queue = "examples", "quickstart"

	// It runs every workflow and task defined above: they register themselves.
	builder := orcher.NewWorkerBuilder().Namespace(namespace).TaskQueue(queue)
	if serverURL != "" {
		builder.ServerURL(serverURL)
	}
	worker, err := builder.Build(ctx)
	if err != nil {
		return err
	}
	working, stop := context.WithCancel(ctx)
	defer stop()
	stopped := make(chan error, 1)
	go func() {
		// A worker that could not start ends the wait for the result below.
		defer stop()
		stopped <- worker.Run(working)
	}()

	client, err := orcher.NewClient(ctx, orcher.ClientConfig{ServerURL: serverURL, Namespace: namespace})
	if err != nil {
		return err
	}
	handle, err := client.StartWorkflow(working, ProcessOrder, OrderInput{OrderID: "order-1", Amount: 99.99},
		orcher.StartWorkflowOptions{TaskQueue: queue})
	if err != nil {
		return err
	}
	fmt.Println("started", handle.WorkflowID())
	output, err := handle.Result(working)
	stop()
	if failed := <-stopped; failed != nil {
		return failed
	}
	if err != nil {
		return err
	}
	fmt.Printf("done: %+v\n", output)
	return nil
}
