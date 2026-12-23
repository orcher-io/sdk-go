package main

import (
	"errors"
	"testing"

	"github.com/orcher-io/sdk-go/orchertest"
)

func TestProcessOrder(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	env.MockTask(ChargePayment).Returns(Payment{ChargeID: "ch_1"})
	env.MockTask(ReserveInventory).WithFn(func(orderID string) (string, error) { return "rsv_" + orderID, nil })

	output, err := env.ExecuteWorkflow(ProcessOrder, OrderInput{OrderID: "7", Amount: 5})
	if want := (OrderOutput{OrderID: "7", ChargeID: "ch_1", ReservationID: "rsv_7"}); output != want || err != nil {
		t.Errorf("got %+v, %v", output, err)
	}
}

func TestNothingIsReservedForAPaymentThatFails(t *testing.T) {
	env := orchertest.NewTestWorkflowEnvironment()
	env.MockTask(ChargePayment).FailsWith(errors.New("the provider is down"))

	if _, err := env.ExecuteWorkflow(ProcessOrder, OrderInput{OrderID: "7", Amount: 5}); err == nil {
		t.Error("the order went through")
	}
	if n := env.TaskCallCount(ChargePayment); n != 3 {
		t.Errorf("the payment was tried %d times", n)
	}
	if n := env.TaskCallCount(ReserveInventory); n != 0 {
		t.Errorf("it reserved %d times", n)
	}
}
