package orcher

import (
	"testing"

	"github.com/orcher-io/sdk-go/internal/proto/client"
)

func TestFailedUpdatesAndOperationsHaveTheirOwnErrors(t *testing.T) {
	from := func(code client.ErrorCode) error {
		return clientFailure(&client.ClientError{Code: code, Message: "too late", ErrorType: "Shipped"}, "order-7")
	}
	update := func(code client.ErrorCode) error { return updateFailure(from(code), "order-7", "change-address") }
	operation := func(code client.ErrorCode) error { return operationFailure(from(code), "Cart", "user-42", "add") }

	rejected, ok := update(client.ErrorCode_ERROR_CODE_UPDATE_REJECTED).(*UpdateFailedError)
	if !ok || *rejected != (UpdateFailedError{"order-7", "change-address", "too late", "Shipped", true}) {
		t.Errorf("a refused update: %#v", rejected)
	}
	failed, ok := update(client.ErrorCode_ERROR_CODE_UPDATE_FAILED).(*UpdateFailedError)
	if !ok || *failed != (UpdateFailedError{"order-7", "change-address", "too late", "Shipped", false}) {
		t.Errorf("a failed update: %#v", failed)
	}
	broken, ok := operation(client.ErrorCode_ERROR_CODE_ACTOR_OPERATION_FAILED).(*ActorOperationFailedError)
	if !ok || *broken != (ActorOperationFailedError{"Cart", "user-42", "add", "too late", "Shipped"}) {
		t.Errorf("a failed operation: %#v", broken)
	}

	for what, err := range map[string]error{
		"an operation that timed out": operation(client.ErrorCode_ERROR_CODE_WORKFLOW_TIMEOUT),
		"an engine that is away":      update(client.ErrorCode_ERROR_CODE_UNAVAILABLE),
	} {
		if _, ok := err.(*ClientError); !ok {
			t.Errorf("%s: %#v", what, err)
		}
	}
	if _, ok := update(client.ErrorCode_ERROR_CODE_WORKFLOW_NOT_FOUND).(*WorkflowError); !ok {
		t.Error("an update of a workflow that does not exist is not a WorkflowError")
	}
	if updateFailure(nil, "", "") != nil || operationFailure(nil, "", "", "") != nil {
		t.Error("no failure is a failure")
	}
}
