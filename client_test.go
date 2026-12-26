package orcher

import (
	"strings"
	"testing"

	"github.com/orcher-io/sdk-go/internal/proto/client"
)

func TestEveryStatusHasTheEnginesName(t *testing.T) {
	for number, name := range client.WorkflowStatus_name {
		want := strings.TrimPrefix(name, "WORKFLOW_STATUS_")
		if got := WorkflowStatus(number).String(); got != want {
			t.Errorf("status %d is %q, not %q", number, got, want)
		}
	}
	if StatusUnknown != WorkflowStatus(client.WorkflowStatus_WORKFLOW_STATUS_UNKNOWN) {
		t.Errorf("StatusUnknown is %d", StatusUnknown)
	}
}
