package orchertest_test

import (
	"errors"
	"testing"

	"github.com/orcher-io/sdk-go"
	"github.com/orcher-io/sdk-go/orchertest"
)

func TestAWorkflowIDIsUsedAgainOnlyWhenAllowed(t *testing.T) {
	approval := orcher.Workflow("approval", func(ctx *orcher.WorkflowContext, _ none) (bool, error) {
		return ctx.WaitForEvent[bool]("approved")
	})
	const unset orcher.WorkflowIDReusePolicy = 0
	for _, test := range []struct {
		name   string
		end    func(*testing.T, *orchertest.TestWorkflowHandle[bool])
		allows map[orcher.WorkflowIDReusePolicy]bool
	}{
		{"running", func(*testing.T, *orchertest.TestWorkflowHandle[bool]) {}, map[orcher.WorkflowIDReusePolicy]bool{
			orcher.TerminateIfRunning: true}},
		{"completed", func(t *testing.T, run *orchertest.TestWorkflowHandle[bool]) {
			if err := run.SendEvent("approved", true); err != nil {
				t.Fatal(err)
			}
		}, map[orcher.WorkflowIDReusePolicy]bool{
			orcher.AllowDuplicate: true, orcher.TerminateIfRunning: true}},
		{"terminated", func(_ *testing.T, run *orchertest.TestWorkflowHandle[bool]) { run.Terminate("enough") }, map[orcher.WorkflowIDReusePolicy]bool{
			orcher.AllowDuplicate: true, orcher.AllowDuplicateFailedOnly: true, orcher.TerminateIfRunning: true}},
	} {
		for _, policy := range []orcher.WorkflowIDReusePolicy{unset, orcher.AllowDuplicate, orcher.AllowDuplicateFailedOnly, orcher.RejectDuplicate, orcher.TerminateIfRunning} {
			env := orchertest.NewTestWorkflowEnvironment()
			first, err := env.StartWorkflow(approval, none{}, orcher.StartWorkflowOptions{WorkflowID: "order-7"})
			if err != nil {
				t.Fatal(err)
			}
			test.end(t, first)
			second, err := env.StartWorkflow(approval, none{}, orcher.StartWorkflowOptions{WorkflowID: "order-7", WorkflowIDReusePolicy: policy})
			if !test.allows[policy] {
				if taken, ok := errors.AsType[*orcher.WorkflowError](err); !ok || taken.Code != orcher.CodeWorkflowAlreadyExists || taken.RunID == "" {
					t.Errorf("%s, policy %d: %v", test.name, policy, err)
				}
				continue
			}
			if err != nil {
				t.Errorf("%s, policy %d: %v", test.name, policy, err)
				continue
			}
			if err := second.SendEvent("approved", true); err != nil {
				t.Error(err)
			}
			if approved, err := second.Result(); !approved || err != nil {
				t.Errorf("%s, policy %d: the second run: %v, %v", test.name, policy, approved, err)
			}
		}
	}
}
