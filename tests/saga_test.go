package tests

import (
	"errors"
	"fmt"
	"slices"
	"testing"

	orcher "github.com/orcher-io/sdk-go"
)

func TestASagaUndoesWhatWasDone(t *testing.T) {
	var undone []string
	undo := func(name string, err error) func() (int, error) {
		return func() (int, error) {
			undone = append(undone, name)
			return 0, err
		}
	}
	does := func(err error) func() (string, error) { return func() (string, error) { return "done", err } }
	broken := errors.New("broken")

	var saga orcher.Saga
	if got, err := saga.AddStep(does(nil)).WithCompensation(undo("a", nil)).Execute(); got != "done" || err != nil {
		t.Fatalf("got %q, %v", got, err)
	}
	if _, err := saga.AddStep(does(nil)).Execute(); err != nil {
		t.Fatal(err)
	}
	saga.AddCompensation("", undo("c", nil))
	if got, err := saga.AddStep(does(broken)).WithCompensation(undo("d", nil)).Execute(); got != "" || err != broken {
		t.Errorf("a step that fails: %q, %v", got, err)
	}
	if !slices.Equal(undone, []string{"c", "a"}) || !saga.IsCompleted() {
		t.Errorf("it undid %q", undone)
	}
	if n, err := saga.Compensate(); n != 0 || err != nil || len(undone) != 2 {
		t.Errorf("compensating again ran %d, %v", n, err)
	}

	undone = nil
	saga = orcher.Saga{}
	saga.AddCompensation("first", undo("first", nil))
	saga.AddCompensation("", undo("second", orcher.ErrWorkflowCanceled))
	saga.AddCompensation("third", undo("third", errors.New("declined")))
	_, err := saga.AddStep(does(broken)).Execute()
	failed, ok := errors.AsType[*orcher.SagaCompensationError](err)
	if !ok || !slices.Equal(failed.Failed, []string{"third", "step_2"}) || failed.StepFailure != broken || len(undone) != 3 {
		t.Fatalf("got %v after undoing %q", err, undone)
	}
	if want := `orcher: saga: 2 compensations failed, the first of them "third": declined; they ran because a step failed: broken`; err.Error() != want {
		t.Errorf("it says %s", err)
	}
	if errors.Is(err, broken) || errors.Is(err, orcher.ErrWorkflowCanceled) {
		t.Error("a saga left half undone passes for one of its errors")
	}

	saga = orcher.Saga{}
	saga.AddCompensation("never", undo("never", nil))
	saga.Commit()
	if n, err := saga.Compensate(); n != 0 || err != nil || slices.Contains(undone, "never") {
		t.Errorf("a committed saga ran %s", fmt.Sprint(n, err))
	}
}
