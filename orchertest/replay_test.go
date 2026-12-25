package orchertest_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	orcher "github.com/orcher-io/sdk-go"
	"github.com/orcher-io/sdk-go/orchertest"
)

type shipment struct {
	Order string `json:"order"`
}

var (
	pack = orcher.Task[shipment, string]("replay-pack", nil)
	ship = orcher.Task[shipment, string]("replay-ship", nil)
	bill = orcher.Task[shipment, string]("replay-bill", nil)
)

// shipping is the workflow whose runs are in testdata/histories, as "orcher
// workflow export" saved them from an engine; the folders were given names
// after. "waiting" waits for its event and "sleeping" for the timer after it.
// "done" has ended.
func shipping(ctx *orcher.WorkflowContext, order shipment) (string, error) {
	packed, err := ctx.ExecuteTask(pack, order).Get()
	if err != nil {
		return "", err
	}
	courier, err := ctx.WaitForEvent[string]("courier")
	if err != nil {
		return "", err
	}
	if err := ctx.Sleep(time.Duration(len(courier)) * time.Hour); err != nil {
		return "", err
	}
	shipped, err := ctx.ExecuteTask(ship, order).Get()
	return packed + ", " + shipped, err
}

// failing notes how a test would have failed.
type failing struct{ message string }

func (f *failing) Helper()           {}
func (f *failing) Fatal(args ...any) { f.message = fmt.Sprint(args...) }

const histories = "testdata/histories"

func replay(t *testing.T, dir string, workflows ...orcher.AnyWorkflow) *orchertest.ReplayReport {
	t.Helper()
	report, err := orchertest.ReplayHistories(dir, workflows...)
	if err != nil {
		t.Fatal(err)
	}
	return report
}

func outcomes(report *orchertest.ReplayReport) string {
	var all []string
	for _, run := range report.Runs {
		all = append(all, fmt.Sprintf("%s %v", run.WorkflowID, run.Outcome))
	}
	return strings.Join(all, ", ")
}

func TestReplayHistories(t *testing.T) {
	report := replay(t, histories, orcher.Workflow("replay-shipping", shipping))
	report.AssertReplays(t)
	if got := outcomes(report); got != "done replays, sleeping replays, waiting replays" {
		t.Error(got)
	}
	if got := report.String(); got != "3 runs replayed, 0 did not replay" {
		t.Error(got)
	}
	for _, run := range report.Runs {
		if run.WorkflowType != "replay-shipping" || run.RunID == "" || len(run.Problems) > 0 {
			t.Errorf("%+v", run)
		}
	}
}

func TestReplayHistoriesFindsAChangedStep(t *testing.T) {
	changes := map[string]struct {
		code func(*orcher.WorkflowContext, shipment) (string, error)
		want string
	}{
		"a task before the first one": {func(ctx *orcher.WorkflowContext, order shipment) (string, error) {
			if _, err := ctx.ExecuteTask(bill, order).Get(); err != nil {
				return "", err
			}
			return shipping(ctx, order)
		}, "done diverged, sleeping diverged, waiting diverged"},
		"a timer that is gone, where only some runs have got": {func(ctx *orcher.WorkflowContext, order shipment) (string, error) {
			packed, err := ctx.ExecuteTask(pack, order).Get()
			if err != nil {
				return "", err
			}
			shipped, err := ctx.ExecuteTask(ship, order).Get()
			return packed + ", " + shipped, err
		}, "done diverged, sleeping diverged, waiting replays"},
		"a change that is patched": {func(ctx *orcher.WorkflowContext, order shipment) (string, error) {
			if ctx.Patched("billing") {
				if _, err := ctx.ExecuteTask(bill, order).Get(); err != nil {
					return "", err
				}
			}
			return shipping(ctx, order)
		}, "done replays, sleeping replays, waiting replays"},
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			report := replay(t, histories, orcher.Workflow("replay-shipping", change.code))
			if got := outcomes(report); got != change.want {
				t.Errorf("got  %s\nwant %s\n%v", got, change.want, report)
			}
			failures := report.Failures()
			if report.OK() != (len(failures) == 0) {
				t.Errorf("OK is %v with %d failures", report.OK(), len(failures))
			}
			var test failing
			report.AssertReplays(&test)
			if (test.message == "") != report.OK() {
				t.Errorf("the test failed with %q", test.message)
			}
			for _, run := range failures {
				if len(run.Problems) == 0 || !strings.Contains(test.message, run.WorkflowID+"/"+run.RunID) || !strings.Contains(test.message, run.Problems[0]) {
					t.Errorf("the failure does not explain %+v:\n%s", run, test.message)
				}
			}
		})
	}
}

func TestReplayHistoriesOfWorkflowsNotGiven(t *testing.T) {
	other := orcher.Workflow("replay-other", shipping)
	if got := outcomes(replay(t, histories, other)); got != "done not registered, sleeping not registered, waiting not registered" {
		t.Error(got)
	}
	elsewhere := orcher.Workflow[shipment, string]("replay-shipping", nil)
	if _, err := orchertest.ReplayHistories(histories, elsewhere); err == nil || !strings.Contains(err.Error(), "another program runs it") {
		t.Errorf("a workflow without a function: %v", err)
	}
	if _, err := orchertest.ReplayHistories(histories, other, other); err == nil || !strings.Contains(err.Error(), "two of the workflows") {
		t.Errorf("a workflow given twice: %v", err)
	}
}

func TestReplayHistoriesThatAreNotThere(t *testing.T) {
	if _, err := orchertest.ReplayHistories(filepath.Join(t.TempDir(), "none")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a folder that is not there: %v", err)
	}
	report := replay(t, t.TempDir())
	var test failing
	if report.AssertReplays(&test); !strings.Contains(test.message, "no recorded runs") {
		t.Errorf("no runs: %q", test.message)
	}

	dir := t.TempDir()
	run := filepath.Join(dir, "order-1", "run-1")
	if err := os.MkdirAll(run, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(run, "0-activation.pb"), []byte{0xff, 0xff}, 0o644); err != nil {
		t.Fatal(err)
	}
	report = replay(t, dir)
	if got := outcomes(report); got != "order-1 unreadable" || !slices.ContainsFunc(report.Runs[0].Problems, func(p string) bool { return strings.HasPrefix(p, "0-activation.pb: ") }) {
		t.Errorf("%s: %v", got, report)
	}
}
