package orchertest

import (
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"google.golang.org/protobuf/proto"

	orcher "github.com/orcher-io/sdk-go"
	"github.com/orcher-io/sdk-go/internal/bridge"
	"github.com/orcher-io/sdk-go/internal/core"
	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// replayNamespace is the namespace that recorded runs are replayed in. It only
// decides where a child starts, which is not compared.
const replayNamespace = "default"

// ReplayHistories runs workflow code against the histories of real runs, to
// find out before a deployment whether open runs can go on with the code.
//
// A worker that takes over an open run runs its workflow's code again from the
// start, and every step must be the one that the run's history has there. If
// it is not, the run waits until code that fits its history is deployed. Save
// the open runs with "orcher workflow export --out histories" and check them in
// a test:
//
//	func TestOpenRunsReplay(t *testing.T) {
//		report, err := orchertest.ReplayHistories("histories")
//		if err != nil {
//			t.Fatal(err)
//		}
//		report.AssertReplays(t)
//	}
//
// The histories are compared by the code that workers use. No task runs, and
// no engine is needed. Histories hold the inputs and results of their runs.
//
// It replays every workflow that the program defines, so the test's package
// must import the packages that define them. Given workflows, it uses those and
// no others, such as a new version that has the same name as the current one.
// A worker's interceptors and plugins do not run.
//
// dir has a folder for each workflow id, with one for each run in it, as the
// export and ORCHER_RECORD_ACTIVATIONS write them. The error is about reading
// dir. A run that does not replay is in the report.
func ReplayHistories(dir string, workflows ...orcher.AnyWorkflow) (*ReplayReport, error) {
	find := bridge.Workflow
	if len(workflows) > 0 {
		given := make(map[string]any, len(workflows))
		for _, w := range workflows {
			if !bridge.Runs(w) {
				return nil, fmt.Errorf("orchertest: workflow %q has no function here: another program runs it", w.Name())
			}
			if given[w.Name()] != nil {
				return nil, fmt.Errorf("orchertest: two of the workflows are named %q", w.Name())
			}
			given[w.Name()] = w
		}
		find = func(name string) any { return given[name] }
	}
	library, err := core.Shared()
	if err != nil {
		return nil, err
	}
	replayer := &replayer{library: library, find: find}

	report := &ReplayReport{}
	ids, err := folders(dir)
	if err != nil {
		return nil, fmt.Errorf("orchertest: reading recorded runs: %w", err)
	}
	for _, id := range ids {
		runs, err := folders(filepath.Join(dir, id))
		if err != nil {
			return nil, fmt.Errorf("orchertest: reading recorded runs: %w", err)
		}
		for _, run := range runs {
			replayed := ReplayedRun{WorkflowID: id, RunID: run}
			found, err := replayer.replay(filepath.Join(dir, id, run), &replayed)
			if err != nil {
				return nil, fmt.Errorf("orchertest: reading recorded runs: %w", err)
			}
			if found {
				report.Runs = append(report.Runs, replayed)
			}
		}
	}
	return report, nil
}

// folders is the names of the folders in dir, sorted.
func folders(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, entry := range entries {
		is := entry.IsDir()
		if entry.Type()&fs.ModeSymlink != 0 {
			info, err := os.Stat(filepath.Join(dir, entry.Name()))
			is = err == nil && info.IsDir()
		}
		if is {
			names = append(names, entry.Name())
		}
	}
	return names, nil
}

type replayer struct {
	library *core.API
	// find is the workflow of a name, or nil.
	find func(name string) any
}

// replay replays each activation recorded in dir. The first that does not
// replay decides the outcome. It returns false when there is none that a replay
// can start from.
func (p *replayer) replay(dir string, run *ReplayedRun) (bool, error) {
	files, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	found := false
	for _, file := range files {
		if !strings.HasSuffix(file.Name(), "-activation.pb") {
			continue
		}
		recorded, err := os.ReadFile(filepath.Join(dir, file.Name()))
		if err != nil {
			return false, err
		}
		whole, err := p.library.CarriesWholeJournal(recorded)
		if err != nil {
			run.fail(ReplayUnreadable, fmt.Sprintf("%s: %v", file.Name(), bridge.CoreFailure(err)))
			return true, nil
		}
		if !whole {
			continue
		}
		found = true
		if p.activation(recorded, run); run.Outcome != ReplayReplays {
			return true, nil
		}
	}
	return found, nil
}

func (p *replayer) activation(recorded []byte, run *ReplayedRun) {
	data, err := p.library.ResolveRecorded(recorded, replayNamespace)
	if err != nil {
		run.fail(ReplayUnreadable, bridge.CoreFailure(err).Error())
		return
	}
	var activation kernel.RunActivation
	if err := proto.Unmarshal(data, &activation); err != nil {
		run.fail(ReplayUnreadable, err.Error())
		return
	}
	run.WorkflowType = activation.GetRun().GetWorkflowType()
	workflow := p.find(run.WorkflowType)
	if workflow == nil {
		run.fail(ReplayNotRegistered)
		return
	}
	runner := bridge.Runner(workflow)
	runner.Log = slog.New(slog.DiscardHandler) // what the run logged then is not news
	defer runner.DropAll()
	answer := runner.Answer(&activation)
	if problem := answer.GetProtocolError(); problem != nil {
		run.fail(ReplayUnreadable, problem.GetMessage())
		return
	}
	result, err := proto.Marshal(answer)
	if err != nil {
		run.fail(ReplayUnreadable, err.Error())
		return
	}
	data, err = p.library.CheckRecorded(recorded, result)
	if err != nil {
		run.fail(ReplayUnreadable, bridge.CoreFailure(err).Error())
		return
	}
	var check host.ReplayCheck
	if err := proto.Unmarshal(data, &check); err != nil {
		run.fail(ReplayUnreadable, err.Error())
		return
	}
	if len(check.GetViolations()) > 0 {
		run.fail(ReplayDiverged)
		for _, violation := range check.GetViolations() {
			run.Problems = append(run.Problems, violation.GetDescription())
		}
	}
}

// ReplayReport is what replaying the runs in a folder found.
type ReplayReport struct {
	// Runs is every run that was replayed, sorted by workflow id and run id.
	Runs []ReplayedRun
}

// Failures is the runs that did not replay.
func (r *ReplayReport) Failures() []ReplayedRun {
	var failures []ReplayedRun
	for _, run := range r.Runs {
		if run.Outcome != ReplayReplays {
			failures = append(failures, run)
		}
	}
	return failures
}

// OK says whether every run replayed.
func (r *ReplayReport) OK() bool { return len(r.Failures()) == 0 }

// AssertReplays fails the test, and names every run that did not replay, unless
// all of them did. It also fails when there was no run, since a test that
// checked nothing would seem to pass. t is the test's *testing.T.
func (r *ReplayReport) AssertReplays(t interface {
	Helper()
	Fatal(args ...any)
}) {
	t.Helper()
	if len(r.Runs) == 0 {
		t.Fatal(`there are no recorded runs to replay: export some with "orcher workflow export"`)
	} else if !r.OK() {
		t.Fatal(r)
	}
}

// String says how many runs replayed, and why each of the others did not.
func (r *ReplayReport) String() string {
	failures := r.Failures()
	var b strings.Builder
	fmt.Fprintf(&b, "%d runs replayed, %d did not replay", len(r.Runs), len(failures))
	for _, run := range failures {
		b.WriteString("\n" + run.String())
	}
	return b.String()
}

// ReplayedRun is one run's replay.
type ReplayedRun struct {
	// WorkflowID and RunID are the names of the run's folders.
	WorkflowID, RunID string
	// WorkflowType is the name of its workflow, or "" if it could not be read.
	WorkflowType string
	Outcome      ReplayOutcome
	// Problems says why a run did not replay.
	Problems []string
}

func (r *ReplayedRun) fail(outcome ReplayOutcome, problems ...string) {
	r.Outcome, r.Problems = outcome, problems
}

// String is a line about the run, and one for each problem.
func (r ReplayedRun) String() string {
	line := fmt.Sprintf("%s/%s (%s)", r.WorkflowID, r.RunID, r.WorkflowType)
	switch r.Outcome {
	case ReplayReplays:
		return "ok    " + line
	case ReplayDiverged:
		line += ": the code no longer replays this run's history"
	case ReplayNotRegistered:
		line += ": no workflow of this name is defined, so this run could not go on"
	}
	return "FAIL  " + strings.Join(append([]string{line}, r.Problems...), "\n        ")
}

// ReplayOutcome is what replaying a run found.
type ReplayOutcome int

const (
	// ReplayReplays means that the code took the steps the history has.
	ReplayReplays ReplayOutcome = iota
	// ReplayDiverged means that it did not. A worker with this code would leave
	// the run waiting.
	ReplayDiverged
	// ReplayNotRegistered means that no workflow of the run's name is defined.
	ReplayNotRegistered
	// ReplayUnreadable means that the recording could not be read, or that the
	// code could not be run against it.
	ReplayUnreadable
)

func (o ReplayOutcome) String() string {
	switch o {
	case ReplayReplays:
		return "replays"
	case ReplayDiverged:
		return "diverged"
	case ReplayNotRegistered:
		return "not registered"
	case ReplayUnreadable:
		return "unreadable"
	}
	return fmt.Sprintf("ReplayOutcome(%d)", int(o))
}
