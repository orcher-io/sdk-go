package runtime_test

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	orcher "github.com/orcher-io/sdk-go"
	"github.com/orcher-io/sdk-go/internal/bridge"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	engine "github.com/orcher-io/sdk-go/internal/runtime"
	"github.com/orcher-io/sdk-go/internal/runtime/runtimetest"
)

// runtimeVariable makes the test binary a runtime for orcher-verify.
const runtimeVariable = "ORCHER_VERIFY_RUNTIME"

func TestMain(m *testing.M) {
	if os.Getenv(runtimeVariable) != "" {
		if err := serveRecordedRuns(os.Stdin, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// TestRecordedRuns replays runs recorded from the Rust SDK's contract suite
// with orcher-verify, which judges each answer with sdk-core's own checks.
// ORCHER_VERIFY is the path of orcher-verify.
func TestRecordedRuns(t *testing.T) {
	verify := os.Getenv("ORCHER_VERIFY")
	if verify == "" {
		t.Skip("ORCHER_VERIFY is not set")
	}
	command := exec.Command(verify, "vectors", "--sdk", "rust", "--timeout", "10", "--runtime", os.Args[0])
	command.Env = append(os.Environ(), runtimeVariable+"=1")
	report, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, report)
	}
	if passed := strings.Count(string(report), "ok    rust/"); passed != 23 {
		t.Errorf("%d activations were replayed, not 23", passed)
	}
}

// serveRecordedRuns answers framed activations from in on out, as
// orcher-verify's README describes.
func serveRecordedRuns(in io.Reader, out io.Writer) error {
	runner := newRunner(recordedWorkflows()...)
	runner.Log = slog.New(slog.NewTextHandler(os.Stderr, nil))
	runner.AnyScheme = true
	runner.StepID = func(kind engine.StepKind, sequence uint64, name string) string {
		return fmt.Sprintf("%s_%d", name, sequence) // the Rust SDK's before sdk-core named steps
	}
	runner.ChildID = func(r *engine.Run, sequence uint64) string {
		return fmt.Sprintf("%s-child-%d", r.Ref().GetWorkflowId(), sequence)
	}
	reader := bufio.NewReader(in)
	for {
		var length [4]byte
		if _, err := io.ReadFull(reader, length[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		data := make([]byte, binary.BigEndian.Uint32(length[:]))
		if _, err := io.ReadFull(reader, data); err != nil {
			return err
		}
		var activation kernel.RunActivation
		if err := proto.Unmarshal(data, &activation); err != nil {
			return err
		}
		answer, err := proto.Marshal(runner.Answer(&activation))
		if err != nil {
			return err
		}
		if _, err := out.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(answer))), answer...)); err != nil {
			return err
		}
	}
}

type (
	empty   struct{}
	valueIn struct {
		Value string `json:"value"`
	}
	echoedOut struct {
		Echoed string `json:"echoed"`
	}
	sleptOut struct {
		Slept bool `json:"slept"`
	}
	childIn struct {
		N int `json:"n"`
	}
	childOut struct {
		ChildSaw int `json:"child_saw"`
		Doubled  int `json:"doubled"`
	}
	childFailedOut struct {
		ChildFailed bool `json:"child_failed"`
	}
	twoOut struct {
		First  int `json:"first"`
		Second int `json:"second"`
	}
	keyedIn struct {
		Key string `json:"key"`
	}
	eventOut struct {
		Received any  `json:"received"` // first, as it was recorded
		TimedOut bool `json:"timed_out"`
	}
	compensatedOut struct {
		Compensated int `json:"compensated"`
	}
	caughtOut struct {
		Caught   bool   `json:"caught"`
		TaskType string `json:"task_type"`
		Attempts int    `json:"attempts"`
	}
)

// recordedWorkflows are the contract suite's workflows that the recorded runs
// need, as the Rust SDK's catalog writes them.
func recordedWorkflows() []orcher.AnyWorkflow {
	echo := orcher.Task("echo_task", func(_ orcher.TaskContext, in valueIn) (echoedOut, error) { return echoedOut{in.Value}, nil })
	fail := orcher.Task("always_fail_retried", func(orcher.TaskContext, empty) (empty, error) {
		return empty{}, errors.New("intentional contract failure (retried)")
	}).Retry(3)
	reserve := orcher.Task("cancel_reserve", func(orcher.TaskContext, empty) (string, error) { return "reserved", nil }).Retry(1)
	release := orcher.Task("cancel_release", func(orcher.TaskContext, empty) (string, error) { return "released", nil }).Retry(1)
	child := orcher.Workflow[childIn, childOut]("contract_child", nil)
	failing := orcher.Workflow[empty, empty]("failing_child", nil)
	return []orcher.AnyWorkflow{
		orcher.Workflow("parent_starts_child", func(ctx *orcher.WorkflowContext, in childIn) (childOut, error) {
			return ctx.ExecuteChildWorkflow(child, in).Get()
		}),
		orcher.Workflow("parent_catches_child_failure", func(ctx *orcher.WorkflowContext, _ empty) (childFailedOut, error) {
			_, err := ctx.ExecuteChildWorkflow(failing, empty{}).Get()
			if _, failed := errors.AsType[*orcher.ChildWorkflowFailedError](err); failed {
				return childFailedOut{true}, nil
			}
			return childFailedOut{}, err
		}),
		orcher.Workflow("parent_two_children_parallel", func(ctx *orcher.WorkflowContext, _ empty) (twoOut, error) {
			a, err := ctx.StartChildWorkflow(child, childIn{10}).Get()
			if err != nil {
				return twoOut{}, err
			}
			b, err := ctx.StartChildWorkflow(child, childIn{20}).Get()
			if err != nil {
				return twoOut{}, err
			}
			first, err := a.Result()
			if err != nil {
				return twoOut{}, err
			}
			second, err := b.Result()
			return twoOut{first.Doubled, second.Doubled}, err
		}),
		orcher.Workflow("wait_for_event_timeout", func(ctx *orcher.WorkflowContext, _ keyedIn) (eventOut, error) {
			value, arrived, err := ctx.WaitForEventWithTimeout[any]("contract_event", 2*time.Second)
			return eventOut{value, !arrived}, err
		}),
		orcher.Workflow("task_input_roundtrip", func(ctx *orcher.WorkflowContext, in valueIn) (echoedOut, error) {
			return ctx.ExecuteTask(echo, in).Get()
		}),
		orcher.Workflow("sleep_once", func(ctx *orcher.WorkflowContext, _ empty) (sleptOut, error) {
			err := ctx.Sleep(time.Second)
			return sleptOut{err == nil}, err
		}),
		orcher.Workflow("task_retries_exhausted", func(ctx *orcher.WorkflowContext, _ empty) (caughtOut, error) {
			_, err := ctx.ExecuteTask(fail, empty{}).Get()
			if failed, ok := errors.AsType[*orcher.TaskFailedError](err); ok {
				return caughtOut{true, failed.TaskType, failed.Attempts}, nil
			}
			return caughtOut{}, err
		}),
		orcher.Workflow("cancel_saga", func(ctx *orcher.WorkflowContext, _ empty) (compensatedOut, error) {
			_, err := ctx.ExecuteTask(reserve, empty{}).Get()
			if err != nil {
				return compensatedOut{}, err
			}
			if err := ctx.Sleep(10 * time.Minute); !errors.Is(err, orcher.ErrWorkflowCanceled) {
				return compensatedOut{}, errors.New("the cancellation never arrived")
			}
			_, err = ctx.ExecuteTask(release, empty{}).Get()
			return compensatedOut{1}, err
		}),
	}
}

// newRunner is a runner of these workflows, as a worker makes it.
func newRunner(workflows ...orcher.AnyWorkflow) *engine.Runner {
	given := make([]any, len(workflows))
	for i, w := range workflows {
		given[i] = w
	}
	runner := bridge.Runner(given...)
	runner.Log = slog.New(slog.DiscardHandler)
	return runner
}

func newHistory(t *testing.T, workflow orcher.AnyWorkflow, input string) *runtimetest.History {
	return runtimetest.New(t, newRunner(workflow), workflow.Name(), input)
}
