package orcher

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

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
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
	// It fails while any recorded run does; which must pass is below.
	report, _ := command.CombinedOutput()
	passed := make(map[string]int)
	for line := range strings.Lines(string(report)) {
		fields := strings.Fields(line)
		if len(fields) != 3 || fields[0] != "ok" && fields[0] != "FAIL" {
			continue
		}
		if fields[0] == "ok" {
			passed[fields[2]]++
		}
	}
	for workflow, activations := range map[string]int{
		"task_input_roundtrip":   2,
		"sleep_once":             2,
		"task_retries_exhausted": 2,
		"cancel_saga":            4,
	} {
		if passed[workflow] != activations {
			t.Errorf("%s: %d of %d activations pass", workflow, passed[workflow], activations)
		}
	}
	if t.Failed() {
		t.Logf("%s", report)
	}
}

// serveRecordedRuns answers framed activations from in on out, as
// orcher-verify's README describes.
func serveRecordedRuns(in io.Reader, out io.Writer) error {
	runner := newWorkflowRunner(recordedWorkflows(), slog.New(slog.NewTextHandler(os.Stderr, nil)))
	runner.anyScheme = true
	runner.stepID = func(kind stepKind, sequence uint64, name string) string {
		return fmt.Sprintf("%s_%d", name, sequence) // the Rust SDK's before sdk-core named steps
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
		answer, err := proto.Marshal(runner.answer(&activation))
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
func recordedWorkflows() []*workflowDefinition {
	echo := Task("echo_task", func(_ TaskContext, in valueIn) (echoedOut, error) { return echoedOut{in.Value}, nil })
	fail := Task("always_fail_retried", func(TaskContext, empty) (empty, error) {
		return empty{}, errors.New("intentional contract failure (retried)")
	}).Retry(3)
	reserve := Task("cancel_reserve", func(TaskContext, empty) (string, error) { return "reserved", nil }).Retry(1)
	release := Task("cancel_release", func(TaskContext, empty) (string, error) { return "released", nil }).Retry(1)
	return []*workflowDefinition{
		Workflow("task_input_roundtrip", func(ctx *WorkflowContext, in valueIn) (echoedOut, error) {
			return ctx.ExecuteTask(echo, in).Get()
		}).definition,
		Workflow("sleep_once", func(ctx *WorkflowContext, _ empty) (sleptOut, error) {
			err := ctx.Sleep(time.Second)
			return sleptOut{err == nil}, err
		}).definition,
		Workflow("task_retries_exhausted", func(ctx *WorkflowContext, _ empty) (caughtOut, error) {
			_, err := ctx.ExecuteTask(fail, empty{}).Get()
			if failed, ok := errors.AsType[*TaskFailedError](err); ok {
				return caughtOut{true, failed.TaskType, failed.Attempts}, nil
			}
			return caughtOut{}, err
		}).definition,
		Workflow("cancel_saga", func(ctx *WorkflowContext, _ empty) (compensatedOut, error) {
			_, err := ctx.ExecuteTask(reserve, empty{}).Get()
			if err != nil {
				return compensatedOut{}, err
			}
			if err := ctx.Sleep(10 * time.Minute); !errors.Is(err, ErrWorkflowCanceled) {
				return compensatedOut{}, errors.New("the cancellation never arrived")
			}
			_, err = ctx.ExecuteTask(release, empty{}).Get()
			return compensatedOut{1}, err
		}).definition,
	}
}
