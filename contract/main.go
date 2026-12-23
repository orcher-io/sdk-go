// Contract checks the SDK against a running engine with the scenarios that every
// Orcher SDK shares. It serves the catalog with a worker, has sdk-core's
// orcher-verify run the scenarios against it, and runs itself those that need
// workers of its own. See README.md.
package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"time"

	orcher "github.com/orcher-io/sdk-go"
)

//go:embed harness-scenarios.json
var harnessScenarios []byte

type scenario struct {
	ID       string `json:"id"`
	Kind     string `json:"kind"`
	Workflow string `json:"workflow"`
	Expect   struct {
		Result   object `json:"result"`
		Observed object `json:"observed"`
	} `json:"expect"`
}

type harness struct {
	serverURL, namespace, queue string
	resultTimeout               time.Duration
	client                      *orcher.Client
}

func main() {
	h := &harness{}
	flag.StringVar(&h.serverURL, "server-url", orDefault(os.Getenv("ORCHER_SERVER_URL"), "http://localhost:50051"), "the engine")
	// Not "default": there, a child created in the wrong namespace could land
	// in the right one by luck.
	flag.StringVar(&h.namespace, "namespace", orDefault(os.Getenv("ORCHER_NAMESPACE"), "contract"), "the namespace")
	flag.StringVar(&h.queue, "task-queue", "contract", "the worker's task queue")
	flag.DurationVar(&h.resultTimeout, "result-timeout", 30*time.Second, "how long to wait for a result")
	verify := flag.String("verify", orDefault(os.Getenv("ORCHER_VERIFY"), "orcher-verify"), "the orcher-verify program")
	workerOnly := flag.Bool("worker-only", false, "serve the task queue and run no scenario")
	flag.Parse()

	ctx := context.Background()
	if *workerOnly {
		fatal(h.serve(ctx, h.queue, h.builder()))
		return
	}
	failed, err := h.run(ctx, *verify)
	fatal(err)
	if failed {
		os.Exit(1)
	}
}

func fatal(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
}

func orDefault(value, byDefault string) string {
	if value == "" {
		return byDefault
	}
	return value
}

func (h *harness) builder() *orcher.WorkerBuilder {
	return orcher.NewWorkerBuilder().ServerURL(h.serverURL).Namespace(h.namespace).APIKey(os.Getenv("ORCHER_API_KEY")).
		Logger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))
}

func (h *harness) serve(ctx context.Context, queue string, builder *orcher.WorkerBuilder) error {
	worker, err := builder.TaskQueue(queue).Build(ctx)
	if err != nil {
		return err
	}
	return worker.Run(ctx)
}

// start serves queue until the function it returns is called.
func (h *harness) start(ctx context.Context, queue string, builder *orcher.WorkerBuilder) (stop func() error) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- h.serve(ctx, queue, builder) }()
	return func() error {
		cancel()
		return <-done
	}
}

func (h *harness) run(ctx context.Context, verify string) (failed bool, err error) {
	stop := h.start(ctx, h.queue, h.builder())
	time.Sleep(2 * time.Second) // for it to register

	fmt.Println("orcher-verify: the shared contract scenarios")
	judge := exec.CommandContext(ctx, verify, "scenarios", "--server-url", h.serverURL, "--namespace", h.namespace,
		"--task-queue", h.queue, "--sdk", "go", "--result-timeout", fmt.Sprint(int(h.resultTimeout.Seconds())))
	judge.Stdout, judge.Stderr = os.Stdout, os.Stderr
	if err := judge.Run(); err != nil {
		if _, ran := errors.AsType[*exec.ExitError](err); !ran {
			return true, fmt.Errorf("cannot run orcher-verify: %w", err)
		}
		failed = true
	}
	if err := stop(); err != nil {
		return true, fmt.Errorf("the worker: %w", err)
	}

	h.client, err = orcher.NewClient(ctx, orcher.ClientConfig{ServerURL: h.serverURL, Namespace: h.namespace, APIKey: os.Getenv("ORCHER_API_KEY")})
	if err != nil {
		return true, err
	}
	var own struct{ Scenarios []scenario }
	if err := json.Unmarshal(harnessScenarios, &own); err != nil {
		return true, err
	}
	fmt.Printf("\nthis harness: the %d scenarios that need its own workers\n", len(own.Scenarios))
	for _, s := range own.Scenarios {
		var err error
		switch s.Kind {
		case "cancel_queued_task":
			err = h.cancelQueuedTask(ctx, s)
		case "worker_crash":
			err = h.workerCrash(ctx, s)
		default:
			err = fmt.Errorf("this harness does not know the kind %q", s.Kind)
		}
		if err != nil {
			fmt.Printf("  FAIL  %s: %v\n", s.ID, err)
			failed = true
		} else {
			fmt.Printf("  PASS  %s\n", s.ID)
		}
	}
	return failed, nil
}

// within calls check until it says yes, returns an error, or the time a result
// may take is over.
func (h *harness) within(what string, check func() (bool, error)) error {
	for deadline := time.Now().Add(h.resultTimeout); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if done, err := check(); done || err != nil {
			return err
		}
	}
	return errors.New(what)
}

func matches(what string, want, got object) error {
	for key, value := range want {
		if !reflect.DeepEqual(got[key], value) {
			return fmt.Errorf("%s has %q as %v, not %v", what, key, got[key], value)
		}
	}
	return nil
}

// cancelQueuedTask cancels a workflow that waits for a task no worker could
// start yet, and then starts a worker that could.
func (h *harness) cancelQueuedTask(ctx context.Context, s scenario) error {
	key := fmt.Sprintf("conf-%d", time.Now().UnixNano())
	queue := "contract-queued-" + key
	// It runs the workflow and no tasks.
	stop := h.start(ctx, queue, h.builder().Workflows(cancelQueuedTask))
	defer stop()
	handle, err := h.client.StartWorkflow(ctx, cancelQueuedTask, keyed{key}, orcher.StartWorkflowOptions{TaskQueue: queue})
	if err != nil {
		return err
	}
	if err := h.within("the workflow never waited", func() (bool, error) { return seen.counted(parked, key) > 0, nil }); err != nil {
		return err
	}
	// A task scheduled after the request is cleanup, which may run.
	if err := h.within("the engine never recorded the task", func() (bool, error) {
		description, err := handle.Describe(ctx)
		return err == nil && description.PendingTasks > 0, err
	}); err != nil {
		return err
	}
	if err := handle.Cancel(ctx); err != nil {
		return err
	}
	defer h.start(ctx, queue, h.builder().Workflows(cancelQueuedTask).Tasks(cancelQueued, cancelQueuedCleanup))()
	if err := h.within("the workflow was never cancelled", func() (bool, error) {
		status, err := handle.Status(ctx)
		if err == nil && status != orcher.StatusRunning && status != orcher.StatusCancelled {
			err = fmt.Errorf("the workflow is %v, not cancelled", status)
		}
		return status == orcher.StatusCancelled, err
	}); err != nil {
		return err
	}
	time.Sleep(time.Second) // for a task that was missed to be seen running
	return matches("the worker", s.Expect.Observed, object{
		"queued_task_ran":  seen.counted("queued task", key) > 0,
		"queued_task_wait": fmt.Sprint(append(seen.added("wait", key), "")[0]),
		"cleanup_ran":      seen.counted("cleanup", key) > 0,
	})
}

// spawn starts this program as a worker for queue.
func (h *harness) spawn(queue string, doomed bool) (*exec.Cmd, error) {
	program, err := os.Executable()
	if err != nil {
		return nil, err
	}
	worker := exec.Command(filepath.Clean(program), "-worker-only", "-server-url", h.serverURL, "-namespace", h.namespace, "-task-queue", queue)
	worker.Stderr = os.Stderr
	worker.Env = append(os.Environ(), doomedVariable+"=")
	if doomed {
		worker.Env = append(os.Environ(), doomedVariable+"=1")
	}
	return worker, worker.Start()
}

// workerCrash has a task take its worker's process down, and then starts
// another.
func (h *harness) workerCrash(ctx context.Context, s scenario) error {
	workflow := map[string]*orcher.WorkflowDef[none, object]{
		crashMidTask.Name():        crashMidTask,
		taskTimeoutTerminal.Name(): taskTimeoutTerminal,
	}[s.Workflow]
	if workflow == nil {
		return fmt.Errorf("this harness does not know the workflow %q", s.Workflow)
	}
	queue := fmt.Sprintf("contract-crash-%d", time.Now().UnixNano())
	doomed, err := h.spawn(queue, true)
	if err != nil {
		return err
	}
	handle, err := h.client.StartWorkflow(ctx, workflow, none{}, orcher.StartWorkflowOptions{TaskQueue: queue})
	if err != nil {
		return errors.Join(err, doomed.Process.Kill(), doomed.Wait())
	}
	timer := time.AfterFunc(h.resultTimeout, func() { _ = doomed.Process.Kill() })
	_ = doomed.Wait() // its exit code says how
	timer.Stop()
	if code := doomed.ProcessState.ExitCode(); code != doomedExit {
		return fmt.Errorf("the task did not take its worker down: it ended with %v", doomed.ProcessState)
	}

	survivor, err := h.spawn(queue, false)
	if err != nil {
		return err
	}
	defer func() {
		_ = survivor.Process.Kill()
		_ = survivor.Wait()
	}()
	// An engine at its defaults takes a minute and a half to notice.
	limited, stop := context.WithTimeout(ctx, h.resultTimeout+2*time.Minute)
	defer stop()
	result, err := handle.Result(limited)
	if err != nil {
		return fmt.Errorf("it did not get over its worker's death: %w", err)
	}
	return matches("the result", s.Expect.Result, result)
}
