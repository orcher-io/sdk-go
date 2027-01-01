package tests

import (
	"context"
	"errors"
	"testing"
	"time"

	orcher "github.com/orcher-io/sdk-go"
)

var (
	measuredTask = orcher.Task("measured-task", func(ctx orcher.TaskContext, _ empty) (int, error) {
		if !ctx.IsRetry() {
			return 0, errors.New("the first attempt fails")
		}
		return 1, nil
	})
	measured = orcher.Workflow("measured", func(ctx *orcher.WorkflowContext, _ empty) (int, error) {
		return ctx.ExecuteTask(measuredTask, empty{}).RetryPolicy(orcher.RetryPolicy{MaxAttempts: 2, InitialInterval: 10 * time.Millisecond}).Get()
	})
)

func TestWireMetricsOnAnEngine(t *testing.T) {
	server := engineServer(t)
	for name, transport := range map[string]orcher.Transport{"poll": orcher.TransportPoll, "stream": orcher.TransportStream} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			queue := unique()
			worker, err := orcher.NewWorkerBuilder().ServerURL(server).TaskQueue(queue).Transport(transport).
				Workflows(measured).Tasks(measuredTask).Build(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if got := worker.WireMetrics(); got != nil {
				t.Errorf("before the worker runs: got %+v, want nil", got)
			}
			ran := make(chan error, 1)
			go func() { ran <- worker.Run(ctx) }()
			client, err := orcher.NewClient(ctx, orcher.ClientConfig{ServerURL: server})
			if err != nil {
				t.Fatal(err)
			}
			check(t, ctx, client, measured, empty{}, orcher.StartWorkflowOptions{TaskQueue: queue}, 1)

			running := worker.WireMetrics()
			if running == nil || running.Work.Tasks != 2 || running.Work.Activations == 0 {
				t.Errorf("as it runs: got %+v, want 2 tasks and an activation", running)
			}
			if err := worker.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-ran; err != nil {
				t.Fatal(err)
			}

			last := worker.WireMetrics()
			if work := last.Work; work.Tasks != 2 || work.TaskReports != 2 || work.TaskFailures != 1 || work.WorkflowReports != work.Activations {
				t.Errorf("stopped: got %+v, want 2 tasks, 1 of them failed, and an answer to every activation", work)
			}
			var calls uint64
			for path, method := range last.Methods {
				if method.Calls < running.Methods[path].Calls {
					t.Errorf("%s went from %d calls to %d", path, running.Methods[path].Calls, method.Calls)
				}
				if len(method.LatencyBuckets) != len(last.LatencyBounds)+1 {
					t.Errorf("%s has %d buckets for %d bounds", path, len(method.LatencyBuckets), len(last.LatencyBounds))
				}
				calls += method.Calls
			}
			if calls == 0 {
				t.Error("no call to the engine was measured")
			}
			t.Logf("%+v", *last)
		})
	}
}
