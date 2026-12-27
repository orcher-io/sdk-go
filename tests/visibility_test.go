package tests

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	orcher "github.com/orcher-io/sdk-go"
)

var engineIdles = orcher.Workflow("engine-idles", func(ctx *orcher.WorkflowContext, _ empty) (string, error) {
	if err := ctx.Sleep(300 * time.Millisecond); err != nil {
		return "", err
	}
	return ctx.WaitForEvent[string]("go")
})

func TestLookingAtWorkflowsOnAnEngine(t *testing.T) {
	server := engineServer(t)
	queue := "go-" + unique()
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	runWorker(t, ctx, orcher.NewWorkerBuilder().ServerURL(server).TaskQueue(queue).Workflows(engineIdles))
	client, err := orcher.NewClient(ctx, orcher.ClientConfig{ServerURL: server})
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	var last *orcher.WorkflowHandle[string]
	for range 3 {
		last, err = client.StartWorkflow(ctx, engineIdles, empty{}, orcher.StartWorkflowOptions{TaskQueue: queue})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, last.WorkflowID())
	}

	var d *orcher.WorkflowDescription
	for d == nil || d.StartTime.IsZero() { // it is, until a worker has it
		if d, err = last.Describe(ctx); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if d.WorkflowID != last.WorkflowID() || d.RunID != last.RunID() || d.WorkflowType != "engine-idles" || d.TaskQueue != queue ||
		d.Status != orcher.StatusRunning || time.Since(d.StartTime).Abs() > time.Minute || !d.CloseTime.IsZero() {
		t.Errorf("it is described as %+v", d)
	}

	// Two of a page, then the last.
	var listed []string
	options := orcher.ListWorkflowsOptions{TaskQueue: queue, WorkflowType: "engine-idles", Statuses: []orcher.WorkflowStatus{orcher.StatusRunning}, Order: orcher.StartTimeDescending, PageSize: 2}
	for range 5 {
		page, err := client.ListWorkflows(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		for _, w := range page.Workflows {
			listed = append(listed, w.WorkflowID)
		}
		if options.PageToken = page.NextPageToken; len(options.PageToken) == 0 {
			break
		}
	}
	slices.Reverse(ids)
	if !slices.Equal(listed, ids) {
		t.Errorf("listed %q of %q", listed, ids)
	}

	if err := last.SendEvent(ctx, "go", "went"); err != nil {
		t.Fatal(err)
	}
	if got, err := last.Result(ctx); got != "went" || err != nil {
		t.Fatalf("got %q, %v", got, err)
	}
	run, err := last.Reset(ctx, 2, "to try again")
	if err != nil || run == "" || run == last.RunID() {
		t.Fatalf("reset to %q, %v", run, err)
	}
	if status, err := client.GetWorkflowHandle(engineIdles, last.WorkflowID()).ForRun(last.RunID()).Status(ctx); status != orcher.StatusReset || err != nil {
		t.Errorf("the run that was reset is %v, %v", status, err)
	}
	again := client.GetWorkflowHandle(engineIdles, last.WorkflowID()).ForRun(run)
	if err := again.SendEvent(ctx, "go", "went again"); err != nil {
		t.Fatal(err)
	}
	if got, err := again.Result(ctx); err != nil || got == "" {
		t.Errorf("after the reset: %q, %v", got, err)
	}
	if _, err := client.SearchWorkflows(ctx, `workflow_type = "engine-idles"`, orcher.SearchWorkflowsOptions{PageSize: 1}); err != nil {
		t.Errorf("a search: %v", err)
	}
	missing := client.GetWorkflowHandle(engineIdles, "missing-"+queue)
	_, err = missing.Describe(ctx)
	if failed, ok := errors.AsType[*orcher.WorkflowError](err); !ok || failed.Code != orcher.CodeWorkflowNotFound {
		t.Errorf("a workflow that does not exist: %v", err)
	}
}
