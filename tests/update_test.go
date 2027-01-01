package tests

import (
	"context"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/orcher-io/sdk-go"
)

// The updates are sent before a worker runs, so they still wait for an answer
// when the next one arrives.
func TestUpdatesUnderOneIDAreOneUpdate(t *testing.T) {
	server := os.Getenv("ORCHER_TEST_SERVER")
	if server == "" {
		t.Skip("ORCHER_TEST_SERVER is not set")
	}
	ctx, done := context.WithTimeout(t.Context(), time.Minute)
	defer done()
	client, err := orcher.NewClient(ctx, orcher.ClientConfig{ServerURL: server})
	if err != nil {
		t.Fatal(err)
	}
	queue := "go-" + unique()

	ask := func(ids ...string) func() []int {
		cart, err := client.StartWorkflow(ctx, engineCart, empty{}, orcher.StartWorkflowOptions{TaskQueue: queue})
		if err != nil {
			t.Fatal(err)
		}
		answers := make(chan int, len(ids))
		for _, id := range ids {
			go func() {
				n, err := cart.UpdateWithOptions(ctx, engineAdd, "tea", orcher.UpdateOptions{UpdateID: id})
				if err != nil {
					t.Errorf("the update %q: %v", id, err)
				}
				answers <- n
			}()
		}
		return func() []int {
			var got []int
			for range ids {
				got = append(got, <-answers)
			}
			slices.Sort(got)
			return got
		}
	}
	named := ask("tea-1", "tea-1", "tea-2")
	unnamed := ask("", "")
	time.Sleep(time.Second)

	worker, err := orcher.NewWorkerBuilder().ServerURL(server).TaskQueue(queue).Workflows(engineCart).Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	running, stop := context.WithCancel(ctx)
	ran := make(chan error, 1)
	go func() { ran <- worker.Run(running) }()
	defer func() {
		stop()
		if err := <-ran; err != nil {
			t.Errorf("the worker did not stop cleanly: %v", err)
		}
	}()

	// tea-1 is the first or the second item, and both its calls get the same
	// answer.
	if got := named(); !slices.Equal(got, []int{1, 1, 2}) && !slices.Equal(got, []int{1, 2, 2}) {
		t.Errorf("three calls under two IDs were answered %v", got)
	}
	if got := unnamed(); !slices.Equal(got, []int{1, 2}) {
		t.Errorf("two calls without an ID were answered %v", got)
	}
}
