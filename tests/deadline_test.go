package tests

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	orcher "github.com/orcher-io/sdk-go"
)

// The library's clock and the context's race most when the machine is busy.
func TestADeadlineIsTheContextsOnAnEngine(t *testing.T) {
	client, err := orcher.NewClient(t.Context(), orcher.ClientConfig{ServerURL: engineServer(t)})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := client.StartWorkflow(t.Context(), engineConfirm, order{}, orcher.StartWorkflowOptions{TaskQueue: "nobody-" + unique()})
	if err != nil {
		t.Fatal(err)
	}
	var all sync.WaitGroup
	for i := range 400 {
		all.Go(func() {
			ctx, done := context.WithTimeout(t.Context(), 100*time.Millisecond+time.Duration(i)*2503*time.Microsecond)
			defer done()
			if _, err := handle.Result(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("waiting past the deadline: %v", err)
			}
		})
	}
	all.Wait()
	if err := handle.Terminate(t.Context(), "the test is over"); err != nil {
		t.Error(err)
	}
}
