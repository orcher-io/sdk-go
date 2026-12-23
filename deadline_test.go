package orcher

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"
)

// The library's clock and the context's race most when the machine is busy.
func TestADeadlineIsTheContextsOnAnEngine(t *testing.T) {
	server := os.Getenv("ORCHER_TEST_SERVER")
	if server == "" {
		t.Skip("ORCHER_TEST_SERVER is not set")
	}
	client, err := NewClient(t.Context(), ClientConfig{ServerURL: server})
	if err != nil {
		t.Fatal(err)
	}
	handle, err := client.StartWorkflow(t.Context(), engineConfirm, order{}, StartWorkflowOptions{TaskQueue: "nobody-" + newUUID()})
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
