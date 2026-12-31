// Contract is the worker that the scenarios every Orcher SDK shares are run
// against. sdk-core's orcher-verify starts it, says by environment variables
// what to serve, and stops it with SIGTERM. See README.md.
package main

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	orcher "github.com/orcher-io/sdk-go"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := serve(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func serve(ctx context.Context) error {
	builder := orcher.NewWorkerBuilder().
		ServerURL(cmp.Or(os.Getenv("ORCHER_SERVER_URL"), "http://localhost:50051")).
		// Not "default": there, a child created in the wrong namespace could
		// land in the right one by luck.
		Namespace(cmp.Or(os.Getenv("ORCHER_NAMESPACE"), "contract")).
		TaskQueue(cmp.Or(os.Getenv("ORCHER_TASK_QUEUE"), "contract")).
		APIKey(os.Getenv("ORCHER_API_KEY")).
		// orcher-verify kills a worker ten seconds after it asked it to stop.
		ShutdownGraceTime(5 * time.Second).
		Logger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))
	if os.Getenv("ORCHER_CONTRACT_NO_TASKS") != "" {
		builder.Workflows(cancelQueuedTask)
	}
	switch transport := os.Getenv("ORCHER_CONTRACT_TRANSPORT"); transport {
	case "":
	case "poll":
		builder.Transport(orcher.TransportPoll)
	case "stream":
		builder.Transport(orcher.TransportStream)
	default:
		return fmt.Errorf("ORCHER_CONTRACT_TRANSPORT must be poll or stream, not %q", transport)
	}
	worker, err := builder.Build(ctx)
	if err != nil {
		return err
	}
	return worker.Run(ctx)
}
