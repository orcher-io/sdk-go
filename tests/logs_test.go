package tests

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	orcher "github.com/orcher-io/sdk-go"
)

// lines is a log that several goroutines write to.
type lines struct {
	mu  sync.Mutex
	out bytes.Buffer
}

func (l *lines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.out.Write(p)
}

func (l *lines) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.out.String()
}

// The Rust core's lines go to the worker's logger, as much as it takes.
func TestTheCoresLogOnAnEngine(t *testing.T) {
	server := engineServer(t)
	const fromTheCore = "target=orcher_sdk_core"
	for _, level := range []slog.Level{slog.LevelDebug, slog.LevelInfo} {
		var log lines
		ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
		defer stop()
		runWorker(t, ctx, orcher.NewWorkerBuilder().ServerURL(server).TaskQueue("go-"+unique()).Workflows(engineLong).
			Logger(slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{Level: level}))))
		for !strings.Contains(log.String(), "worker started") && ctx.Err() == nil {
			time.Sleep(10 * time.Millisecond)
		}
		time.Sleep(300 * time.Millisecond)
		if got := strings.Contains(log.String(), fromTheCore); got != (level == slog.LevelDebug) {
			t.Errorf("a logger at %v has lines of the core: %v\n%s", level, got, log.String())
		}
	}
}
