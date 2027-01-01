package orcher

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/orcher-io/sdk-go/internal/core"
	"github.com/orcher-io/sdk-go/internal/proto/host"
)

// coreLibrary is the Rust core, whose log lines go to coreLogs from its first
// use on.
var coreLibrary = sync.OnceValues(func() (*core.API, error) {
	library, err := core.Shared()
	if err != nil {
		return nil, err
	}
	coreLogs.setLevel(library)
	go coreLogs.forward(library)
	return library, nil
})

var coreLogs coreLogger

// coreLogger writes the core's log lines. The core does not say which worker a
// line is about.
type coreLogger struct {
	mu sync.Mutex
	// workers is the loggers of the workers that run, the latest last.
	workers []*slog.Logger
}

func (c *coreLogger) logger() *slog.Logger {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.workers) == 0 {
		return slog.Default()
	}
	return c.workers[len(c.workers)-1]
}

// add is for a worker that starts to run, and what it returns for when it has
// stopped.
func (c *coreLogger) add(library *core.API, logger *slog.Logger) (remove func()) {
	c.mu.Lock()
	c.workers = append(c.workers, logger)
	c.mu.Unlock()
	c.setLevel(library)
	return func() {
		c.mu.Lock()
		i := slices.Index(c.workers, logger)
		c.workers = slices.Delete(c.workers, i, i+1)
		c.mu.Unlock()
		c.setLevel(library)
	}
}

// setLevel has the core log no more than is written, and nothing below a
// warning unless debug lines are asked for.
func (c *coreLogger) setLevel(library *core.API) {
	level := host.LogLevel_LOG_LEVEL_WARN
	if c.logger().Enabled(context.Background(), slog.LevelDebug) {
		level = host.LogLevel_LOG_LEVEL_DEBUG
	}
	library.LogLevel(int32(level))
}

func (c *coreLogger) forward(library *core.API) {
	for {
		data, err := library.NextLog()
		if err != nil {
			c.logger().Error("the core's log lines can no longer be read", "error", coreFailure(err))
			return
		}
		var record host.LogRecord
		if err := proto.Unmarshal(data, &record); err != nil {
			c.logger().Error("a log line of the core could not be read", "error", err)
			continue
		}
		c.write(&record)
	}
}

func (c *coreLogger) write(record *host.LogRecord) {
	level := slog.LevelDebug
	switch record.GetLevel() {
	case host.LogLevel_LOG_LEVEL_ERROR:
		level = slog.LevelError
	case host.LogLevel_LOG_LEVEL_WARN:
		level = slog.LevelWarn
	case host.LogLevel_LOG_LEVEL_INFO:
		level = slog.LevelInfo
	}
	ctx, handler := context.Background(), c.logger().Handler()
	if !handler.Enabled(ctx, level) {
		return
	}
	at := time.Now()
	if record.GetTime() != nil {
		at = record.GetTime().AsTime().Local()
	}
	line := slog.NewRecord(at, level, oneLine(record.GetMessage()), 0)
	line.AddAttrs(slog.String("target", record.GetTarget()))
	for _, name := range slices.Sorted(maps.Keys(record.GetFields())) {
		line.AddAttrs(slog.String(name, record.GetFields()[name]))
	}
	if dropped := record.GetDroppedBefore(); dropped > 0 {
		line.AddAttrs(slog.Uint64("lines_dropped_before", dropped))
	}
	// A logger has nowhere to report that it failed.
	_ = handler.Handle(ctx, line)
}

// oneLine is a message with the characters that do not print, such as line
// breaks, written as Go escapes: slog's default handler prints a message as it
// is.
func oneLine(message string) string {
	if !strings.ContainsFunc(message, hidden) {
		return message
	}
	var b strings.Builder
	for _, r := range message {
		if hidden(r) {
			quoted := strconv.QuoteRune(r)
			b.WriteString(quoted[1 : len(quoted)-1])
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func hidden(r rune) bool { return !strconv.IsPrint(r) }
