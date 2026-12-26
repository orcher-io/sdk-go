package orcher

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/orcher-io/sdk-go/internal/proto/host"
)

func TestALineOfTheCoresLog(t *testing.T) {
	var out bytes.Buffer
	var logs coreLogger
	logs.workers = []*slog.Logger{slog.New(slog.DiscardHandler), slog.New(slog.NewTextHandler(&out, nil))}
	at := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	logs.write(&host.LogRecord{
		Level: host.LogLevel_LOG_LEVEL_WARN, Target: "orcher_sdk_core::worker", Message: "polling failed", Time: timestamppb.New(at),
		Fields: map[string]string{"queue": "orders", "attempt": "3"}, DroppedBefore: 2,
	})
	want := `level=WARN msg="polling failed" target=orcher_sdk_core::worker attempt=3 queue=orders lines_dropped_before=2`
	if got := out.String(); !strings.Contains(got, want) || !strings.Contains(got, at.Local().Format("2006-01-02T15:04:05")) {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	out.Reset()
	if logs.write(&host.LogRecord{Level: host.LogLevel_LOG_LEVEL_DEBUG, Message: "too much"}); out.Len() > 0 {
		t.Errorf("a line that the logger does not take was written: %s", out.String())
	}
}

func TestWhereTheCoreLogs(t *testing.T) {
	library, err := coreLibrary()
	if err != nil {
		t.Fatal(err)
	}
	var logs coreLogger
	first, second := slog.New(slog.DiscardHandler), slog.New(slog.DiscardHandler)
	expect := func(want *slog.Logger) {
		t.Helper()
		if logs.logger() != want {
			t.Error("the wrong logger has the core's lines")
		}
	}
	expect(slog.Default())
	stopFirst := logs.add(library, first)
	stopSecond := logs.add(library, second)
	expect(second)
	stopFirst()
	expect(second)
	stopAgain := logs.add(library, second)
	stopSecond()
	expect(second)
	stopAgain()
	expect(slog.Default())
}
