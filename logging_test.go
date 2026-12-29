package orcher

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	"github.com/orcher-io/sdk-go/internal/runtime"
	"github.com/orcher-io/sdk-go/internal/runtime/runtimetest"
)

// logged is a logger and what it wrote since the last call, without durations.
func logged() (*slog.Logger, func() string) {
	var out bytes.Buffer
	durations := regexp.MustCompile(`duration=\S+`)
	log := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
		if a.Key == slog.TimeKey {
			return slog.Attr{}
		}
		return a
	}}))
	return log, func() string {
		defer out.Reset()
		return durations.ReplaceAllString(strings.TrimSpace(out.String()), "duration=D")
	}
}

func TestAWorkflowsLinesAreWrittenOnce(t *testing.T) {
	log, lines := logged()
	within := arounds([]Interceptor{NewLoggingInterceptor(LoggingOptions{})}, Interceptor.aroundWorkflow)
	run := func(f func(*WorkflowContext, string) (string, error)) *runtimetest.History {
		w := Workflow("sleeps", f)
		return runtimetest.New(t, newWorkflowRunner([]*workflowDefinition{w.definition}, nil, nil, workflowSetup{within: within}, log), "sleeps", `"secret"`)
	}
	who := ` workflow=sleeps workflow_id=w run_id=r attempt=1`
	started := `level=INFO msg="workflow started"` + who

	h := run(func(ctx *WorkflowContext, s string) (string, error) { return s, ctx.Sleep(time.Second) })
	if h.Next(false); lines() != started {
		t.Error("the start was not logged as it should")
	}
	h.Fire("timer-0")
	// The run was not held, so its code starts over.
	h.Resolutions[0].Replaying = true
	h.Next(false)
	if got, want := lines(), `level=INFO msg="workflow completed"`+who+` duration=D`; got != want {
		t.Errorf("after a replay\ngot  %s\nwant %s", got, want)
	}

	for name, c := range map[string]struct {
		f    func(*WorkflowContext, string) (string, error)
		want string
	}{
		"failed":    {func(*WorkflowContext, string) (string, error) { return "", errors.New("odd") }, `level=ERROR msg="workflow failed"` + who + ` duration=D error=odd`},
		"panicked":  {func(*WorkflowContext, string) (string, error) { panic("oh no") }, `level=ERROR msg="workflow panicked"` + who + ` panic="oh no"`},
		"restarted": {func(ctx *WorkflowContext, _ string) (string, error) { return "", ctx.RestartFresh("again") }, `level=INFO msg="workflow restarted fresh"` + who + ` duration=D`},
		"cannot restart": {func(ctx *WorkflowContext, _ string) (string, error) { return "", ctx.RestartFresh(func() {}) },
			`level=ERROR msg="workflow failed"`},
	} {
		run(c.f).Next(false)
		if got := lines(); !strings.HasPrefix(got, started+"\n"+c.want) {
			t.Errorf("%s: %s", name, got)
		} else if name == "panicked" && !strings.HasSuffix(got, `msg="workflow failed"`+who+` duration=D error="workflow panicked: oh no"`) {
			t.Errorf("the panic was not logged as a failure: %s", got)
		}
	}

	h = run(func(ctx *WorkflowContext, s string) (string, error) { return s, ctx.Sleep(time.Second) })
	h.Next(false)
	h.Cancel()
	h.Resolutions[0].Replaying = true
	lines()
	if h.Next(false); lines() != `level=INFO msg="workflow cancelled"`+who+` duration=D` {
		t.Error("the cancellation was not logged as it should")
	}
}

func TestTasksAndOperationsAreLogged(t *testing.T) {
	log, lines := logged()
	interceptors := []Interceptor{NewLoggingInterceptor(LoggingOptions{LogInput: true, LogOutput: true, MaxOutputLength: 5})}

	task := Task("logged", func(ctx TaskContext, s string) (string, error) {
		switch s {
		case "fail":
			return "", errors.New("odd")
		case "panic":
			panic("oh no")
		case "cancel":
			<-ctx.Done()
			return "", ctx.Err()
		}
		return "døøøgn", nil
	})
	try := func(input string, cancel bool) string {
		h := &fakeHost{stop: make(chan bool, 1)}
		h.stop <- cancel
		r := &tasksRunner{host: h, tasks: map[string]*taskDefinition{"logged": task.definition}, log: log, within: arounds(interceptors, Interceptor.aroundTask)}
		r.run(context.Background(), &host.TaskAssignment{TaskType: "logged", TaskId: "t", Attempt: 2, Run: &kernel.RunRef{WorkflowId: "w", RunId: "r"},
			Input: []*kernel.Payload{runtime.Payload([]byte(`"` + input + `"`))}})
		return lines()
	}
	who := ` task=logged task_id=t workflow_id=w run_id=r attempt=2`
	for input, want := range map[string]string{
		"go":     `level=INFO msg="task completed"` + who + ` duration=D output="\"dø...`,
		"fail":   `level=ERROR msg="task failed"` + who + ` duration=D error=odd`,
		"cancel": `level=INFO msg="task cancelled"` + who + ` duration=D`,
		"panic":  `level=ERROR msg="task panicked"` + who + ` panic="oh no"`,
	} {
		got := try(input, input == "cancel")
		if !strings.HasPrefix(got, `level=INFO msg="task started"`+who+` input="\"`+input+`\""`+"\n"+want) {
			t.Errorf("%s:\n%s", input, got)
		}
	}

	actor := Actor("logged")
	actor.Operation("add", func(ActorContext, int) (int, error) { return 3, nil })
	r := newActorsRunner([]*ActorDef{actor}, &fakeState{}, log)
	r.within = arounds(interceptors, Interceptor.aroundOperation)
	r.run(t.Context(), &host.ActorOperation{ActorName: "logged", Key: "k", Operation: "add", ExecutionId: "e", Payload: runtime.Payload([]byte("1"))})
	who = ` actor=logged key=k operation=add execution_id=e`
	if got, want := lines(), `level=INFO msg="operation started"`+who+" input=1\n"+`level=INFO msg="operation completed"`+who+` duration=D output=3`; got != want {
		t.Errorf("got\n%s\nwant\n%s", got, want)
	}
}

func TestALengthBelowZeroIsTheDefault(t *testing.T) {
	log, lines := logged()
	i := NewLoggingInterceptor(LoggingOptions{LogInput: true, LogOutput: true, MaxInputLength: -1, MaxOutputLength: -1})
	ctx := newTaskContext(t.Context(), &host.TaskAssignment{}, &fakeHost{}, log)
	long := strings.Repeat("a", 600)
	if _, err := i.Task(ctx, long, func(TaskContext, any) (any, error) { return long, nil }); err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(lines(), strings.Repeat("a", 499)+"..."); got != 2 {
		t.Errorf("%d values were cut at 500 bytes, not 2", got)
	}
}

func TestLoggingLeavesPayloadsOut(t *testing.T) {
	log, lines := logged()
	d := Task("private", func(_ TaskContext, s string) (string, error) { return s, nil }).definition
	h := &fakeHost{stop: make(chan bool, 1)}
	h.stop <- false
	r := &tasksRunner{host: h, tasks: map[string]*taskDefinition{"private": d}, log: log,
		within: arounds([]Interceptor{NewLoggingInterceptor(LoggingOptions{})}, Interceptor.aroundTask)}
	r.run(t.Context(), &host.TaskAssignment{TaskType: "private", Input: []*kernel.Payload{runtime.Payload([]byte(`"secret"`))}})
	if got := lines(); strings.Contains(got, "secret") || !strings.Contains(got, "task completed") {
		t.Errorf("logged %s", got)
	}
}
