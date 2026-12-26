package orcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	"github.com/orcher-io/sdk-go/internal/runtime"
	"github.com/orcher-io/sdk-go/internal/runtime/runtimetest"
)

// tell is an interceptor that puts its name around a number that goes in and a
// string that comes out.
func tell(name string, add int) Interceptor {
	around := func(input any, next func(any) (any, error)) (any, error) {
		result, err := next(input.(int) + add)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		return name + "(" + result.(string) + ")", nil
	}
	return Interceptor{
		Name: name,
		Workflow: func(ctx *WorkflowContext, input any, next WorkflowNext) (any, error) {
			return around(input, func(input any) (any, error) { return next(ctx, input) })
		},
		Task: func(ctx TaskContext, input any, next TaskNext) (any, error) {
			ctx.Context = context.WithValue(ctx.Context, tellKey{}, name)
			return around(input, func(input any) (any, error) { return next(ctx, input) })
		},
		Operation: func(ctx SharedActorContext, input any, next OperationNext) (any, error) {
			return around(input, func(input any) (any, error) { return next(ctx, input) })
		},
	}
}

type tellKey struct{}

func TestInterceptorsWrapWhatRuns(t *testing.T) {
	interceptors := []Interceptor{tell("a", 1), {Name: "nothing"}, tell("b", 10)}

	told := Workflow("told", func(ctx *WorkflowContext, n int) (string, error) {
		return fmt.Sprint(n), ctx.Sleep(time.Second)
	})
	workflow := runtimetest.New(t, newWorkflowRunner([]*workflowDefinition{told.definition}, nil, nil,
		workflowSetup{within: arounds(interceptors, Interceptor.aroundWorkflow)}, quiet), "told", "100")
	workflow.Next(false)
	workflow.Recorded = []string{"timer-0"}
	workflow.Fire("timer-0")
	if did := workflow.Next(false); did[len(did)-1] != `complete "a(b(111))"` {
		t.Errorf("the workflow did %q", did)
	}

	task := Task("told", func(ctx TaskContext, n int) (string, error) {
		if n == 111 {
			return fmt.Sprintf("%d%v", n, ctx.Value(tellKey{})), nil
		}
		return "", NewNonRetryableError("Odd", "odd")
	})
	h := &fakeHost{stop: make(chan bool, 2)}
	h.stop <- false
	h.stop <- false
	runner := &tasksRunner{
		host: h, tasks: map[string]*taskDefinition{"told": task.definition}, log: quiet,
		within: arounds(interceptors, Interceptor.aroundTask),
	}
	run := func(input string) *host.TaskOutcome {
		return runner.run(t.Context(), &host.TaskAssignment{TaskType: "told", Input: []*kernel.Payload{runtime.Payload([]byte(input))}})
	}
	if got := string(run("100").GetValue().GetData()); got != `"a(b(111b))"` {
		t.Errorf("the task returned %s", got)
	}
	if failure := run("1").GetFailure(); failure.GetMessage() != "a: b: odd" || failure.GetErrorType() != "Odd" || !failure.GetNonRetryable() {
		t.Errorf("the task failed with %v", failure)
	}

	actor := Actor("told")
	for _, d := range []*operationDefinition{
		actor.Operation("change", func(ctx ActorContext, n int) (string, error) { return fmt.Sprint(ctx.OperationName(), n), nil }).definition,
		actor.SharedOperation("read", func(ctx SharedActorContext, n int) (string, error) { return fmt.Sprint(ctx.OperationName(), n), nil }).definition,
	} {
		operations := newActorsRunner([]*ActorDef{actor}, &fakeState{}, quiet)
		operations.within = arounds(interceptors, Interceptor.aroundOperation)
		result := operations.run(t.Context(), &host.ActorOperation{ActorName: "told", Operation: d.name, Payload: runtime.Payload([]byte("100"))})
		if got, want := string(result.GetValue().GetData()), `"a(b(`+d.name+`111))"`; got != want {
			t.Errorf("the operation returned %s, not %s", got, want)
		}
	}
}

func TestAnInterceptorKeepsToTheTypes(t *testing.T) {
	try := func(input string, f func(TaskContext, any, TaskNext) (any, error)) string {
		data, err := invoke("task", "typed", TaskContext{}, []byte(input), []around[TaskContext]{f},
			func(_ TaskContext, n int) (any, error) {
				if n == 0 {
					return nil, nil
				}
				return n, nil
			})
		return fmt.Sprint(string(data), " ", err)
	}
	pass := func(ctx TaskContext, input any, next TaskNext) (any, error) { return next(ctx, input) }
	if got := try("0", pass); got != "null <nil>" {
		t.Errorf("no result: %s", got)
	}
	if got := try("1", func(ctx TaskContext, _ any, next TaskNext) (any, error) { return next(ctx, "1") }); !strings.Contains(got, "gave a string where a int belongs") {
		t.Errorf("another input: %s", got)
	}
	_, err := invoke("task", "typed", TaskContext{}, []byte("1"),
		[]around[TaskContext]{func(TaskContext, any, TaskNext) (any, error) { return nil, nil }},
		func(TaskContext, int) (int, error) { return 1, nil })
	if err == nil || !strings.Contains(err.Error(), "the result of task") {
		t.Errorf("no result of a type that needs one: %v", err)
	}
}

var generate = Task[int, string]("test.generate", nil).Timeout(time.Minute).Priority(3)

type models struct {
	name    string
	timeout time.Duration
	err     error
}

func (m *models) Name() string { return m.name }

func (m *models) Setup(setup *PluginSetup) error {
	setup.Task(generate, func(_ TaskContext, n int) (string, error) { return fmt.Sprint(m.name, n), nil }).Timeout(m.timeout)
	setup.Interceptor(Interceptor{Name: m.name})
	return m.err
}

func TestAPluginAddsToAWorker(t *testing.T) {
	b := NewWorkerBuilder().Interceptor(Interceptor{Name: "first"}).Plugin(&models{"ai", time.Hour, nil}).Interceptor(Interceptor{Name: "last"})
	var names []string
	for _, i := range b.interceptors {
		names = append(names, i.Name)
	}
	if !slices.Equal(names, []string{"first", "ai", "last"}) {
		t.Errorf("the interceptors are %q", names)
	}
	if generate.definition.run != nil || generate.definition.options.timeout != time.Minute {
		t.Error("the plugin changed the definition that every worker shares")
	}

	// Its options are between those of the call and those of the definition.
	asks := Workflow("asks", func(ctx *WorkflowContext, _ empty) (string, error) {
		ctx.ExecuteTask(generate, 1)
		return ctx.ExecuteTask(generate, 1).Timeout(time.Second).Get()
	})
	h := runtimetest.New(t, newWorkflowRunner([]*workflowDefinition{asks.definition}, nil, nil,
		workflowSetup{pluginTasks: map[string]*taskDefinition{generate.Name(): b.pluginTasks[0]}}, quiet), "asks", "{}")
	calls := h.Runner.Answer(h.Activation(false)).GetCommands().GetCommands()
	for i, want := range []time.Duration{time.Hour, time.Second} {
		if task := calls[i].GetRunTask(); task.GetAttemptTimeout().AsDuration() != want || task.GetPriority() != 3 {
			t.Errorf("call %d is %v", i, task)
		}
	}

	_, err := NewWorkerBuilder().TaskQueue("q").Plugin(nil).
		Plugin(&models{"ai", 0, errors.New("no API key")}).Plugin(&models{"ai", 0, nil}).Plugin(&models{"other", 0, nil}).
		Build(t.Context())
	for _, want := range []string{"Plugin was given nil", `plugin "ai": no API key`, `plugin "ai" was added twice`, `task "test.generate" is defined twice`} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("no %q in:\n%v", want, err)
		}
	}
}

func TestEncryptionIsChecked(t *testing.T) {
	key := GenerateEncryptionKey()
	good := &Encryption{Key: key, KeyID: "new", DecryptionKeys: map[string][]byte{"old": GenerateEncryptionKey()}}
	if seal, err := payloadSeal(good, Gzip); err != nil || seal.GetKeyId() != "new" || seal.GetCompression() != host.PayloadCompression_PAYLOAD_COMPRESSION_GZIP {
		t.Errorf("got %v", err)
	}
	if seal, _ := payloadSeal(good, NoCompression); seal.GetRejectUnencrypted() {
		t.Error("unencrypted payloads are refused, unasked")
	}
	if seal, err := payloadSeal(&Encryption{Key: key, RejectUnencrypted: true}, NoCompression); err != nil || !seal.GetRejectUnencrypted() {
		t.Errorf("unencrypted payloads are not refused: %v", err)
	}
	if seal, err := payloadSeal(nil, NoCompression); seal != nil || err != nil {
		t.Errorf("neither: %v, %v", seal, err)
	}
	for want, bad := range map[string]*Encryption{
		"the encryption key must be 32 bytes, got 5": {Key: []byte("short")},
		"id is blank":                        {Key: key, KeyID: " "},
		`"old" must be 32 bytes, got 0`:      {Key: key, DecryptionKeys: map[string][]byte{"old": nil}},
		`has the encryption key's id, "new"`: {Key: key, KeyID: "new", DecryptionKeys: map[string][]byte{"new": key}},
	} {
		if _, err := NewClient(t.Context(), ClientConfig{Encryption: bad}); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("want %q, got %v", want, err)
		}
		if _, err := NewWorkerBuilder().TaskQueue("q").Encryption(bad).Build(t.Context()); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("a worker: want %q, got %v", want, err)
		}
	}

	shown := &Encryption{Key: []byte("KEYKEYKEYKEYKEYKEYKEYKEYKEYKEYKE"), KeyID: "id", DecryptionKeys: map[string][]byte{"old": []byte("KEYKEYKEYKEYKEYKEYKEYKEYKEYKEYKE")}}
	var log strings.Builder
	slog.New(slog.NewJSONHandler(&log, nil)).Info("", "a", shown, "b", *shown, "c", ClientConfig{Encryption: shown})
	data, err := json.Marshal(shown)
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{fmt.Sprintf("%v %+v %#v %s", shown, *shown, *shown, shown), log.String(), string(data)} {
		if strings.Contains(text, "KEYKEY") || strings.Contains(text, "S0VZ") || strings.Contains(text, "75 69 89") {
			t.Errorf("it shows a key: %s", text)
		}
	}
}
