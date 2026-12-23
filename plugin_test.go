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

	workflow := newHistory(t, Workflow("told", func(ctx *WorkflowContext, n int) (string, error) {
		return fmt.Sprint(n), ctx.Sleep(time.Second)
	}), "100")
	workflow.runner.within = arounds(interceptors, Interceptor.aroundWorkflow)
	workflow.next(false)
	workflow.recorded = []string{"timer-0"}
	workflow.fire("timer-0")
	if did := workflow.next(false); did[len(did)-1] != `complete "a(b(111))"` {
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
		return runner.run(t.Context(), &host.TaskAssignment{TaskType: "told", Input: []*kernel.Payload{payloadOf([]byte(input))}})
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
		result := operations.run(t.Context(), &host.ActorOperation{ActorName: "told", Operation: d.name, Payload: payloadOf([]byte("100"))})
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
	h := newHistory(t, Workflow("asks", func(ctx *WorkflowContext, _ empty) (string, error) {
		ctx.ExecuteTask(generate, 1)
		return ctx.ExecuteTask(generate, 1).Timeout(time.Second).Get()
	}), "{}")
	h.runner.pluginTasks = map[string]*taskDefinition{generate.Name(): b.pluginTasks[0]}
	calls := h.runner.answer(h.activation(false)).GetCommands().GetCommands()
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

func TestEncryptionAndAPluginOnAnEngine(t *testing.T) {
	server := engineServer(t)
	const secret = "a secret value "
	keeps := Actor("engine-secret-" + newUUID())
	keep := keeps.Operation("keep", func(ctx ActorContext, value string) (string, error) {
		before, _, err := ctx.State().Get[string]("value")
		if err != nil {
			return "", err
		}
		return before, ctx.State().Set("value", value)
	})
	asks := Workflow("engine-asks", func(ctx *WorkflowContext, said string) (string, error) {
		heard, err := ctx.WaitForEvent[string]("hear")
		if err != nil {
			return "", err
		}
		answer, err := ctx.ExecuteTask(generate, 7).Get()
		return said + heard + " " + answer, err
	})
	old, renewed := GenerateEncryptionKey(), GenerateEncryptionKey()
	first := &Encryption{Key: old, KeyID: "old"}
	second := &Encryption{Key: renewed, KeyID: "new", DecryptionKeys: map[string][]byte{"old": old}}
	queue := "go-" + newUUID()
	wrapped := make(chan string, 10)
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	runWorker(t, ctx, NewWorkerBuilder().ServerURL(server).TaskQueue(queue).Workflows(asks).Actors(keeps).
		Encryption(second).Compression(Gzip).
		Plugin(&models{"model", time.Minute, nil}).
		Interceptor(Interceptor{Task: func(ctx TaskContext, input any, next TaskNext) (any, error) {
			wrapped <- fmt.Sprint(ctx.TaskType(), " ", input)
			return next(ctx, input)
		}}))

	connect := func(encryption *Encryption) *Client {
		client, err := NewClient(ctx, ClientConfig{ServerURL: server, Encryption: encryption, Compression: Gzip})
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	// Written with the old key, and read with the new one.
	handle, err := connect(first).StartWorkflow(ctx, asks, secret, StartWorkflowOptions{TaskQueue: queue})
	if err != nil {
		t.Fatal(err)
	}
	client := connect(second)
	if err := client.GetWorkflowHandle(asks, handle.WorkflowID()).SendEvent(ctx, "hear", "heard"); err != nil {
		t.Fatal(err)
	}
	if got, err := client.GetWorkflowHandle(asks, handle.WorkflowID()).Result(ctx); got != secret+"heard model7" || err != nil {
		t.Errorf("got %q, %v", got, err)
	}
	if got := <-wrapped; got != "test.generate 7" {
		t.Errorf("the interceptor wrapped %q", got)
	}
	for _, want := range []string{"", secret} {
		if got, err := client.Actor(keeps, "k").Invoke(ctx, keep, secret); got != want || err != nil {
			t.Errorf("the actor kept %q, %v", got, err)
		}
	}
	// What the engine has is of no use without the key.
	for what, other := range map[string]*Encryption{"no key": nil, "another key": {Key: GenerateEncryptionKey(), KeyID: "new"}} {
		got, err := connect(other).GetWorkflowHandle(asks, handle.WorkflowID()).Result(ctx)
		if err == nil || got != "" || strings.Contains(err.Error(), secret) {
			t.Errorf("with %s it read %q, %v", what, got, err)
		}
	}
}
