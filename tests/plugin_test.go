package tests

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	orcher "github.com/orcher-io/sdk-go"
)

var generate = orcher.Task[int, string]("test.generate", nil).Timeout(time.Minute).Priority(3)

type models struct {
	name    string
	timeout time.Duration
	err     error
}

func (m *models) Name() string { return m.name }

func (m *models) Setup(setup *orcher.PluginSetup) error {
	setup.Task(generate, func(_ orcher.TaskContext, n int) (string, error) { return fmt.Sprint(m.name, n), nil }).Timeout(m.timeout)
	setup.Interceptor(orcher.Interceptor{Name: m.name})
	return m.err
}

func TestEncryptionAndAPluginOnAnEngine(t *testing.T) {
	server := engineServer(t)
	const secret = "a secret value "
	keeps := orcher.Actor("engine-secret-" + unique())
	keep := keeps.Operation("keep", func(ctx orcher.ActorContext, value string) (string, error) {
		before, _, err := ctx.State().Get[string]("value")
		if err != nil {
			return "", err
		}
		return before, ctx.State().Set("value", value)
	})
	asks := orcher.Workflow("engine-asks", func(ctx *orcher.WorkflowContext, said string) (string, error) {
		heard, err := ctx.WaitForEvent[string]("hear")
		if err != nil {
			return "", err
		}
		answer, err := ctx.ExecuteTask(generate, 7).Get()
		return said + heard + " " + answer, err
	})
	old, renewed := orcher.GenerateEncryptionKey(), orcher.GenerateEncryptionKey()
	first := &orcher.Encryption{Key: old, KeyID: "old"}
	second := &orcher.Encryption{Key: renewed, KeyID: "new", DecryptionKeys: map[string][]byte{"old": old}}
	queue := "go-" + unique()
	wrapped := make(chan string, 10)
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	runWorker(t, ctx, orcher.NewWorkerBuilder().ServerURL(server).TaskQueue(queue).Workflows(asks).Actors(keeps).
		Encryption(second).Compression(orcher.Gzip).
		Plugin(&models{"model", time.Minute, nil}).
		Interceptor(orcher.Interceptor{Task: func(ctx orcher.TaskContext, input any, next orcher.TaskNext) (any, error) {
			wrapped <- fmt.Sprint(ctx.TaskType(), " ", input)
			return next(ctx, input)
		}}))

	connect := func(encryption *orcher.Encryption) *orcher.Client {
		client, err := orcher.NewClient(ctx, orcher.ClientConfig{ServerURL: server, Encryption: encryption, Compression: orcher.Gzip})
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	// Written with the old key, and read with the new one.
	handle, err := connect(first).StartWorkflow(ctx, asks, secret, orcher.StartWorkflowOptions{TaskQueue: queue})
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
	for what, other := range map[string]*orcher.Encryption{"no key": nil, "another key": {Key: orcher.GenerateEncryptionKey(), KeyID: "new"}} {
		got, err := connect(other).GetWorkflowHandle(asks, handle.WorkflowID()).Result(ctx)
		if err == nil || got != "" || strings.Contains(err.Error(), secret) {
			t.Errorf("with %s it read %q, %v", what, got, err)
		}
	}
}
