package tests

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	orcher "github.com/orcher-io/sdk-go"
)

func engineServer(t *testing.T) string {
	t.Helper()
	server := os.Getenv("ORCHER_TEST_SERVER")
	if server == "" {
		t.Skip("ORCHER_TEST_SERVER is not set")
	}
	return server
}

type empty struct{}

// unique is a name no other test uses, nor another run of this one.
func unique() string { return rand.Text() }

// runWorker runs a worker until the test ends.
func runWorker(t *testing.T, ctx context.Context, builder *orcher.WorkerBuilder, instances ...any) {
	t.Helper()
	worker, err := builder.Build(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, instance := range instances {
		if err := worker.RegisterTaskInstance(instance); err != nil {
			t.Fatal(err)
		}
	}
	ran := make(chan error, 1)
	running, stop := context.WithCancel(ctx)
	go func() { ran <- worker.Run(running) }()
	t.Cleanup(func() {
		stop()
		if err := <-ran; err != nil {
			t.Errorf("the worker did not stop cleanly: %v", err)
		}
	})
}

// machine is what a worker holds that a session's tasks share.
type machine struct{ name string }

func (m *machine) Where(_ orcher.TaskContext, wait time.Duration) (string, error) {
	time.Sleep(wait)
	return m.name, nil
}

var (
	engineWhere   = orcher.TaskMethod("engine-where", (*machine).Where)
	engineSession = orcher.Workflow("engine-session", func(ctx *orcher.WorkflowContext, _ empty) ([]string, error) {
		session, err := ctx.CreateSession(orcher.SessionOptions{CreationTimeout: 20 * time.Second})
		if err != nil {
			return nil, err
		}
		defer session.Complete()
		var on []string
		for range 4 {
			name, err := session.ExecuteTask(engineWhere, 50*time.Millisecond).Get()
			if err != nil {
				return nil, err
			}
			on = append(on, name)
		}
		session.Complete()
		if _, err := session.ExecuteTask(engineWhere, 0).Get(); err == nil || session.IsOpen() {
			return nil, errors.New("a complete session ran a task")
		}
		if !strings.Contains(session.SessionQueue(), "__session__") || session.SessionID() == "" || session.WorkerIdentity() == "" {
			return nil, fmt.Errorf("the session is %q of %q on %q", session.SessionID(), session.WorkerIdentity(), session.SessionQueue())
		}
		return on, nil
	})
)

// Two workers have room for two sessions each. Twelve workflows want one, so
// each worker holds several at once, and each has to be given back.
func TestSessionsOnAnEngine(t *testing.T) {
	server := engineServer(t)
	queue := "go-" + unique()
	ctx, stop := context.WithTimeout(t.Context(), 40*time.Second)
	defer stop()
	for _, name := range []string{"one", "two"} {
		runWorker(t, ctx, orcher.NewWorkerBuilder().ServerURL(server).TaskQueue(queue).Identity(name+"-"+queue).MaxSessions(2).
			Workflows(engineSession).Tasks(engineWhere), &machine{name})
	}
	client, err := orcher.NewClient(ctx, orcher.ClientConfig{ServerURL: server})
	if err != nil {
		t.Fatal(err)
	}
	var handles []*orcher.WorkflowHandle[[]string]
	for range 12 {
		handle, err := client.StartWorkflow(ctx, engineSession, empty{}, orcher.StartWorkflowOptions{TaskQueue: queue})
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, handle)
	}
	for i, handle := range handles {
		on, err := handle.Result(ctx)
		if err != nil {
			t.Fatalf("workflow %d: %v", i, err)
		}
		if len(on) != 4 || len(slices.Compact(on)) != 1 {
			t.Errorf("one session ran on %q", on)
		}
	}
}

var engineHolds = orcher.Workflow("engine-holds", func(ctx *orcher.WorkflowContext, first time.Duration) (string, error) {
	session, err := ctx.CreateSession(orcher.SessionOptions{})
	if err != nil {
		return "", err
	}
	defer session.Complete()
	if _, err := session.ExecuteTask(engineWhere, first).Get(); err != nil {
		return "", err
	}
	for range 2 {
		if _, err := session.ExecuteTask(engineWhere, 0).Get(); err != nil {
			return "", err
		}
	}
	return session.ExecuteTask(engineWhere, 0).Get()
})

// A worker that holds two sessions, each the first of its own workflow, keeps
// serving one when the other completes. The later tasks matter: the first may
// be taken by a request that was open already.
func TestASessionOutlivesAnotherOnAnEngine(t *testing.T) {
	server := engineServer(t)
	ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
	defer stop()
	queue := "go-" + unique()
	runWorker(t, ctx, orcher.NewWorkerBuilder().ServerURL(server).TaskQueue(queue).Workflows(engineHolds).Tasks(engineWhere), &machine{"one"})
	client, err := orcher.NewClient(ctx, orcher.ClientConfig{ServerURL: server})
	if err != nil {
		t.Fatal(err)
	}
	var handles []*orcher.WorkflowHandle[string]
	for _, first := range []time.Duration{500 * time.Millisecond, 3 * time.Second} {
		handle, err := client.StartWorkflow(ctx, engineHolds, first, orcher.StartWorkflowOptions{TaskQueue: queue})
		if err != nil {
			t.Fatal(err)
		}
		handles = append(handles, handle)
	}
	for i, handle := range handles {
		if on, err := handle.Result(ctx); err != nil || on != "one" {
			t.Errorf("workflow %d ran on %q, %v", i, on, err)
		}
	}
}

var (
	engineAccount = orcher.Actor("engine-account")
	engineDeposit = engineAccount.Operation("deposit", func(ctx orcher.ActorContext, amount int) (int, error) {
		if amount < 0 {
			return 0, orcher.NewNonRetryableError("Negative", "an amount is above zero")
		}
		// Two at once would both read the same balance.
		balance, _, err := ctx.State().Get[int]("balance")
		if err != nil {
			return 0, err
		}
		time.Sleep(5 * time.Millisecond)
		if _, err := ctx.Stream("ledger").Write(amount); err != nil {
			return 0, err
		}
		return balance + amount, ctx.State().Set("balance", balance+amount)
	})
	engineBalance = engineAccount.SharedOperation("balance", func(ctx orcher.SharedActorContext, _ empty) (int, error) {
		balance, _, err := ctx.State().Get[int]("balance")
		return balance, err
	})
	engineTell = orcher.Task("engine-tell", func(ctx orcher.TaskContext, words []string) (int, error) {
		for i, word := range words {
			if offset, err := ctx.Stream("tokens").Write(word); err != nil || offset != uint64(i) {
				return 0, fmt.Errorf("word %d was written at %d: %w", i, offset, err)
			}
		}
		return len(words), nil
	})
	engineTells = orcher.Workflow("engine-tells", func(ctx *orcher.WorkflowContext, runs int) (int, error) {
		n, err := ctx.ExecuteTask(engineTell, []string{"Good", " day"}).Get()
		if err != nil {
			return 0, err
		}
		if runs > 1 {
			return 0, ctx.RestartFresh(runs - 1)
		}
		return n, nil
	})
)

func TestActorsAndStreamsOnAnEngine(t *testing.T) {
	server := engineServer(t)
	queue := "go-" + unique()
	ctx, stop := context.WithTimeout(t.Context(), 40*time.Second)
	defer stop()
	runWorker(t, ctx, orcher.NewWorkerBuilder().ServerURL(server).TaskQueue(queue).
		Workflows(engineTells).Tasks(engineTell).Actors(engineAccount))
	client, err := orcher.NewClient(ctx, orcher.ClientConfig{ServerURL: server})
	if err != nil {
		t.Fatal(err)
	}

	account := client.Actor(engineAccount, queue)
	// The worker registers its actors as it starts.
	for {
		_, err := account.Invoke(ctx, engineBalance, empty{})
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(err)
		}
		t.Log("not yet:", err)
		time.Sleep(200 * time.Millisecond)
	}
	deposits := make(chan error)
	for range 10 {
		go func() { deposits <- account.Send(ctx, engineDeposit, 5) }()
	}
	for range 10 {
		if err := <-deposits; err != nil {
			t.Error(err)
		}
	}
	if balance, err := account.Invoke(ctx, engineBalance, empty{}); err != nil || balance != 50 {
		t.Errorf("after ten deposits of 5 at once it holds %d, %v", balance, err)
	}
	if balance, err := client.Actor(engineAccount, "another-"+queue).Invoke(ctx, engineBalance, empty{}); err != nil || balance != 0 {
		t.Errorf("another account holds %d, %v", balance, err)
	}
	_, err = account.Invoke(ctx, engineDeposit, -1)
	if failed, ok := errors.AsType[*orcher.ActorOperationFailedError](err); !ok || failed.ActorName != engineAccount.Name() || failed.Key != queue ||
		failed.Operation != "deposit" || !strings.Contains(failed.Message, "an amount is above zero") || failed.ErrorType != "" && failed.ErrorType != "Negative" {
		t.Errorf("a deposit that fails: %#v", err)
	}
	ledger := account.Stream("ledger")
	var operation string
	for i := range 10 {
		chunk, ok, err := ledger.Next(ctx)
		amount, decoded := chunk.Value[int]()
		if !ok || err != nil || decoded != nil || amount != 5 || chunk.Offset != uint64(i) {
			t.Fatalf("entry %d is %+v, %v, %v", i, chunk, ok, err)
		}
		operation = chunk.OperationID
	}
	entries := 0
	for chunk, err := range account.OperationStream("ledger", operation).Chunks(ctx) {
		if err != nil || chunk.OperationID != operation {
			t.Fatalf("one operation's entry is %+v, %v", chunk, err)
		}
		entries++
	}
	if entries != 1 {
		t.Errorf("one deposit has %d entries", entries)
	}

	handle, err := client.StartWorkflow(ctx, engineTells, 2, orcher.StartWorkflowOptions{TaskQueue: queue})
	if err != nil {
		t.Fatal(err)
	}
	read := func(reader *orcher.StreamReader) (text string) {
		for chunk, err := range reader.Chunks(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			token, err := chunk.Value[string]()
			if err != nil {
				t.Fatal(err)
			}
			text += token
		}
		return text
	}
	if got := read(handle.Stream("tokens")); got != "Good dayGood day" {
		t.Errorf("both runs wrote %q", got)
	}
	if got := read(handle.Stream("tokens").FromOffset(1).ThisRunOnly()); got != " day" {
		t.Errorf("the first run wrote %q after its first token", got)
	}
	short, done := context.WithTimeout(ctx, 300*time.Millisecond)
	defer done()
	if _, _, err := account.Stream("never").Next(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a stream nobody writes: %v", err)
	}
}
