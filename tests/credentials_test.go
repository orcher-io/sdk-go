package tests

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	orcher "github.com/orcher-io/sdk-go"
)

const plaintextVariable = "ORCHER_ALLOW_PLAINTEXT_CREDENTIALS"

// The refusal is sdk-core's; this checks that it reaches Go, from a client and
// from a worker, and that the key is not in it.
func TestAnAPIKeyIsNotSentUnencryptedToAnotherMachine(t *testing.T) {
	if os.Getenv(plaintextVariable) != "" {
		t.Skip(plaintextVariable, "is set")
	}
	const elsewhere, key = "http://engine.example:50051", "a-secret-key"
	refused := func(who string, err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "not encrypted") || strings.Contains(err.Error(), key) {
			t.Errorf("a %s with a key over http: %v", who, err)
		}
	}
	_, err := orcher.NewClient(t.Context(), orcher.ClientConfig{ServerURL: elsewhere, APIKey: key})
	refused("client", err)
	worker, err := orcher.NewWorkerBuilder().ServerURL(elsewhere).APIKey(key).TaskQueue("orders").Tasks(engineDouble).Build(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// A worker connects when it runs. It must give up rather than try again.
	ctx, done := context.WithTimeout(t.Context(), 10*time.Second)
	defer done()
	refused("worker", worker.Run(ctx))

	for _, config := range []orcher.ClientConfig{
		{ServerURL: elsewhere},
		{ServerURL: "http://localhost:50051", APIKey: key},
		{ServerURL: "https://engine.example:50051", APIKey: key},
	} {
		if _, err := orcher.NewClient(t.Context(), config); err != nil {
			t.Errorf("a client for %s: %v", config.ServerURL, err)
		}
	}
}

// The library reads the variable from the environment the program started with,
// so this takes a program of its own.
func TestAnAPIKeyIsSentUnencryptedWhenTheEnvironmentAllowsIt(t *testing.T) {
	if os.Getenv("ORCHER_TEST_PLAINTEXT") == "" {
		again := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$")
		again.Env = append(os.Environ(), plaintextVariable+"=true", "ORCHER_TEST_PLAINTEXT=1")
		if out, err := again.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	if _, err := orcher.NewClient(t.Context(), orcher.ClientConfig{ServerURL: "http://engine.example:50051", APIKey: "a-secret-key"}); err != nil {
		t.Error(err)
	}
}
