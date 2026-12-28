package tests

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	orcher "github.com/orcher-io/sdk-go"
)

func TestNamespacesOnAnEngine(t *testing.T) {
	server := engineServer(t)
	ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
	defer stop()
	client, err := orcher.NewClient(ctx, orcher.ClientConfig{ServerURL: server})
	if err != nil {
		t.Fatal(err)
	}
	name := "go-" + unique()

	made, err := client.CreateNamespace(ctx, name, orcher.CreateNamespaceOptions{Description: "Orders", OwnerEmail: "orders@example.com", RetentionDays: 7})
	if err != nil {
		t.Fatal(err)
	}
	if made.Name != name || made.Status != "active" || made.Description != "Orders" || made.OwnerEmail != "orders@example.com" ||
		made.RetentionDays != 7 || time.Since(made.CreatedAt).Abs() > time.Minute {
		t.Errorf("it was made as %+v", made)
	}
	var refused *orcher.ClientError
	if _, err := client.CreateNamespace(ctx, name, orcher.CreateNamespaceOptions{}); !errors.As(err, &refused) || refused.Code != orcher.CodeAlreadyExists {
		t.Errorf("made twice: %v", err)
	}

	t.Run("a workflow runs in it", func(t *testing.T) {
		ctx, stop := context.WithCancel(ctx)
		defer stop()
		queue := "go-" + unique()
		runWorker(t, ctx, orcher.NewWorkerBuilder().ServerURL(server).Namespace(name).TaskQueue(queue).Workflows(engineIdles))
		within, err := orcher.NewClient(ctx, orcher.ClientConfig{ServerURL: server, Namespace: name})
		if err != nil {
			t.Fatal(err)
		}
		handle, err := within.StartWorkflow(ctx, engineIdles, empty{}, orcher.StartWorkflowOptions{TaskQueue: queue})
		if err != nil {
			t.Fatal(err)
		}
		if err := handle.SendEvent(ctx, "go", "gone"); err != nil {
			t.Fatal(err)
		}
		if got, err := handle.Result(ctx); err != nil || got != "gone" {
			t.Errorf("its workflow gave %q, %v", got, err)
		}
	})

	changed, err := client.UpdateNamespace(ctx, name, orcher.UpdateNamespaceOptions{Description: "All orders"})
	if err != nil {
		t.Fatal(err)
	}
	if changed.Description != "All orders" || changed.OwnerEmail != "orders@example.com" || changed.RetentionDays != 7 {
		t.Errorf("a new description left it as %+v", changed)
	}
	for _, step := range []struct{ set, want int }{{30, 30}, {orcher.EngineRetention, 0}} {
		if _, err := client.UpdateNamespace(ctx, name, orcher.UpdateNamespaceOptions{RetentionDays: step.set}); err != nil {
			t.Fatal(err)
		}
		if got, err := client.GetNamespace(ctx, name); err != nil || got.RetentionDays != step.want || got.Description != "All orders" {
			t.Errorf("a retention of %d gave %+v, %v", step.set, got, err)
		}
	}

	var names []string
	for {
		page, err := client.ListNamespaces(ctx, orcher.ListNamespacesOptions{PageSize: 2, Offset: len(names)})
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		for _, n := range page {
			names = append(names, n.Name)
		}
	}
	if !slices.Contains(names, name) || !slices.Contains(names, "default") {
		t.Errorf("the namespaces are %v", names)
	}

	if err := client.DeprecateNamespace(ctx, name); err != nil {
		t.Fatal(err)
	}
	if got, err := client.GetNamespace(ctx, name); err != nil || got.Status != "deprecated" {
		t.Errorf("deprecated, it is %+v, %v", got, err)
	}
	if err := client.DeleteNamespace(ctx, name); err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteNamespace(ctx, "go-none-"+unique()); !errors.As(err, &refused) || refused.Code != orcher.CodeNotFound {
		t.Errorf("deleting one that does not exist: %v", err)
	}
}

func TestANegativeRetentionIsRefused(t *testing.T) {
	client, err := orcher.NewClient(t.Context(), orcher.ClientConfig{ServerURL: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.CreateNamespace(t.Context(), "orders", orcher.CreateNamespaceOptions{RetentionDays: -1}); err == nil || err.Error() != "orcher: CreateNamespaceOptions.RetentionDays is below zero" {
		t.Errorf("creating: %v", err)
	}
	if _, err := client.UpdateNamespace(t.Context(), "orders", orcher.UpdateNamespaceOptions{RetentionDays: -2}); err == nil || err.Error() != "orcher: UpdateNamespaceOptions.RetentionDays is below zero" {
		t.Errorf("updating: %v", err)
	}
}
