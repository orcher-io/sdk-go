package orcher

import (
	"cmp"
	"context"
	"errors"
	"math"
	"time"

	"github.com/orcher-io/sdk-go/internal/proto/client"
)

// EngineRetention, as UpdateNamespaceOptions.RetentionDays, makes a namespace
// follow the engine's own retention period again.
const EngineRetention = -1

// Namespace keeps workflows, actors and their workers apart from those of
// other namespaces.
type Namespace struct {
	Name string
	// Status is "active", "deprecated" or "deleted".
	Status string
	// Description says what the namespace is for.
	Description string
	// OwnerEmail is who owns it.
	OwnerEmail string
	// RetentionDays is how many days a workflow is kept once it has ended. It
	// is 0 when the engine's own period applies.
	RetentionDays int
	// CreatedAt and UpdatedAt are zero if the engine does not say.
	CreatedAt, UpdatedAt time.Time
}

// CreateNamespaceOptions is what a new namespace is given besides its name. A
// field left at zero takes its default.
type CreateNamespaceOptions struct {
	// Description says what the namespace is for.
	Description string
	// OwnerEmail is who owns it.
	OwnerEmail string
	// RetentionDays is how many days a workflow is kept once it has ended. The
	// default is the engine's own period.
	RetentionDays int
}

// CreateNamespace makes a namespace. A namespace must exist before a workflow
// starts in it.
func (c *Client) CreateNamespace(ctx context.Context, name string, options CreateNamespaceOptions) (*Namespace, error) {
	if options.RetentionDays < 0 {
		return nil, errors.New("orcher: CreateNamespaceOptions.RetentionDays is below zero")
	}
	create := &client.CreateNamespace{
		Name:        name,
		Description: options.Description,
		OwnerEmail:  options.OwnerEmail,
	}
	if options.RetentionDays > 0 {
		create.RetentionDays = days(options.RetentionDays)
	}
	return c.namespace(ctx, &client.ClientCall{Call: &client.ClientCall_CreateNamespace{CreateNamespace: create}})
}

// GetNamespace looks a namespace up by its name.
func (c *Client) GetNamespace(ctx context.Context, name string) (*Namespace, error) {
	return c.namespace(ctx, &client.ClientCall{Call: &client.ClientCall_GetNamespace{GetNamespace: &client.GetNamespace{Name: name}}})
}

// ListNamespacesOptions is which of the namespaces to list.
type ListNamespacesOptions struct {
	// PageSize is at most how many to return. The default is 100.
	PageSize int
	// Offset is how many to pass over first.
	Offset int
}

// ListNamespaces lists the engine's namespaces, a page at a time.
func (c *Client) ListNamespaces(ctx context.Context, options ListNamespacesOptions) ([]Namespace, error) {
	answer, err := c.call(ctx, "", &client.ClientCall{Call: &client.ClientCall_ListNamespaces{ListNamespaces: &client.ListNamespaces{
		PageSize:   int32(cmp.Or(options.PageSize, 100)),
		PageOffset: int32(options.Offset),
	}}})
	if err != nil {
		return nil, err
	}
	var namespaces []Namespace
	for _, n := range answer.GetNamespaces().GetNamespaces() {
		namespaces = append(namespaces, *namespaceOf(n))
	}
	return namespaces, nil
}

// UpdateNamespaceOptions is what to change about a namespace. A field left at
// zero stays as it is.
type UpdateNamespaceOptions struct {
	Description string
	OwnerEmail  string
	// RetentionDays is how many days a workflow is kept once it has ended, or
	// EngineRetention for the engine's own period.
	RetentionDays int
}

// UpdateNamespace changes a namespace and returns it as it is then.
func (c *Client) UpdateNamespace(ctx context.Context, name string, options UpdateNamespaceOptions) (*Namespace, error) {
	update := &client.UpdateNamespace{
		Name:        name,
		Description: options.Description,
		OwnerEmail:  options.OwnerEmail,
	}
	switch {
	case options.RetentionDays > 0:
		update.RetentionDays = days(options.RetentionDays)
	case options.RetentionDays == EngineRetention:
		update.RetentionDays = days(0)
	case options.RetentionDays < 0:
		return nil, errors.New("orcher: UpdateNamespaceOptions.RetentionDays is below zero")
	}
	return c.namespace(ctx, &client.ClientCall{Call: &client.ClientCall_UpdateNamespace{UpdateNamespace: update}})
}

// DeprecateNamespace stops new workflows starting in a namespace. Those that
// run go on.
func (c *Client) DeprecateNamespace(ctx context.Context, name string) error {
	_, err := c.call(ctx, "", &client.ClientCall{Call: &client.ClientCall_DeprecateNamespace{DeprecateNamespace: &client.DeprecateNamespace{Name: name}}})
	return err
}

// DeleteNamespace deletes a namespace. The engine keeps it, marked deleted.
func (c *Client) DeleteNamespace(ctx context.Context, name string) error {
	_, err := c.call(ctx, "", &client.ClientCall{Call: &client.ClientCall_DeleteNamespace{DeleteNamespace: &client.DeleteNamespace{Name: name}}})
	return err
}

// days leaves it to the engine to refuse a period that is too long.
func days(n int) *int32 { return new(int32(min(n, math.MaxInt32))) }

func (c *Client) namespace(ctx context.Context, call *client.ClientCall) (*Namespace, error) {
	answer, err := c.call(ctx, "", call)
	if err != nil {
		return nil, err
	}
	return namespaceOf(answer.GetNamespace()), nil
}

func namespaceOf(n *client.Namespace) *Namespace {
	return &Namespace{
		Name:          n.GetName(),
		Status:        n.GetStatus(),
		Description:   n.GetDescription(),
		OwnerEmail:    n.GetOwnerEmail(),
		RetentionDays: int(n.GetRetentionDays()),
		CreatedAt:     timeOf(n.GetCreatedAt()),
		UpdatedAt:     timeOf(n.GetUpdatedAt()),
	}
}
