package orcher

import (
	"context"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/orcher-io/sdk-go/internal/proto/client"
)

// WorkflowSummary is a run of a workflow as lists report it.
type WorkflowSummary struct {
	WorkflowID   string
	RunID        string
	WorkflowType string
	TaskQueue    string
	Namespace    string
	Status       WorkflowStatus
	StartTime    time.Time
	// CloseTime is when it ended. It is zero while it runs.
	CloseTime time.Time
	// ExecutionDuration is how long it ran, once it ended.
	ExecutionDuration time.Duration
	// JournalLength is how many entries its history has.
	JournalLength int64
	// ParentWorkflowID and ParentRunID are its parent, for a child workflow.
	ParentWorkflowID, ParentRunID string
	Labels, Annotations           map[string]string
	Tags                          []string
	StartedBy                     string
	Attempt                       int
	CronSchedule                  string
}

func summaryOf(s *client.WorkflowSummary) WorkflowSummary {
	return WorkflowSummary{
		WorkflowID:        s.GetWorkflow().GetWorkflowId(),
		RunID:             s.GetWorkflow().GetRunId(),
		WorkflowType:      s.GetWorkflowType(),
		TaskQueue:         s.GetTaskQueue(),
		Namespace:         s.GetNamespace(),
		Status:            WorkflowStatus(s.GetStatus()),
		StartTime:         timeOf(s.GetStartTime()),
		CloseTime:         timeOf(s.GetCloseTime()),
		ExecutionDuration: s.GetExecutionDuration().AsDuration(),
		JournalLength:     s.GetJournalLength(),
		ParentWorkflowID:  s.GetParent().GetWorkflow().GetWorkflowId(),
		ParentRunID:       s.GetParent().GetWorkflow().GetRunId(),
		Labels:            s.GetLabels(),
		Annotations:       s.GetAnnotations(),
		Tags:              s.GetTags(),
		StartedBy:         s.GetStartedBy(),
		Attempt:           int(s.GetAttempt()),
		CronSchedule:      s.GetCronSchedule(),
	}
}

func timeOf(t *timestamppb.Timestamp) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.AsTime()
}

// WorkflowDescription is a run in full: its summary, how much it waits for, and
// what it runs under.
type WorkflowDescription struct {
	WorkflowSummary
	PendingTasks, PendingTimers, PendingEvents int
	// ExecutionTimeout, RunTimeout and TaskTimeout are as in
	// StartWorkflowOptions. One is zero when there is none or the engine does
	// not say; as of 0.7.15 it says nothing of these or of RetryPolicy.
	ExecutionTimeout, RunTimeout, TaskTimeout time.Duration
	// RetryPolicy is nil when there is none or the engine does not say.
	RetryPolicy *RetryPolicy
}

// Describe says how the workflow is doing.
func (h *WorkflowHandle[O]) Describe(ctx context.Context) (*WorkflowDescription, error) {
	answer, err := h.client.call(ctx, h.workflowID, &client.ClientCall{Call: &client.ClientCall_Describe{Describe: &client.Describe{Workflow: h.ref()}}})
	if err != nil {
		return nil, err
	}
	d := answer.GetDescription()
	description := &WorkflowDescription{
		WorkflowSummary:  summaryOf(d.GetSummary()),
		PendingTasks:     int(d.GetPendingTasks()),
		PendingTimers:    int(d.GetPendingTimers()),
		PendingEvents:    int(d.GetPendingEvents()),
		ExecutionTimeout: d.GetConfig().GetExecutionTimeout().AsDuration(),
		RunTimeout:       d.GetConfig().GetRunTimeout().AsDuration(),
		TaskTimeout:      d.GetConfig().GetTaskTimeout().AsDuration(),
	}
	if policy := d.GetConfig().GetRetryPolicy(); policy != nil {
		description.RetryPolicy = &RetryPolicy{
			MaxAttempts:            int(policy.GetMaxAttempts()),
			InitialInterval:        policy.GetInitialInterval().AsDuration(),
			MaxInterval:            policy.GetMaxInterval().AsDuration(),
			BackoffCoefficient:     policy.GetBackoffCoefficient(),
			NonRetryableErrorTypes: policy.GetNonRetryableErrors(),
		}
		if policy.GetMaxAttempts() == 0 {
			description.RetryPolicy.MaxAttempts = Unlimited
		}
	}
	return description, nil
}

// Reset runs the workflow again from an entry of its history, whose number is
// targetEventID: what came up to it is kept and what came after is not. It
// returns the id of the new run. A handle from StartWorkflow stays on the old
// one; use Client.GetWorkflowHandle for the new.
func (h *WorkflowHandle[O]) Reset(ctx context.Context, targetEventID int64, reason string) (runID string, err error) {
	answer, err := h.client.call(ctx, h.workflowID, &client.ClientCall{Call: &client.ClientCall_Reset_{Reset_: &client.Reset{
		Workflow: h.ref(),
		EventId:  targetEventID,
		Reason:   reason,
	}}})
	if err != nil {
		return "", err
	}
	return answer.GetResetTo().GetRunId(), nil
}

// ForRun is a handle on one run of the workflow, in place of the latest.
func (h *WorkflowHandle[O]) ForRun(runID string) *WorkflowHandle[O] {
	return &WorkflowHandle[O]{client: h.client, workflowID: h.workflowID, runID: runID}
}

// ListOrder is the order of a list of workflows.
type ListOrder int

const (
	// StartTimeAscending has the first started first.
	StartTimeAscending ListOrder = iota + 1
	// StartTimeDescending has the last started first. It is the default.
	StartTimeDescending
	// CloseTimeAscending has the first ended first.
	CloseTimeAscending
	// CloseTimeDescending has the last ended first.
	CloseTimeDescending
)

// ListWorkflowsOptions says which workflows to list. A field left at zero
// leaves none out.
type ListWorkflowsOptions struct {
	WorkflowType string
	TaskQueue    string
	// Statuses lists those in any of these. An engine before 0.7.16 uses only
	// the first.
	Statuses []WorkflowStatus
	// Order is StartTimeDescending by default. An engine before 0.7.16 knows no
	// other.
	Order ListOrder
	// PageSize is at most how many a page has. The default is the engine's.
	PageSize int
	// PageToken is the NextPageToken of the page before.
	PageToken []byte
}

// WorkflowPage is a part of a list of workflows.
type WorkflowPage struct {
	Workflows []WorkflowSummary
	// NextPageToken is for the next page. It is empty on the last.
	NextPageToken []byte
}

// ListWorkflows lists the namespace's workflows, a page at a time.
func (c *Client) ListWorkflows(ctx context.Context, options ListWorkflowsOptions) (*WorkflowPage, error) {
	list := &client.ListWorkflows{
		PageSize:     int32(options.PageSize),
		PageToken:    options.PageToken,
		WorkflowType: options.WorkflowType,
		TaskQueue:    options.TaskQueue,
		Order:        client.ListOrder(options.Order),
	}
	for _, status := range options.Statuses {
		list.Statuses = append(list.Statuses, client.WorkflowStatus(status))
	}
	return c.page(ctx, &client.ClientCall{Call: &client.ClientCall_ListWorkflows{ListWorkflows: list}})
}

// SearchWorkflowsOptions is which page of a search to return.
type SearchWorkflowsOptions struct {
	// PageSize is at most how many a page has. The default is the engine's.
	PageSize int
	// PageToken is the NextPageToken of the page before.
	PageToken []byte
}

// SearchWorkflows lists the workflows that a query matches, in the engine's
// search syntax, a page at a time.
func (c *Client) SearchWorkflows(ctx context.Context, query string, options SearchWorkflowsOptions) (*WorkflowPage, error) {
	return c.page(ctx, &client.ClientCall{Call: &client.ClientCall_SearchWorkflows{SearchWorkflows: &client.SearchWorkflows{
		Query:     query,
		PageSize:  int32(options.PageSize),
		PageToken: options.PageToken,
	}}})
}

func (c *Client) page(ctx context.Context, call *client.ClientCall) (*WorkflowPage, error) {
	answer, err := c.call(ctx, "", call)
	if err != nil {
		return nil, err
	}
	page := &WorkflowPage{NextPageToken: answer.GetPage().GetNextPageToken()}
	for _, summary := range answer.GetPage().GetWorkflows() {
		page.Workflows = append(page.Workflows, summaryOf(summary))
	}
	return page, nil
}
