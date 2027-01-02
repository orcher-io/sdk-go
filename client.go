package orcher

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	goruntime "runtime"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/orcher-io/sdk-go/internal/core"
	"github.com/orcher-io/sdk-go/internal/proto/client"
	"github.com/orcher-io/sdk-go/internal/proto/host"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// ClientConfig says where the engine is, and how to reach it. A ServerURL,
// Namespace or APIKey that is left empty comes from the environment.
type ClientConfig struct {
	// ServerURL is where the engine is. The default is the environment
	// variable ORCHER_SERVER_URL, or else http://localhost:50051.
	ServerURL string
	// Namespace is the namespace the client works in. The default is the
	// environment variable ORCHER_NAMESPACE, or else "default".
	Namespace string
	// APIKey is sent with every call. The default is the environment variable
	// ORCHER_API_KEY, or else none. To another machine it is sent only over
	// https, unless the environment variable ORCHER_ALLOW_PLAINTEXT_CREDENTIALS
	// is true when the program starts.
	APIKey string
	// NoAPIKey sends no key, also when ORCHER_API_KEY is set. A program that
	// uses a second engine needs it, to keep the first one's key from that
	// engine. It can't be set together with APIKey.
	NoAPIKey bool
	// OrganizationID names the organization, for an engine that serves
	// several.
	OrganizationID string
	// TLS is TLS beyond what an https URL gives by itself.
	TLS *TLSConfig
	// Encryption encrypts payloads, with the same key as the workers.
	Encryption *Encryption
	// Compression compresses payloads, in the same way as the workers.
	Compression Compression
	// ConnectionTimeout is how long to wait for a connection.
	ConnectionTimeout time.Duration
}

func (c ClientConfig) connection() *host.ConnectOptions {
	return &host.ConnectOptions{
		Url:            orServerURL(c.ServerURL),
		Namespace:      orNamespace(c.Namespace),
		ApiKey:         apiKey(c.APIKey, c.NoAPIKey),
		OrganizationId: c.OrganizationID,
		Tls:            c.TLS.options(),
		ConnectTimeout: runtime.OptionalDuration(c.ConnectionTimeout),
	}
}

// Client starts workflows and works with them. It is safe for use by several
// goroutines, and one is enough for a program.
type Client struct{ connection *core.Client }

// NewClient makes a client. It connects on its first call.
func NewClient(ctx context.Context, config ClientConfig) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if config.NoAPIKey && config.APIKey != "" {
		return nil, errors.New("orcher: ClientConfig has both an APIKey and NoAPIKey")
	}
	seal, err := payloadSeal(config.Encryption, config.Compression)
	if err != nil {
		return nil, fmt.Errorf("orcher: %w", err)
	}
	library, err := coreLibrary()
	if err != nil {
		return nil, err
	}
	connect := config.connection()
	connect.PayloadSeal = seal
	options, err := proto.Marshal(connect)
	if err != nil {
		return nil, err
	}
	connection, err := library.Connect(options)
	if err != nil {
		return nil, coreFailure(err)
	}
	c := &Client{connection}
	// Every call holds the client, so no call runs when it is freed.
	goruntime.AddCleanup(c, func(connection *core.Client) { connection.Free() }, connection)
	return c, nil
}

func orDefault(value, byDefault string) string {
	if value == "" {
		return byDefault
	}
	return value
}

// timeLeft is how long the core library may take over a call, nil when ctx has
// no deadline. It is a second more than ctx has left: ctx ends the call by
// itself, and were both to end it at once, the call would at times fail with the
// library's error in place of context.DeadlineExceeded.
func timeLeft(ctx context.Context) *durationpb.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		return nil
	}
	return durationpb.New(max(time.Until(deadline), 0) + time.Second)
}

// call makes a client call and returns its answer.
func (c *Client) call(ctx context.Context, workflowID string, call *client.ClientCall) (*client.ClientAnswer, error) {
	defer goruntime.KeepAlive(c)
	call.Timeout = timeLeft(ctx)
	data, err := proto.Marshal(call)
	if err != nil {
		return nil, err
	}
	data, err = c.connection.Call(ctx, data)
	if err != nil {
		return nil, coreFailure(err)
	}
	var answer client.ClientAnswer
	if err := proto.Unmarshal(data, &answer); err != nil {
		return nil, fmt.Errorf("orcher: reading the engine's answer: %w", err)
	}
	if failure := answer.GetError(); failure != nil {
		if ctx.Err() != nil && failure.GetCode() == client.ErrorCode_ERROR_CODE_TIMEOUT {
			return nil, ctx.Err()
		}
		return nil, clientFailure(failure, workflowID)
	}
	return &answer, nil
}

// WorkflowIDReusePolicy says what starting a workflow does when its id has
// been used. Left unset, the engine decides: from engine 0.9.0 on it
// is RejectDuplicate, and before that it was AllowDuplicate.
//
// A start that is refused returns a WorkflowError with the code
// CodeWorkflowAlreadyExists and the RunID of the earlier run. The engine knows
// an id for as long as it keeps the run.
type WorkflowIDReusePolicy int

const (
	// AllowDuplicate starts a new run once the earlier one has ended, however
	// it ended.
	AllowDuplicate WorkflowIDReusePolicy = iota + 1
	// AllowDuplicateFailedOnly starts a new run only when the earlier one did
	// not complete: it failed, timed out, was cancelled or was terminated.
	AllowDuplicateFailedOnly
	// RejectDuplicate never uses an id twice.
	RejectDuplicate
	// TerminateIfRunning starts a new run, and first ends the earlier one if it
	// is still running.
	TerminateIfRunning
)

// StartWorkflowOptions says how a workflow starts. A field left at zero takes
// its default.
type StartWorkflowOptions struct {
	// WorkflowID names the workflow. The default is a random UUID. An id of
	// your own, such as an order's, is how a workflow starts only once: see
	// WorkflowIDReusePolicy.
	WorkflowID string
	// TaskQueue is the queue its worker serves. It is required.
	TaskQueue string
	// WorkflowExecutionTimeout is how long the workflow may take in all, its
	// retries and restarts included.
	WorkflowExecutionTimeout time.Duration
	// WorkflowRunTimeout is how long one run of it may take.
	WorkflowRunTimeout time.Duration
	// WorkflowTaskTimeout is how long a worker has to take it one step on.
	WorkflowTaskTimeout time.Duration
	// CronSchedule starts it again and again, such as "0 9 * * *" for every
	// day at nine.
	CronSchedule string
	// RetryPolicy runs it again when it fails. By default it is not retried.
	RetryPolicy *RetryPolicy
	// WorkflowIDReusePolicy says what to do when the id has been used. The
	// default is the engine's, RejectDuplicate from engine 0.9.0 on.
	WorkflowIDReusePolicy WorkflowIDReusePolicy
	// Priority runs it before waiting workflows of a lower priority.
	Priority uint32
}

// StartWorkflow starts a workflow and returns a handle on it. It does not wait
// for the workflow.
func (c *Client) StartWorkflow[I, O any](ctx context.Context, workflow *WorkflowDef[I, O], input I, options StartWorkflowOptions) (*WorkflowHandle[O], error) {
	name := workflow.definition.name
	if options.TaskQueue == "" {
		return nil, runtime.Named("workflow", name, errors.New("StartWorkflowOptions needs a TaskQueue"))
	}
	data, err := runtime.Encode(input)
	if err != nil {
		return nil, runtime.Named("the input of workflow", name, err)
	}
	start := &client.StartWorkflow{
		WorkflowId:       orDefault(options.WorkflowID, newID()),
		WorkflowType:     name,
		TaskQueue:        options.TaskQueue,
		Input:            data,
		ExecutionTimeout: runtime.OptionalDuration(options.WorkflowExecutionTimeout),
		RunTimeout:       runtime.OptionalDuration(options.WorkflowRunTimeout),
		TaskTimeout:      runtime.OptionalDuration(options.WorkflowTaskTimeout),
		CronSchedule:     options.CronSchedule,
		IdReusePolicy:    client.IdReusePolicy(options.WorkflowIDReusePolicy),
		Priority:         options.Priority,
	}
	if options.RetryPolicy != nil {
		start.RetryPolicy = options.RetryPolicy.client()
	}
	answer, err := c.call(ctx, start.WorkflowId, &client.ClientCall{Call: &client.ClientCall_StartWorkflow{StartWorkflow: start}})
	if err != nil {
		return nil, err
	}
	ref := answer.GetStarted().GetWorkflow()
	return &WorkflowHandle[O]{client: c, workflowID: ref.GetWorkflowId(), runID: ref.GetRunId()}, nil
}

// GetWorkflowHandle is a handle on a workflow that was started before, or
// elsewhere. It makes no call, so it does not say whether the workflow exists.
func (c *Client) GetWorkflowHandle[I, O any](_ *WorkflowDef[I, O], workflowID string) *WorkflowHandle[O] {
	return &WorkflowHandle[O]{client: c, workflowID: workflowID}
}

// WorkflowHandle works with a workflow that returns an O.
type WorkflowHandle[O any] struct {
	client     *Client
	workflowID string
	runID      string
}

// WorkflowID is the workflow's id.
func (h *WorkflowHandle[O]) WorkflowID() string { return h.workflowID }

// RunID is the run the handle is for, or empty for the latest.
func (h *WorkflowHandle[O]) RunID() string { return h.runID }

func (h *WorkflowHandle[O]) ref() *client.WorkflowRef {
	return &client.WorkflowRef{WorkflowId: h.workflowID, RunId: h.runID}
}

// Result waits for the workflow to end and returns its result, for as long as
// ctx allows. A workflow that ended without a result returns a WorkflowError.
func (h *WorkflowHandle[O]) Result(ctx context.Context) (O, error) {
	var zero O
	wait := &client.WaitForResult{Workflow: h.ref(), Wait: timeLeft(ctx)}
	answer, err := h.client.call(ctx, h.workflowID, &client.ClientCall{Call: &client.ClientCall_WaitForResult{WaitForResult: wait}})
	if err != nil {
		return zero, err
	}
	result, err := runtime.Decode[O](answer.GetResult().GetValue())
	if err != nil {
		return zero, runtime.Named("the result of workflow", h.workflowID, err)
	}
	return result, nil
}

// WorkflowStatus is where a workflow is.
type WorkflowStatus int

const (
	StatusRunning WorkflowStatus = iota + 1
	StatusCompleted
	StatusFailed
	StatusCancelled
	StatusTerminated
	StatusTimedOut
	StatusRestartedFresh
	// StatusReset is a run that was reset. The workflow goes on in a new run.
	StatusReset
	// StatusPending is a run that no worker has taken yet.
	StatusPending
	// StatusUnknown is a status that this version of the SDK does not know.
	StatusUnknown
)

func (s WorkflowStatus) String() string {
	names := [...]string{"UNSPECIFIED", "RUNNING", "COMPLETED", "FAILED", "CANCELLED", "TERMINATED", "TIMED_OUT", "RESTARTED_FRESH", "RESET", "PENDING", "UNKNOWN"}
	if s < 0 || int(s) >= len(names) {
		return names[0]
	}
	return names[s]
}

// Status is where the workflow is now.
func (h *WorkflowHandle[O]) Status(ctx context.Context) (WorkflowStatus, error) {
	answer, err := h.client.call(ctx, h.workflowID, &client.ClientCall{Call: &client.ClientCall_GetStatus{GetStatus: &client.GetStatus{Workflow: h.ref()}}})
	if err != nil {
		return 0, err
	}
	return WorkflowStatus(answer.GetStatus()), nil
}

// SendEvent sends the workflow an event, which it takes with
// WorkflowContext.WaitForEvent. An event that comes before the workflow waits
// for it is kept.
func (h *WorkflowHandle[O]) SendEvent(ctx context.Context, eventName string, value any) error {
	data, err := runtime.Encode(value)
	if err != nil {
		return runtime.Named("the event", eventName, err)
	}
	_, err = h.client.call(ctx, h.workflowID, &client.ClientCall{Call: &client.ClientCall_SendEvent{SendEvent: &client.SendEvent{
		Workflow:  h.ref(),
		EventName: eventName,
		Payload:   data,
	}}})
	return err
}

// Query asks the workflow a question and returns the answer.
func (h *WorkflowHandle[O]) Query[A, R any](ctx context.Context, query *QueryDef[A, R], args A) (R, error) {
	name := query.definition.name
	return ask[A, R](ctx, h.client, h.workflowID, "query", name, args, func(data []byte) *client.ClientCall {
		return &client.ClientCall{Call: &client.ClientCall_Query{Query: &client.Query{Workflow: h.ref(), QueryName: name, Args: data}}}
	})
}

// Update asks the workflow to change its state, and returns what its handler
// returned. It waits until the workflow has made the change.
func (h *WorkflowHandle[O]) Update[A, R any](ctx context.Context, update *UpdateDef[A, R], args A) (R, error) {
	return h.UpdateWithOptions(ctx, update, args, UpdateOptions{})
}

// UpdateOptions says how a workflow is asked to change its state. A field left
// at zero takes its default.
type UpdateOptions struct {
	// UpdateID names the update. The default is a new ID for each call.
	//
	// From engine 0.9.0 on, the handler runs once for an ID: a call under the
	// ID of an update that still waits for its answer joins it, and one under
	// the ID of an answered update gets that answer, also once the run has
	// ended. A run that restarted fresh gives the answers of the run before it
	// for 10 minutes.
	//
	// Older engines only let a call join an update that still waits. Once it
	// is answered, or its caller has gone, asking again can run the handler
	// again. Before 0.8.0, only calls that reach the same engine join.
	UpdateID string
}

// UpdateWithOptions is Update with options.
func (h *WorkflowHandle[O]) UpdateWithOptions[A, R any](ctx context.Context, update *UpdateDef[A, R], args A, options UpdateOptions) (R, error) {
	name := update.definition.name
	return ask[A, R](ctx, h.client, h.workflowID, "update", name, args, func(data []byte) *client.ClientCall {
		return &client.ClientCall{Call: &client.ClientCall_Update{Update: &client.Update{
			Workflow:   h.ref(),
			UpdateName: name,
			Args:       data,
			UpdateId:   options.UpdateID,
		}}}
	})
}

func ask[A, R any](ctx context.Context, c *Client, workflowID, what, name string, args A, call func([]byte) *client.ClientCall) (R, error) {
	var zero R
	data, err := runtime.Encode(args)
	if err != nil {
		return zero, runtime.Named("the argument of "+what, name, err)
	}
	answer, err := c.call(ctx, workflowID, call(data))
	if err != nil {
		return zero, err
	}
	value, err := runtime.Decode[R](answer.GetValue())
	if err != nil {
		return zero, runtime.Named("the answer of "+what, name, err)
	}
	return value, nil
}

// CancelOptions says how a workflow is asked to cancel.
type CancelOptions struct {
	// CleanupTimeout is how long the workflow may clean up for before the
	// engine terminates it. By default there is no limit.
	CleanupTimeout time.Duration
}

// Cancel asks the workflow to cancel. Its next wait returns
// ErrWorkflowCanceled, and it may clean up before it ends.
func (h *WorkflowHandle[O]) Cancel(ctx context.Context) error {
	return h.CancelWithOptions(ctx, CancelOptions{})
}

// CancelWithOptions is Cancel with options.
func (h *WorkflowHandle[O]) CancelWithOptions(ctx context.Context, options CancelOptions) error {
	if options.CleanupTimeout < 0 {
		return fmt.Errorf("orcher: CleanupTimeout must not be negative, got %v", options.CleanupTimeout)
	}
	_, err := h.client.call(ctx, h.workflowID, &client.ClientCall{Call: &client.ClientCall_Cancel{Cancel: &client.Cancel{
		Workflow:       h.ref(),
		CleanupTimeout: runtime.OptionalDuration(options.CleanupTimeout),
	}}})
	return err
}

// Terminate ends the workflow at once, with no chance to clean up.
func (h *WorkflowHandle[O]) Terminate(ctx context.Context, reason string) error {
	_, err := h.client.call(ctx, h.workflowID, &client.ClientCall{Call: &client.ClientCall_Terminate{Terminate: &client.Terminate{
		Workflow: h.ref(),
		Reason:   reason,
	}}})
	return err
}

// newID is a UUID from the system's randomness, for use outside a workflow.
func newID() string {
	var seed [32]byte
	_, _ = rand.Read(seed[:]) // never fails
	return runtime.NewRandom(seed[:]).UUID()
}
