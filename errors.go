package orcher

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/orcher-io/sdk-go/internal/core"
	"github.com/orcher-io/sdk-go/internal/proto/client"
	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// ErrWorkflowCanceled is what a workflow's wait returns when the workflow has
// been asked to cancel. It is returned once, by the first wait after the
// request; every later call works as usual, so the workflow can clean up. A
// workflow that then returns it ends as cancelled.
var ErrWorkflowCanceled = errors.New("workflow was canceled")

// ErrTaskCanceled is the cause of a task's context ending because the engine
// asked the task to stop. See context.Cause.
var ErrTaskCanceled = errors.New("task was canceled")

// ApplicationError is a failure a task or workflow names itself, so that a
// retry policy can list it and the code that catches it can tell it apart.
type ApplicationError struct {
	// ErrorType is what RetryPolicy.NonRetryableErrorTypes lists it under.
	ErrorType string
	Message   string
	// NonRetryable says that no retry can succeed.
	NonRetryable bool
}

// NewApplicationError is a failure of a type that a retry policy can name.
func NewApplicationError(errorType, message string) *ApplicationError {
	return &ApplicationError{ErrorType: errorType, Message: message}
}

// NewNonRetryableError is a failure that is never retried, whatever the retry
// policy says.
func NewNonRetryableError(errorType, message string) *ApplicationError {
	return &ApplicationError{ErrorType: errorType, Message: message, NonRetryable: true}
}

func (e *ApplicationError) Error() string { return e.Message }

// RateLimitedError says that a provider refused a task's call over its rate
// limit. The task runs again after the wait, and the attempt is not counted.
type RateLimitedError struct {
	RetryAfter time.Duration
	Message    string
}

// NewRateLimitedError is a provider's refusal that asked to wait retryAfter.
func NewRateLimitedError(retryAfter time.Duration, message string) *RateLimitedError {
	return &RateLimitedError{RetryAfter: retryAfter, Message: message}
}

func (e *RateLimitedError) Error() string {
	return fmt.Sprintf("rate limited by the provider, retry after %v: %s", e.RetryAfter, e.Message)
}

// FailureCode is why a task failed.
type FailureCode string

const (
	FailureUnspecified     FailureCode = "unspecified"
	FailureApplication     FailureCode = "application"
	FailureTimedOut        FailureCode = "timed_out"
	FailureCancelled       FailureCode = "cancelled"
	FailureTerminated      FailureCode = "terminated"
	FailureNonDeterminism  FailureCode = "non_determinism"
	FailurePayloadTooLarge FailureCode = "payload_too_large"
	FailureInvalidCommand  FailureCode = "invalid_command"
)

// failureCode is a failure's code, taken from how its step ended when the
// failure has none.
func failureCode(code kernel.FailureCode, end kernel.End) FailureCode {
	if code != kernel.FailureCode_FAILURE_CODE_UNSPECIFIED {
		if name, known := kernel.FailureCode_name[int32(code)]; known {
			return FailureCode(strings.ToLower(strings.TrimPrefix(name, "FAILURE_CODE_")))
		}
		return FailureUnspecified
	}
	switch end {
	case kernel.End_END_CANCELLED:
		return FailureCancelled
	case kernel.End_END_TIMED_OUT:
		return FailureTimedOut
	case kernel.End_END_TERMINATED:
		return FailureTerminated
	default:
		return FailureUnspecified
	}
}

// TaskFailedError is what a workflow gets from a task that failed for good:
// its retries are used up, or its failure allows none.
type TaskFailedError struct {
	TaskType string
	// Attempts is how many times the task ran.
	Attempts int
	Reason   string
	// ErrorType is the type of the ApplicationError the task returned, if it
	// returned one.
	ErrorType string
	Code      FailureCode
}

func (e *TaskFailedError) Error() string {
	return fmt.Sprintf("task %q failed after %d attempts: %s", e.TaskType, e.Attempts, e.Reason)
}

// ChildWorkflowFailedError is what a workflow gets from a child workflow that
// ended without a result.
type ChildWorkflowFailedError struct {
	WorkflowType string
	WorkflowID   string
	Reason       string
	// Code says how it ended, when it did not fail by itself: cancelled,
	// terminated or timed out.
	Code FailureCode
}

func (e *ChildWorkflowFailedError) Error() string {
	return fmt.Sprintf("child workflow %q (%s) failed: %s", e.WorkflowType, e.WorkflowID, e.Reason)
}

// StepFailedError is what WorkflowContext.Execute returns when its function
// failed. The failure is recorded, so a replay returns the same.
type StepFailedError struct {
	StepName  string
	Reason    string
	ErrorType string
}

func (e *StepFailedError) Error() string {
	return fmt.Sprintf("step %q failed: %s", e.StepName, e.Reason)
}

// panicked is the failure of user code that panicked.
type panicked struct {
	what  string
	value any
}

func (e *panicked) Error() string { return fmt.Sprintf("%s panicked: %v", e.what, e.value) }

// failureOf is err as the protocols carry it.
func failureOf(err error) *kernel.Failure {
	failure := &kernel.Failure{
		Message: err.Error(),
		Code:    kernel.FailureCode_FAILURE_CODE_APPLICATION,
	}
	if application, ok := errors.AsType[*ApplicationError](err); ok {
		failure.ErrorType = application.ErrorType
		failure.NonRetryable = application.NonRetryable
	}
	return failure
}

// rateLimitedFor is how long err asks to wait, when a provider refused a call
// over its rate limit.
func rateLimitedFor(err error) *durationpb.Duration {
	if limited, ok := errors.AsType[*RateLimitedError](err); ok {
		return durationpb.New(limited.RetryAfter)
	}
	return nil
}

// ErrorCode is why a client's call failed.
type ErrorCode string

const (
	CodeWorkflowNotFound        ErrorCode = "WORKFLOW_NOT_FOUND"
	CodeWorkflowAlreadyExists   ErrorCode = "WORKFLOW_ALREADY_EXISTS"
	CodeWorkflowExecutionFailed ErrorCode = "WORKFLOW_EXECUTION_FAILED"
	CodeWorkflowCanceled        ErrorCode = "WORKFLOW_CANCELED"
	CodeWorkflowTerminated      ErrorCode = "WORKFLOW_TERMINATED"
	CodeWorkflowTimeout         ErrorCode = "WORKFLOW_TIMEOUT"
	CodeTimeout                 ErrorCode = "TIMEOUT"
	CodeConnectionFailed        ErrorCode = "CONNECTION_FAILED"
	CodeUnauthenticated         ErrorCode = "UNAUTHENTICATED"
	CodePermissionDenied        ErrorCode = "PERMISSION_DENIED"
	CodeInvalidArgument         ErrorCode = "INVALID_ARGUMENT"
	CodeNotFound                ErrorCode = "NOT_FOUND"
	CodeAlreadyExists           ErrorCode = "ALREADY_EXISTS"
	CodeUnavailable             ErrorCode = "UNAVAILABLE"
	CodeResourceExhausted       ErrorCode = "RESOURCE_EXHAUSTED"
	CodeFailedPrecondition      ErrorCode = "FAILED_PRECONDITION"
	CodeAborted                 ErrorCode = "ABORTED"
	CodeOutOfRange              ErrorCode = "OUT_OF_RANGE"
	CodeUnimplemented           ErrorCode = "UNIMPLEMENTED"
	CodeDataLoss                ErrorCode = "DATA_LOSS"
	CodeInternal                ErrorCode = "INTERNAL"
	CodeUnknown                 ErrorCode = "UNKNOWN"
)

// ClientError is a client's call that failed. A call about a workflow that
// does not exist, or that ended without a result, is a WorkflowError.
type ClientError struct {
	Code    ErrorCode
	Message string
	// Retryable says that the call could succeed if made again.
	Retryable bool
}

func (e *ClientError) Error() string { return "orcher: " + e.Message }

// WorkflowError is what a client gets about a workflow: it failed, was
// cancelled, was terminated or timed out, or it does not exist, or its id is
// taken. Code says which.
type WorkflowError struct {
	Code       ErrorCode
	Message    string
	WorkflowID string
	// RunID is the run the error is about, when there is one: for
	// CodeWorkflowAlreadyExists, the run holding the id.
	RunID string
}

func (e *WorkflowError) Error() string {
	return fmt.Sprintf("orcher: workflow %q: %s", e.WorkflowID, e.Message)
}

// clientFailure is the core's error as this package's.
func clientFailure(failure *client.ClientError, workflowID string) error {
	code := ErrorCode(strings.TrimPrefix(failure.GetCode().String(), "ERROR_CODE_"))
	switch code {
	case CodeWorkflowNotFound, CodeWorkflowAlreadyExists, CodeWorkflowExecutionFailed,
		CodeWorkflowCanceled, CodeWorkflowTerminated, CodeWorkflowTimeout:
		return &WorkflowError{
			Code:       code,
			Message:    failure.GetMessage(),
			WorkflowID: workflowID,
			RunID:      failure.GetRunId(),
		}
	}
	return &ClientError{Code: code, Message: failure.GetMessage(), Retryable: failure.GetRetryable()}
}

// coreFailure is an error of the core library's interface as this package's.
func coreFailure(err error) error {
	encoded, ok := errors.AsType[*core.Error](err)
	if !ok {
		return err
	}
	var failure client.ClientError
	if proto.Unmarshal(encoded.Encoded, &failure) != nil {
		return err
	}
	return clientFailure(&failure, "")
}
