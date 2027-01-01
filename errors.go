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
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// ErrWorkflowCanceled is what a workflow's wait returns when the workflow has
// been asked to cancel. It is returned once, by the first wait after the
// request; every later call works as usual, so the workflow can clean up. A
// workflow that then returns it ends as cancelled.
var ErrWorkflowCanceled = runtime.ErrCanceled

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
// does not exist, or that ended without a result, is a WorkflowError. An update
// or an actor's operation whose own code failed has an error of its own.
type ClientError struct {
	Code    ErrorCode
	Message string
	// Retryable says that the call could succeed if made again.
	Retryable bool
	// errorType is for the errors that updateFailure and operationFailure make.
	errorType string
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
	return &ClientError{Code: code, Message: failure.GetMessage(), Retryable: failure.GetRetryable(), errorType: failure.GetErrorType()}
}

// UpdateRejectedError is what WorkflowHandle.Update returns when the workflow
// refused the update before it ran any of the handler: it has no such update, or
// cannot read its argument. Nothing changed.
type UpdateRejectedError struct {
	WorkflowID string
	UpdateName string
	Message    string
	ErrorType  string
}

func (e *UpdateRejectedError) Error() string {
	return fmt.Sprintf("orcher: workflow %q rejected update %q: %s", e.WorkflowID, e.UpdateName, e.Message)
}

// UpdateFailedError is what WorkflowHandle.Update returns when the update's
// handler failed. What the handler changed before it failed stays changed. An
// engine that does not tell a refused update apart reports that as one too.
type UpdateFailedError struct {
	WorkflowID string
	UpdateName string
	// Message is the handler's own.
	Message string
	// ErrorType is the type of the ApplicationError the handler returned, if it
	// returned one and the engine passes it on.
	ErrorType string
}

func (e *UpdateFailedError) Error() string {
	return fmt.Sprintf("orcher: update %q of workflow %q failed: %s", e.UpdateName, e.WorkflowID, e.Message)
}

// ActorOperationFailedError is what ActorRef.Invoke and ActorRef.Send return
// when the operation's own code failed. An operation that timed out or was
// cancelled is a ClientError.
type ActorOperationFailedError struct {
	ActorName string
	Key       string
	Operation string
	// Message is the operation's own.
	Message string
	// ErrorType is the type of the ApplicationError the operation returned, if
	// it returned one and the engine passes it on.
	ErrorType string
}

func (e *ActorOperationFailedError) Error() string {
	return fmt.Sprintf("orcher: operation %q of actor %q (%s) failed: %s", e.Operation, e.ActorName, e.Key, e.Message)
}

// These codes come with an error type of their own, so no ClientError that a
// program gets has them.
const (
	codeUpdateRejected       ErrorCode = "UPDATE_REJECTED"
	codeUpdateFailed         ErrorCode = "UPDATE_FAILED"
	codeActorOperationFailed ErrorCode = "ACTOR_OPERATION_FAILED"
)

// updateFailure is the error of a call to an update.
func updateFailure(err error, workflowID, name string) error {
	if failed, ok := errors.AsType[*ClientError](err); ok {
		switch failed.Code {
		case codeUpdateRejected:
			return &UpdateRejectedError{WorkflowID: workflowID, UpdateName: name, Message: failed.Message, ErrorType: failed.errorType}
		case codeUpdateFailed:
			return &UpdateFailedError{WorkflowID: workflowID, UpdateName: name, Message: failed.Message, ErrorType: failed.errorType}
		}
	}
	return err
}

// operationFailure is the error of a call to an actor.
func operationFailure(err error, actor, key, operation string) error {
	if failed, ok := errors.AsType[*ClientError](err); ok && failed.Code == codeActorOperationFailed {
		return &ActorOperationFailedError{ActorName: actor, Key: key, Operation: operation, Message: failed.Message, ErrorType: failed.errorType}
	}
	if failed, ok := errors.AsType[*WorkflowError](err); ok {
		// The core has one kind of error for all code that timed out or was
		// cancelled.
		return &ClientError{Code: failed.Code, Message: failed.Message}
	}
	return err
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
