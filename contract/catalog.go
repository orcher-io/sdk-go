package main

import (
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	orcher "github.com/orcher-io/sdk-go"
)

// The workflows, tasks and actor of the contract suite, by the names that
// sdk-core's verify/scenarios.json uses. Each workflow returns what it saw.

type none = struct{}

type object = map[string]any

// keyed is the input of what this harness or the worker observes by a key.
type keyed struct {
	Key string `json:"key"`
}

// observed is what the worker saw, by key, for what a client cannot see.
type observed struct {
	mu     sync.Mutex
	counts map[string]int
	lists  map[string][]string
}

var seen = &observed{counts: map[string]int{}, lists: map[string][]string{}}

func (o *observed) count(what, key string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.counts[what+" "+key]++
	return o.counts[what+" "+key]
}

func (o *observed) counted(what, key string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.counts[what+" "+key]
}

func (o *observed) add(what, key, value string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.lists[what+" "+key] = append(o.lists[what+" "+key], value)
}

func (o *observed) added(what, key string) []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.lists[what+" "+key])
}

var echo = orcher.Workflow("echo", func(_ *orcher.WorkflowContext, input object) (object, error) { return input, nil })

// Task failures.

func failing(name, errorType, message string) *orcher.TaskDef[none, none] {
	return orcher.Task(name, func(orcher.TaskContext, none) (none, error) {
		if errorType == "" {
			return none{}, errors.New(message)
		}
		return none{}, orcher.NewApplicationError(errorType, message)
	})
}

var (
	listsCardDeclined = orcher.RetryPolicy{MaxAttempts: 3, NonRetryableErrorTypes: []string{"CardDeclined"}}

	alwaysFail        = failing("always_fail", "", "intentional contract failure").Retry(1)
	alwaysFailRetried = failing("always_fail_retried", "", "intentional contract failure (retried)").Retry(3)
	declineCard       = failing("decline_card", "CardDeclined", "card declined").RetryPolicy(listsCardDeclined)
	throttle          = failing("throttle", "Throttled", "slow down").RetryPolicy(listsCardDeclined)
	closeAccount      = orcher.Task("close_account", func(orcher.TaskContext, none) (none, error) {
		return none{}, orcher.NewNonRetryableError("AccountClosed", "account closed")
	}).Retry(3)

	_ = catches("catch_task_failure", alwaysFail)
	_ = catches("task_retries_exhausted", alwaysFailRetried)
	_ = catches("task_non_retryable_listed", declineCard)
	_ = catches("task_non_retryable_marked", closeAccount)
	_ = catches("task_unlisted_retried", throttle)
	_ = catches("task_failure_type", declineCard)
)

// catches is a workflow that runs a task and returns how it failed.
func catches(name string, task *orcher.TaskDef[none, none]) *orcher.WorkflowDef[none, object] {
	return orcher.Workflow(name, func(ctx *orcher.WorkflowContext, _ none) (object, error) {
		_, err := ctx.ExecuteTask(task, none{}).Get()
		failed, ok := errors.AsType[*orcher.TaskFailedError](err)
		if !ok {
			return object{"caught": false}, err
		}
		return object{
			"caught":     true,
			"task_type":  failed.TaskType,
			"attempts":   failed.Attempts,
			"error_type": failed.ErrorType,
			"cancelled":  failed.Code == orcher.FailureCancelled,
		}, nil
	})
}

// Children.

type number struct {
	N int `json:"n"`
}

type childOutput struct {
	ChildSaw int `json:"child_saw"`
	Doubled  int `json:"doubled"`
}

var contractChild = orcher.Workflow("contract_child", func(_ *orcher.WorkflowContext, n int) (childOutput, error) {
	return childOutput{ChildSaw: n, Doubled: 2 * n}, nil
})

var parentStartsChild = orcher.Workflow("parent_starts_child", func(ctx *orcher.WorkflowContext, input number) (childOutput, error) {
	return ctx.ExecuteChildWorkflow(contractChild, input.N).Get()
})

var failingChild = orcher.Workflow("failing_child", func(*orcher.WorkflowContext, none) (none, error) {
	return none{}, errors.New("intentional child failure")
})

func childFailed(err error) bool {
	_, ok := errors.AsType[*orcher.ChildWorkflowFailedError](err)
	return ok
}

var parentCatchesChildFailure = orcher.Workflow("parent_catches_child_failure", func(ctx *orcher.WorkflowContext, _ none) (object, error) {
	_, err := ctx.ExecuteChildWorkflow(failingChild, none{}).Get()
	return object{"child_failed": childFailed(err)}, nil
})

type attempt struct {
	Attempt int `json:"attempt"`
}

var failsFirstRun = orcher.Workflow("fails_first_run", func(ctx *orcher.WorkflowContext, _ none) (attempt, error) {
	if ctx.Attempt() == 1 {
		return attempt{}, errors.New("intentional failure of the first run")
	}
	return attempt{ctx.Attempt()}, nil
})

var nonRetryableFirstRun = orcher.Workflow("non_retryable_first_run", func(ctx *orcher.WorkflowContext, _ none) (attempt, error) {
	if ctx.Attempt() == 1 {
		return attempt{}, orcher.NewNonRetryableError("OutOfStock", "out of stock, for good")
	}
	return attempt{ctx.Attempt()}, nil
})

var twoAttempts = orcher.RetryPolicy{MaxAttempts: 2, InitialInterval: time.Second}

var parentRetriesChild = orcher.Workflow("parent_retries_child", func(ctx *orcher.WorkflowContext, _ none) (object, error) {
	child, err := ctx.ExecuteChildWorkflow(failsFirstRun, none{}).RetryPolicy(twoAttempts).Get()
	return object{"child_succeeded": err == nil, "child_attempt": child.Attempt}, err
})

var parentNonRetryableChild = orcher.Workflow("parent_non_retryable_child", func(ctx *orcher.WorkflowContext, _ none) (object, error) {
	_, err := ctx.ExecuteChildWorkflow(nonRetryableFirstRun, none{}).RetryPolicy(twoAttempts).Get()
	plain, plainErr := ctx.ExecuteChildWorkflow(failsFirstRun, none{}).RetryPolicy(twoAttempts).Get()
	return object{"non_retryable_child_failed": childFailed(err), "plain_child_attempt": plain.Attempt}, plainErr
})

var parentTwoChildren = orcher.Workflow("parent_two_children_parallel", func(ctx *orcher.WorkflowContext, _ none) (object, error) {
	first := ctx.ExecuteChildWorkflow(contractChild, 10)
	second := ctx.ExecuteChildWorkflow(contractChild, 20)
	a, err := first.Get()
	if err != nil {
		return nil, err
	}
	b, err := second.Get()
	return object{"first": a.Doubled, "second": b.Doubled}, err
})

// Restarts, timers, attempts and failures of a workflow.

type restarts struct {
	Count int `json:"count"`
}

var restartOnce = orcher.Workflow("restart_once", func(ctx *orcher.WorkflowContext, input restarts) (object, error) {
	if input.Count == 0 {
		return nil, ctx.RestartFresh(restarts{1})
	}
	return object{"restarted": true, "count": input.Count}, nil
})

var sleepOnce = orcher.Workflow("sleep_once", func(ctx *orcher.WorkflowContext, _ none) (object, error) {
	return object{"slept": true}, ctx.Sleep(time.Second)
})

var reportAttempt = orcher.Workflow("report_attempt", func(ctx *orcher.WorkflowContext, _ none) (attempt, error) {
	return attempt{ctx.Attempt()}, nil
})

var typedFailure = orcher.Workflow("typed_failure", func(*orcher.WorkflowContext, none) (none, error) {
	return none{}, orcher.NewApplicationError("ContractFailure", "deliberate contract failure")
})

// Values arrive as they were sent.

var echoTask = orcher.Task("echo_task", func(_ orcher.TaskContext, value any) (object, error) {
	return object{"echoed": value}, nil
})

var taskInputRoundtrip = orcher.Workflow("task_input_roundtrip", func(ctx *orcher.WorkflowContext, input object) (object, error) {
	return ctx.ExecuteTask(echoTask, input["value"]).Get()
})

type kind struct {
	Kind string `json:"kind"`
}

var falsyKinds = []string{"zero", "false", "empty_string", "null", "empty_list", "empty_object"}

func falsy(name string) (any, error) {
	i := slices.Index(falsyKinds, name)
	if i < 0 {
		return nil, fmt.Errorf("no falsy value is named %q", name)
	}
	return []any{0, false, "", nil, []any{}, object{}}[i], nil
}

var falsyValue = orcher.Task("falsy_value", func(_ orcher.TaskContext, input kind) (any, error) { return falsy(input.Kind) })

var falsyTaskResults = orcher.Workflow("falsy_task_results", func(ctx *orcher.WorkflowContext, _ none) (object, error) {
	var values []any
	for _, name := range falsyKinds {
		value, err := ctx.ExecuteTask(falsyValue, kind{name}).Get()
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return object{"values": values}, nil
})

var falsyResult = orcher.Workflow("falsy_result", func(_ *orcher.WorkflowContext, input kind) (any, error) { return falsy(input.Kind) })

var listTask = orcher.Task("list_task", func(_ orcher.TaskContext, items []any) ([]any, error) { return items, nil })

var listInput = orcher.Workflow("list_input", func(ctx *orcher.WorkflowContext, items []any) (object, error) {
	received, err := ctx.ExecuteTask(listTask, items).Get()
	return object{"workflow_received": items, "task_received": received}, err
})

type item struct {
	Name  string   `json:"name"`
	Count int      `json:"count"`
	Tags  []string `json:"tags"`
	Gift  bool     `json:"gift"`
}

var severalArgumentsTask = orcher.Task("several_arguments_task", func(_ orcher.TaskContext, input item) (item, error) { return input, nil })

var severalArguments = orcher.Workflow("several_arguments", func(ctx *orcher.WorkflowContext, input item) (object, error) {
	received, err := ctx.ExecuteTask(severalArgumentsTask, input).Get()
	return object{"workflow_received": input, "task_received": received}, err
})

// Events.

var waitForEventEcho = orcher.Workflow("wait_for_event_echo", func(ctx *orcher.WorkflowContext, input keyed) (object, error) {
	activations := seen.count("activation", input.Key)
	received, err := ctx.WaitForEvent[any]("contract_event")
	return object{"received": received, "activations": activations}, err
})

var waitForEventTimeout = orcher.Workflow("wait_for_event_timeout", func(ctx *orcher.WorkflowContext, _ keyed) (object, error) {
	received, arrived, err := ctx.WaitForEventWithTimeout[any]("contract_event", 2*time.Second)
	return object{"received": received, "timed_out": !arrived}, err
})

var childWaitsForEvent = orcher.Workflow("child_waits_for_event", func(ctx *orcher.WorkflowContext, _ none) (any, error) {
	return ctx.WaitForEvent[any]("contract_event")
})

var parentSendsEveryChildAnEvent = orcher.Workflow("parent_sends_every_child_an_event", func(ctx *orcher.WorkflowContext, input struct {
	Children int `json:"children"`
}) (object, error) {
	children := make([]*orcher.ChildWorkflowHandle[any], input.Children)
	for i := range children {
		child, err := ctx.StartChildWorkflow(childWaitsForEvent, none{}).Get()
		if err != nil {
			return nil, err
		}
		children[i] = child
	}
	for i, child := range children {
		if err := child.SendEvent("contract_event", i); err != nil {
			return nil, err
		}
	}
	received := make([]any, len(children))
	for i, child := range children {
		var err error
		if received[i], err = child.Result(); err != nil {
			return nil, err
		}
	}
	return object{"received": received}, nil
})

var childWaitsForThreeEvents = orcher.Workflow("child_waits_for_three_events", func(ctx *orcher.WorkflowContext, _ none) (object, error) {
	var received []any
	for _, name := range []string{"first", "second", "third"} {
		payload, err := ctx.WaitForEvent[any](name)
		if err != nil {
			return nil, err
		}
		received = append(received, payload)
	}
	return object{"received": received}, nil
})

var parentSendsOneChildThreeEvents = orcher.Workflow("parent_sends_one_child_three_events", func(ctx *orcher.WorkflowContext, _ none) (object, error) {
	child, err := ctx.StartChildWorkflow(childWaitsForThreeEvents, none{}).Get()
	if err != nil {
		return nil, err
	}
	for i, name := range []string{"first", "second", "third"} {
		if name == "third" {
			if err := ctx.Sleep(time.Second); err != nil {
				return nil, err
			}
		}
		if err := child.SendEvent(name, i+1); err != nil {
			return nil, err
		}
	}
	return child.Result()
})

// Cancellation.

var cancelCleanup = orcher.Task("cancel_cleanup", func(ctx orcher.TaskContext, _ none) (string, error) {
	// Long enough to heartbeat. Work that starts after the request is cleanup,
	// which the engine lets finish.
	select {
	case <-ctx.Done():
		return "interrupted", nil
	case <-time.After(2500 * time.Millisecond):
		return "cleaned", nil
	}
}).Retry(1)

func says(name, word string) *orcher.TaskDef[none, string] {
	return orcher.Task(name, func(orcher.TaskContext, none) (string, error) { return word, nil }).Retry(1)
}

var cancelReserve, cancelRelease = says("cancel_reserve", "reserved"), says("cancel_release", "released")

// sleepUntilCancelled returns nil once the workflow is told of a cancellation.
func sleepUntilCancelled(ctx *orcher.WorkflowContext) error {
	err := ctx.Sleep(10 * time.Minute)
	if errors.Is(err, orcher.ErrWorkflowCanceled) {
		return nil
	}
	if err == nil {
		err = errors.New("the sleep finished; the cancellation never arrived")
	}
	return err
}

var cancelSleep = orcher.Workflow("cancel_sleep", func(ctx *orcher.WorkflowContext, _ keyed) (string, error) {
	return "slept", ctx.Sleep(10 * time.Minute)
})

var cancelCleanupWorkflow = orcher.Workflow("cancel_cleanup", func(ctx *orcher.WorkflowContext, _ keyed) (object, error) {
	if err := sleepUntilCancelled(ctx); err != nil {
		return nil, err
	}
	cleanup, err := ctx.ExecuteTask(cancelCleanup, none{}).Get()
	return object{"told": ctx.IsCancelRequested(), "cleanup": cleanup}, err
})

var cancelSaga = orcher.Workflow("cancel_saga", func(ctx *orcher.WorkflowContext, _ keyed) (object, error) {
	var saga orcher.Saga
	_, err := saga.AddStep(ctx.ExecuteTask(cancelReserve, none{}).Get).
		WithCompensation(func() (string, error) { return ctx.ExecuteTask(cancelRelease, none{}).Get() }).
		Execute()
	if err != nil {
		return nil, err
	}
	if err := sleepUntilCancelled(ctx); err != nil {
		return nil, err
	}
	compensated, err := saga.Compensate()
	return object{"compensated": compensated}, err
})

var cancelQueued = orcher.Task("cancel_queued", func(orcher.TaskContext, keyed) (string, error) {
	return "ran", nil
}).Retry(3)

// queuedWait is how the wait for the queued task ended.
type queuedWait struct {
	Key  string `json:"key"`
	Wait string `json:"queued_task_wait"`
}

// Its heartbeat is how orcher-verify learns of the wait: a cancelled run has no
// result, and the engine shows none of a task's.
var cancelQueuedCleanup = orcher.Task("cancel_queued_cleanup", func(ctx orcher.TaskContext, input queuedWait) (string, error) {
	return "cleaned", ctx.HeartbeatWithDetails(object{"queued_task_wait": input.Wait})
}).Retry(1)

var cancelQueuedTask = orcher.Workflow("cancel_queued_task", func(ctx *orcher.WorkflowContext, input keyed) (object, error) {
	_, err := ctx.ExecuteTask(cancelQueued, input).Get()
	wait := "completed"
	switch {
	case errors.Is(err, orcher.ErrWorkflowCanceled):
		wait = "cancellation"
	case err != nil:
		wait = "task_failed: " + err.Error()
	}
	if _, err := ctx.ExecuteTask(cancelQueuedCleanup, queuedWait{input.Key, wait}).Get(); err != nil {
		return nil, err
	}
	if wait == "cancellation" {
		return nil, err
	}
	// orcher-verify fails a run that completes.
	return object{"queued_task_wait": wait}, nil
})

// Timeouts and heartbeats.

func seconds(d time.Duration) any {
	if d == 0 {
		return nil
	}
	return math.Round(d.Seconds())
}

var timeoutsEchoTask = orcher.Task("timeouts_echo_task", func(ctx orcher.TaskContext, _ none) (object, error) {
	return object{"heartbeat_secs": seconds(ctx.HeartbeatTimeout())}, nil
})

var taskTimeoutsEcho = orcher.Workflow("task_timeouts_echo", func(ctx *orcher.WorkflowContext, _ none) (object, error) {
	return ctx.ExecuteTask(timeoutsEchoTask, none{}).HeartbeatTimeout(15 * time.Second).Get()
})

type sleeps struct {
	Seconds int `json:"sleep_secs"`
}

var sleepPastHeartbeatTimeout = orcher.Task("sleep_past_heartbeat_timeout", func(ctx orcher.TaskContext, input sleeps) (object, error) {
	runs, limit := seen.count("run", ctx.WorkflowID()), ctx.HeartbeatTimeout()
	d := time.Duration(input.Seconds) * time.Second
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(d):
	}
	return object{"runs": runs, "heartbeat_timeout_given": limit > 0, "outlived_heartbeat_timeout": limit > 0 && d > limit}, nil
})

var outliveHeartbeatTimeout = orcher.Workflow("outlive_heartbeat_timeout", func(ctx *orcher.WorkflowContext, input sleeps) (object, error) {
	return ctx.ExecuteTask(sleepPastHeartbeatTimeout, input).Get()
})

type beats struct {
	Beats    int `json:"beats"`
	Interval int `json:"interval_ms"`
}

var reportProgress = orcher.Task("report_progress", func(ctx orcher.TaskContext, input beats) (object, error) {
	runs, sent := seen.count("run", ctx.WorkflowID()), 0
	for done := 1; done <= input.Beats; done++ {
		if err := ctx.HeartbeatWithDetails(object{"done": done, "of": input.Beats}); err != nil {
			return nil, err
		}
		sent++
		time.Sleep(time.Duration(input.Interval) * time.Millisecond)
	}
	return object{"runs": runs, "beats_sent": sent, "heartbeat_timeout_secs": seconds(ctx.HeartbeatTimeout())}, nil
})

var heartbeatFromCode = orcher.Workflow("heartbeat_from_code", func(ctx *orcher.WorkflowContext, input beats) (object, error) {
	return ctx.ExecuteTask(reportProgress, input).HeartbeatTimeout(2 * time.Second).Get()
})

// Workers that die.

// doomedVariable has the tasks below take their worker's process down.
const doomedVariable = "ORCHER_CONTRACT_DOOMED_WORKER"

const doomedExit = 3

func exitsIfDoomed(name string, attempts int) *orcher.TaskDef[none, object] {
	return orcher.Task(name, func(orcher.TaskContext, none) (object, error) {
		if os.Getenv(doomedVariable) != "" {
			fmt.Fprintf(os.Stderr, "contract: %s is taking its worker down\n", name)
			os.Exit(doomedExit)
		}
		return object{"survived_worker_death": true}, nil
	}).Retry(attempts)
}

var (
	exitIfWorkerDoomed     = exitsIfDoomed("exit_if_worker_doomed", 3)
	exitIfWorkerDoomedOnce = exitsIfDoomed("exit_if_worker_doomed_once", 1)
)

var crashMidTask = orcher.Workflow("crash_mid_task", func(ctx *orcher.WorkflowContext, _ none) (object, error) {
	return ctx.ExecuteTask(exitIfWorkerDoomed, none{}).Get()
})

var taskTimeoutTerminal = orcher.Workflow("task_timeout_terminal", func(ctx *orcher.WorkflowContext, _ none) (object, error) {
	_, err := ctx.ExecuteTask(exitIfWorkerDoomedOnce, none{}).Get()
	failed, ok := errors.AsType[*orcher.TaskFailedError](err)
	if !ok {
		return object{"caught": false}, err
	}
	return object{
		"caught":    true,
		"task_type": failed.TaskType,
		"timed_out": strings.Contains(strings.ToLower(failed.Error()), "timed out"),
	}, nil
})

// Sagas.

func sagaTask(name string, compensates bool, message string) *orcher.TaskDef[keyed, string] {
	return orcher.Task(name, func(_ orcher.TaskContext, input keyed) (string, error) {
		if compensates {
			seen.add("saga", input.Key, name)
		}
		if message != "" {
			return "", errors.New(message)
		}
		return name, nil
	}).Retry(1)
}

var (
	sagaReserve = sagaTask("saga_reserve", false, "")
	sagaCharge  = sagaTask("saga_charge", false, "")
	sagaShip    = sagaTask("saga_ship", false, "the carrier refused the parcel")
	sagaRelease = sagaTask("saga_release", true, "")
	sagaRefund  = sagaTask("saga_refund", true, "the refund was declined")

	sagaCompensationsRan = orcher.Task("saga_compensations_ran", func(_ orcher.TaskContext, input keyed) ([]string, error) {
		return seen.added("saga", input.Key), nil
	}).Retry(1)
)

// sagaTwoSteps takes the steps that both saga workflows start with.
func sagaTwoSteps(ctx *orcher.WorkflowContext, saga *orcher.Saga, key keyed) error {
	for _, step := range []struct {
		do, undo *orcher.TaskDef[keyed, string]
	}{{sagaReserve, sagaRelease}, {sagaCharge, sagaRefund}} {
		_, err := saga.AddStep(ctx.ExecuteTask(step.do, key).Get).
			WithCompensation(func() (string, error) { return ctx.ExecuteTask(step.undo, key).Get() }).
			Name(step.undo.Name()).
			Execute()
		if err != nil {
			return err
		}
	}
	return nil
}

var sagaStepFailure = orcher.Workflow("saga_step_failure", func(ctx *orcher.WorkflowContext, _ none) (object, error) {
	key := keyed{ctx.WorkflowID()}
	var saga orcher.Saga
	if err := sagaTwoSteps(ctx, &saga, key); err != nil {
		return nil, err
	}
	_, err := saga.AddStep(ctx.ExecuteTask(sagaShip, key).Get).Execute()
	result := object{"compensation_failed": false, "failed_compensations": 0}
	if failed, ok := errors.AsType[*orcher.SagaCompensationError](err); ok {
		result = object{"compensation_failed": true, "failed_compensations": len(failed.Failed)}
		err = failed.StepFailure
	}
	result["step_failure_kept"] = err != nil && strings.Contains(err.Error(), "the carrier refused the parcel")
	result["compensations_ran"], err = ctx.ExecuteTask(sagaCompensationsRan, key).Get()
	return result, err
})

var sagaCompensateFailure = orcher.Workflow("saga_compensate_failure", func(ctx *orcher.WorkflowContext, _ none) (object, error) {
	key := keyed{ctx.WorkflowID()}
	var saga orcher.Saga
	if err := sagaTwoSteps(ctx, &saga, key); err != nil {
		return nil, err
	}
	result := object{"compensation_failed": false, "failed_compensations": 0}
	_, err := saga.Compensate()
	if failed, ok := errors.AsType[*orcher.SagaCompensationError](err); ok {
		result = object{"compensation_failed": true, "failed_compensations": len(failed.Failed)}
	}
	result["compensations_ran"], err = ctx.ExecuteTask(sagaCompensationsRan, key).Get()
	return result, err
})

// Code that changes under a run. These are deliberately not deterministic: the
// run is to be held where it is, and nothing is to run twice.

var countedChild = orcher.Workflow("counted_child", func(_ *orcher.WorkflowContext, input keyed) (object, error) {
	seen.count("child run", input.Key)
	return object{"ran": true}, nil
})

var childIDChangesOnReplay = orcher.Workflow("child_id_changes_on_replay", func(ctx *orcher.WorkflowContext, input keyed) (object, error) {
	n := seen.count("activation", input.Key)
	child, err := ctx.ExecuteChildWorkflow(countedChild, input).WorkflowID(fmt.Sprintf("%s-child-%d", input.Key, n)).Get()
	return object{"child": child}, err
})

func replayTask(name string) *orcher.TaskDef[keyed, object] {
	return orcher.Task(name, func(_ orcher.TaskContext, input keyed) (object, error) {
		seen.count(name, input.Key)
		return object{"ran": name}, nil
	}).Retry(1)
}

var replayFirst, replayAdded, replayCounted = replayTask("replay_first"), replayTask("replay_added"), replayTask("replay_counted")

var taskAddedOnReplay = orcher.Workflow("task_added_on_replay", func(ctx *orcher.WorkflowContext, input keyed) (object, error) {
	seen.count("activation", input.Key)
	tasks := []*orcher.TaskDef[keyed, object]{replayFirst, replayCounted}
	if seen.counted("replay_counted", input.Key) > 0 {
		tasks = []*orcher.TaskDef[keyed, object]{replayFirst, replayAdded, replayCounted}
	}
	result := object{}
	for _, task := range tasks {
		got, err := ctx.ExecuteTask(task, input).Get()
		if err != nil {
			return nil, err
		}
		result[task.Name()] = got
	}
	return result, nil
})

type longActivationInput struct {
	Key    string `json:"key"`
	Steps  int    `json:"steps"`
	StepMs int    `json:"step_ms"`
}

var longActivation = orcher.Workflow("long_activation", func(ctx *orcher.WorkflowContext, input longActivationInput) (object, error) {
	seen.count("activation", input.Key)
	for i := range input.Steps {
		_, err := ctx.Execute("long_step", func() (int, error) {
			time.Sleep(time.Duration(input.StepMs) * time.Millisecond)
			seen.add("steps", input.Key, fmt.Sprint(i))
			return i, nil
		})
		if err != nil {
			return nil, err
		}
	}
	return object{"steps": input.Steps}, nil
})

// The actor.

var (
	contractProbe = orcher.Actor("contract_probe")

	_ = contractProbe.SharedOperation("shared_rendezvous", func(ctx orcher.SharedActorContext, _ none) (object, error) {
		// Each waits for a second to have entered, which it does only when the
		// two run at the same time.
		seen.count("entered", ctx.Key())
		deadline := time.Now().Add(5 * time.Second)
		for seen.counted("entered", ctx.Key()) < 2 {
			if time.Now().After(deadline) {
				return object{"observed_concurrent": false}, nil
			}
			time.Sleep(25 * time.Millisecond)
		}
		return object{"observed_concurrent": true}, nil
	})

	exclusive sync.Mutex

	_ = contractProbe.Operation("exclusive_probe", func(orcher.ActorContext, none) (object, error) {
		alone := exclusive.TryLock()
		if alone {
			defer exclusive.Unlock()
		}
		time.Sleep(250 * time.Millisecond)
		return object{"alone": alone}, nil
	})

	_ = contractProbe.SharedOperation("shared_write_attempt", func(ctx orcher.SharedActorContext, _ none) (object, error) {
		// A SharedActorContext has no way to write. The conversion gets around
		// that, so that the engine is what refuses.
		err := orcher.ActorContext(ctx).State().Set("probe", "should-be-rejected")
		return object{"write_rejected": err != nil, "error": fmt.Sprint(err)}, nil
	})

	_ = contractProbe.SharedOperation("echo_argument", func(_ orcher.SharedActorContext, value any) (object, error) {
		return object{"received": value}, nil
	})

	_ = contractProbe.Operation("exclusive_write_roundtrip", func(ctx orcher.ActorContext, input object) (object, error) {
		if err := ctx.State().Set("value", input["value"]); err != nil {
			return nil, err
		}
		read, found, err := ctx.State().Get[any]("value")
		return object{"write_ok": found && read == input["value"], "value": read}, err
	})
)
