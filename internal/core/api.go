package core

import (
	"context"
	"errors"
	"fmt"
)

// API is the core library's own functions: worker hosts and clients. Every
// message crosses as its encoded bytes.
type API struct {
	lib *Library

	hostStart          func(runtime uintptr, id uint64, options *byte, length uintptr) int32
	hostFree           func(host uintptr)
	hostShutdown       func(host uintptr, id uint64) int32
	nextActivation     func(host uintptr, id uint64) int32
	nextTask           func(host uintptr, id uint64) int32
	completeActivation func(host uintptr, id uint64, result *byte, length uintptr) int32
	completeTask       func(host uintptr, id uint64, outcome *byte, length uintptr) int32
	taskCancelled      func(host uintptr, id uint64, token *byte, length uintptr) int32
	heartbeat          func(host uintptr, heartbeat *byte, length uintptr, out *buffer) int64
	appendStream       func(host uintptr, id uint64, append *byte, length uintptr) int32
	nextActor          func(host uintptr, id uint64) int32
	completeActor      func(host uintptr, id uint64, result *byte, length uintptr) int32
	getState           func(host uintptr, id uint64, call *byte, length uintptr) int32
	setState           func(host uintptr, id uint64, call *byte, length uintptr) int32
	deleteState        func(host uintptr, id uint64, call *byte, length uintptr) int32
	listStateKeys      func(host uintptr, id uint64, call *byte, length uintptr) int32
	checkpoint         func(host uintptr, progress *byte, length uintptr, out *buffer) int64
	wireMetrics        func(host uintptr, out *buffer) int64

	clientConnect func(runtime uintptr, options *byte, length uintptr, client *uintptr, failure *buffer) int64
	clientFree    func(client uintptr)
	clientCall    func(client uintptr, id uint64, call *byte, length uintptr) int32

	replayWhole   func(recorded *byte, length uintptr, out *buffer) int64
	replayResolve func(recorded *byte, length uintptr, namespace *byte, namespaceLength uintptr, out *buffer) int64
	replayCheck   func(recorded *byte, length uintptr, result *byte, resultLength uintptr, out *buffer) int64
	logNext       func(runtime uintptr, id uint64) int32
	logLevel      func(level int32) int32
}

// buffer is the library's OrcherBytes, field for field.
type buffer struct {
	ptr, len uintptr
}

// Open loads the core library in image and starts its runtime.
func Open(image []byte) (*API, error) {
	lib, err := Load(image)
	if err != nil {
		return nil, err
	}
	a := &API{lib: lib}
	for _, f := range []struct {
		name string
		fn   any
	}{
		{"orcher_host_start", &a.hostStart},
		{"orcher_host_free", &a.hostFree},
		{"orcher_host_shutdown", &a.hostShutdown},
		{"orcher_host_next_activation", &a.nextActivation},
		{"orcher_host_next_task", &a.nextTask},
		{"orcher_host_complete_activation", &a.completeActivation},
		{"orcher_host_complete_task", &a.completeTask},
		{"orcher_host_task_cancelled", &a.taskCancelled},
		{"orcher_host_heartbeat", &a.heartbeat},
		{"orcher_host_append_stream", &a.appendStream},
		{"orcher_host_next_actor_operation", &a.nextActor},
		{"orcher_host_complete_actor_operation", &a.completeActor},
		{"orcher_host_get_state", &a.getState},
		{"orcher_host_set_state", &a.setState},
		{"orcher_host_delete_state", &a.deleteState},
		{"orcher_host_list_state_keys", &a.listStateKeys},
		{"orcher_host_checkpoint_activation", &a.checkpoint},
		{"orcher_host_wire_metrics", &a.wireMetrics},
		{"orcher_client_connect", &a.clientConnect},
		{"orcher_client_free", &a.clientFree},
		{"orcher_client_call", &a.clientCall},
		{"orcher_replay_carries_whole_journal", &a.replayWhole},
		{"orcher_replay_resolve", &a.replayResolve},
		{"orcher_replay_check", &a.replayCheck},
		{"orcher_log_next", &a.logNext},
		{"orcher_log_level", &a.logLevel},
	} {
		if err := lib.Bind(f.name, f.fn); err != nil {
			return nil, err
		}
	}
	return a, nil
}

// answered is the outcome of a call that did not wait.
func (a *API) answered(status int64, out buffer) ([]byte, error) {
	data := a.lib.take(out.ptr, out.len)
	if status != statusOK {
		return nil, &Error{Status: status, Encoded: data}
	}
	return data, nil
}

// Host is a running worker host.
type Host struct {
	api    *API
	handle uintptr
}

// StartHost starts a worker host with an encoded HostOptions.
func (a *API) StartHost(ctx context.Context, options []byte) (*Host, error) {
	answer, err := a.lib.Call(ctx, func(id uint64) int32 {
		ptr, n := Bytes(options)
		return a.hostStart(a.lib.runtime, id, ptr, n)
	})
	if err != nil {
		return nil, err
	}
	if answer.Handle == 0 {
		return nil, errors.New("orcher: the core library started no host")
	}
	return &Host{api: a, handle: answer.Handle}, nil
}

// call makes one of the host's waiting calls. It is never cancelled: a host's
// calls end when it shuts down, and cancelling one could lose its work.
func (h *Host) call(start func(host uintptr, id uint64) int32) ([]byte, error) {
	answer, err := h.api.lib.Call(context.Background(), func(id uint64) int32 {
		return start(h.handle, id)
	})
	return answer.Data, err
}

func (h *Host) send(start func(host uintptr, id uint64, data *byte, length uintptr) int32, data []byte) ([]byte, error) {
	return h.call(func(host uintptr, id uint64) int32 {
		ptr, n := Bytes(data)
		return start(host, id, ptr, n)
	})
}

// NextActivation waits for a workflow activation: an encoded RunActivation,
// or ErrEnded once the host has stopped.
func (h *Host) NextActivation() ([]byte, error) { return h.call(h.api.nextActivation) }

// NextTask waits for a task: an encoded TaskAssignment, or ErrEnded once the
// host has stopped.
func (h *Host) NextTask() ([]byte, error) { return h.call(h.api.nextTask) }

// CompleteActivation hands back an encoded RunActivationResult.
func (h *Host) CompleteActivation(result []byte) error {
	_, err := h.send(h.api.completeActivation, result)
	return err
}

// CompleteTask hands back an encoded TaskOutcome.
func (h *Host) CompleteTask(outcome []byte) error {
	_, err := h.send(h.api.completeTask, outcome)
	return err
}

// TaskCancelled waits until the task is asked to cancel (true) or its outcome
// is reported (false).
func (h *Host) TaskCancelled(token []byte) (bool, error) {
	answer, err := h.send(h.api.taskCancelled, token)
	return len(answer) == 1 && answer[0] == 1, err
}

// AppendStream writes an encoded StreamAppend and returns the encoded
// StreamAppended.
func (h *Host) AppendStream(append []byte) ([]byte, error) { return h.send(h.api.appendStream, append) }

// NextActorOperation waits for an operation on an actor: an encoded
// ActorOperation, or ErrEnded once the host has stopped.
func (h *Host) NextActorOperation() ([]byte, error) { return h.call(h.api.nextActor) }

// CompleteActorOperation hands back an encoded ActorResult.
func (h *Host) CompleteActorOperation(result []byte) error {
	_, err := h.send(h.api.completeActor, result)
	return err
}

// GetState takes an encoded GetState and returns an encoded StateEntry.
func (h *Host) GetState(call []byte) ([]byte, error) { return h.send(h.api.getState, call) }

// SetState takes an encoded SetState and returns an encoded StateWritten.
func (h *Host) SetState(call []byte) ([]byte, error) { return h.send(h.api.setState, call) }

// DeleteState takes an encoded DeleteState and returns an encoded StateDeleted.
func (h *Host) DeleteState(call []byte) ([]byte, error) { return h.send(h.api.deleteState, call) }

// ListStateKeys takes an encoded ListStateKeys and returns an encoded StateKeys.
func (h *Host) ListStateKeys(call []byte) ([]byte, error) { return h.send(h.api.listStateKeys, call) }

// Heartbeat sends an encoded TaskHeartbeat and returns the encoded
// HeartbeatAnswer. It does not wait.
func (h *Host) Heartbeat(heartbeat []byte) ([]byte, error) {
	var out buffer
	ptr, n := Bytes(heartbeat)
	status := h.api.heartbeat(h.handle, ptr, n, &out)
	return h.api.answered(status, out)
}

// Checkpoint hands over what an activation has done so far, an encoded
// RunActivationResult, for the engine to record before it ends. It does not
// wait.
func (h *Host) Checkpoint(progress []byte) error {
	var out buffer
	ptr, n := Bytes(progress)
	status := h.api.checkpoint(h.handle, ptr, n, &out)
	_, err := h.api.answered(status, out)
	return err
}

// WireMetrics is what the host's calls to the engine have done so far: an
// encoded WireMetrics. It does not wait, and answers until the host is freed.
func (h *Host) WireMetrics() ([]byte, error) {
	var out buffer
	status := h.api.wireMetrics(h.handle, &out)
	return h.api.answered(status, out)
}

// Shutdown stops claiming work, waits for what is running up to the host's
// grace time, and ends every pull.
func (h *Host) Shutdown() error {
	_, err := h.call(h.api.hostShutdown)
	return err
}

// Free frees the host, which must have been shut down and have no call
// running.
func (h *Host) Free() { h.api.hostFree(h.handle) }

// Client is a client connection.
type Client struct {
	api    *API
	handle uintptr
}

// Connect makes a client from an encoded ConnectOptions. It connects on its
// first call.
func (a *API) Connect(options []byte) (*Client, error) {
	var handle uintptr
	var failure buffer
	ptr, n := Bytes(options)
	status := a.clientConnect(a.lib.runtime, ptr, n, &handle, &failure)
	if _, err := a.answered(status, failure); err != nil {
		return nil, err
	}
	if handle == 0 {
		return nil, fmt.Errorf("orcher: the core library made no client")
	}
	return &Client{api: a, handle: handle}, nil
}

// Call makes a client call, an encoded ClientCall, and waits for its encoded
// ClientAnswer.
func (c *Client) Call(ctx context.Context, call []byte) ([]byte, error) {
	answer, err := c.api.lib.Call(ctx, func(id uint64) int32 {
		ptr, n := Bytes(call)
		return c.api.clientCall(c.handle, id, ptr, n)
	})
	return answer.Data, err
}

// Free frees the client, which must have no call running.
func (c *Client) Free() { c.api.clientFree(c.handle) }

// CarriesWholeJournal says whether a recorded activation, an encoded
// PollWorkflowExecutionResponse, has its run's whole journal. One that has only
// what was new to a worker is nothing that a replay can start from.
func (a *API) CarriesWholeJournal(recorded []byte) (bool, error) {
	var out buffer
	ptr, n := Bytes(recorded)
	status := a.replayWhole(ptr, n, &out)
	answer, err := a.answered(status, out)
	return len(answer) == 1 && answer[0] == 1, err
}

// ResolveRecorded is what a worker of the namespace is given for a recorded
// activation: an encoded RunActivation.
func (a *API) ResolveRecorded(recorded []byte, namespace string) ([]byte, error) {
	var out buffer
	ptr, n := Bytes(recorded)
	name, nameLength := Bytes([]byte(namespace))
	status := a.replayResolve(ptr, n, name, nameLength, &out)
	return a.answered(status, out)
}

// CheckRecorded compares a worker's answer to a recorded activation, an encoded
// RunActivationResult, with the history that the activation carried. It returns
// an encoded ReplayCheck.
func (a *API) CheckRecorded(recorded, result []byte) ([]byte, error) {
	var out buffer
	ptr, n := Bytes(recorded)
	answer, answerLength := Bytes(result)
	status := a.replayCheck(ptr, n, answer, answerLength, &out)
	return a.answered(status, out)
}

// NextLog waits for a line of the library's own log: an encoded LogRecord. One
// call at a time is to wait for it.
func (a *API) NextLog() ([]byte, error) {
	answer, err := a.lib.Call(context.Background(), func(id uint64) int32 { return a.logNext(a.lib.runtime, id) })
	return answer.Data, err
}

// LogLevel sets the least severe level that the library logs, a LogLevel.
func (a *API) LogLevel(level int32) { a.logLevel(level) }
