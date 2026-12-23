package orcher

import (
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
	"github.com/orcher-io/sdk-go/internal/runtime"
)

// Every worker runs these tasks itself, without the SDK.
const (
	createSessionTask   = "__orcher_create_session"
	completeSessionTask = "__orcher_complete_session"

	completeSessionTimeout = 30 * time.Second
)

// SessionOptions says how a session is held. A field left at zero takes its
// default.
type SessionOptions struct {
	// CreationTimeout is how long to wait for a worker with room for the
	// session. The default is 30 seconds.
	CreationTimeout time.Duration
	// ExecutionTimeout is how long the session may last. Its worker closes it
	// then, even if its tasks still run. The default is 10 minutes.
	ExecutionTimeout time.Duration
	// MaxConcurrentTasks is how many of the session's tasks may run at once.
	// The default is 1.
	MaxConcurrentTasks int
	// HeartbeatInterval is how often the session's worker says it is alive.
	// The default is 5 seconds.
	HeartbeatInterval time.Duration
}

func (o SessionOptions) valid() error {
	if o.CreationTimeout < 0 || o.ExecutionTimeout < 0 || o.HeartbeatInterval < 0 || o.MaxConcurrentTasks < 0 {
		return errors.New("orcher: SessionOptions has a field below zero")
	}
	return nil
}

func orDuration(d, byDefault time.Duration) time.Duration {
	if d == 0 {
		return byDefault
	}
	return d
}

// createSessionInput and the other two are what the session tasks take and
// return.
type createSessionInput struct {
	SessionID           string `json:"session_id"`
	CreationTimeoutMS   int64  `json:"creation_timeout_ms"`
	ExecutionTimeoutMS  int64  `json:"execution_timeout_ms"`
	MaxConcurrentTasks  int    `json:"max_concurrent_tasks"`
	HeartbeatIntervalMS int64  `json:"heartbeat_interval_ms"`
}

type completeSessionInput struct {
	SessionID string `json:"session_id"`
}

type sessionInfo struct {
	SessionID      string `json:"session_id"`
	SessionQueue   string `json:"session_queue"`
	WorkerIdentity string `json:"worker_identity"`
}

// SessionContext runs tasks on one worker. Make one with
// WorkflowContext.CreateSession.
type SessionContext struct {
	ctx    *WorkflowContext
	info   sessionInfo
	closed bool
}

// CreateSession holds one worker for a series of tasks that share what is on
// it, such as a downloaded file or a loaded model:
//
//	session, err := ctx.CreateSession(orcher.SessionOptions{})
//	if err != nil {
//		return "", err
//	}
//	defer session.Complete()
//	path, err := session.ExecuteTask(Download, url).Get()
//	...
//	return session.ExecuteTask(Transcode, path).Get()
//
// It waits for a worker of the workflow's queue that has room, and returns a
// TaskFailedError if none has in time.
func (c *WorkflowContext) CreateSession(options SessionOptions) (*SessionContext, error) {
	if err := options.valid(); err != nil {
		return nil, err
	}
	if err := c.run.Usable(); err != nil {
		return nil, err
	}
	wait := orDuration(options.CreationTimeout, 30*time.Second)
	create := sessionTask(c.run, createSessionTask, c.TaskQueue(), wait, func(sequence uint64) any {
		return createSessionInput{
			// A worker tells its sessions apart by this, whichever run they
			// are of.
			SessionID:           fmt.Sprintf("%s_session_%d", c.RunID(), sequence),
			CreationTimeoutMS:   wait.Milliseconds(),
			ExecutionTimeoutMS:  orDuration(options.ExecutionTimeout, 10*time.Minute).Milliseconds(),
			MaxConcurrentTasks:  max(options.MaxConcurrentTasks, 1),
			HeartbeatIntervalMS: orDuration(options.HeartbeatInterval, 5*time.Second).Milliseconds(),
		}
	})
	info, err := (&TaskCall[sessionInfo]{call: create, name: createSessionTask}).Get()
	if err != nil {
		return nil, err
	}
	return &SessionContext{ctx: c, info: info}, nil
}

// sessionTask calls one of the tasks that workers run themselves.
func sessionTask(r *runtime.Run, name, queue string, timeout time.Duration, input func(sequence uint64) any) *runtime.Call {
	var c *runtime.Call
	c = r.Issue(runtime.StepTask, name, func(satisfied bool) *kernel.Command {
		task := &kernel.RunTask{TaskType: name}
		if !satisfied {
			// Its fields are strings and numbers, which always encode.
			data, _ := runtime.Encode(input(c.Sequence()))
			task.TaskQueue = queue
			task.Input = []*kernel.Payload{runtime.Payload(data)}
			task.AttemptTimeout = durationpb.New(timeout)
		}
		return &kernel.Command{What: &kernel.Command_RunTask{RunTask: task}}
	})
	return c
}

// ExecuteTask calls a task on the session's worker. It is
// WorkflowContext.ExecuteTask otherwise.
func (s *SessionContext) ExecuteTask[I, O any](task *TaskDef[I, O], input I) *TaskCall[O] {
	if s.closed {
		return &TaskCall[O]{name: task.definition.name, err: fmt.Errorf("orcher: task %q was called on a session that is complete", task.definition.name)}
	}
	t := s.ctx.ExecuteTask(task, input)
	if t.task != nil {
		t.task.TaskQueue = s.info.SessionQueue
	}
	return t
}

// Complete ends the session, so that its worker has room for another. It does
// not wait. Calling it again does nothing.
func (s *SessionContext) Complete() {
	if s.closed || s.ctx.run.Usable() != nil {
		return
	}
	s.closed = true
	sessionTask(s.ctx.run, completeSessionTask, s.info.SessionQueue, completeSessionTimeout, func(uint64) any {
		return completeSessionInput{s.info.SessionID}
	}).Keep()
}

// IsOpen says whether the session can still run tasks.
func (s *SessionContext) IsOpen() bool { return !s.closed }

// SessionID is the session's id.
func (s *SessionContext) SessionID() string { return s.info.SessionID }

// WorkerIdentity is the worker the session is on.
func (s *SessionContext) WorkerIdentity() string { return s.info.WorkerIdentity }

// SessionQueue is the queue that only the session's worker serves.
func (s *SessionContext) SessionQueue() string { return s.info.SessionQueue }
