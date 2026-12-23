package orcher

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/orcher-io/sdk-go/internal/proto/kernel"
)

// WaitForEvent waits for an event sent to the workflow under eventName, and
// returns what was sent. Each event is taken once, the oldest first, and one
// that came before the wait is taken at once.
func (c *WorkflowContext) WaitForEvent[T any](eventName string) (T, error) {
	value, _, err := waitForEvent[T](c.run, eventName, 0)
	return value, err
}

// WaitForEventWithTimeout is WaitForEvent for at most timeout: arrived is
// false when no event came in that time. An event that comes later is kept for
// the next wait.
func (c *WorkflowContext) WaitForEventWithTimeout[T any](eventName string, timeout time.Duration) (value T, arrived bool, err error) {
	if timeout <= 0 {
		return value, false, fmt.Errorf("orcher: event %q: a timeout must be above zero, got %v", eventName, timeout)
	}
	return waitForEvent[T](c.run, eventName, timeout)
}

func waitForEvent[T any](r *run, name string, timeout time.Duration) (value T, arrived bool, err error) {
	if err := r.usable(); err != nil {
		return value, false, err
	}
	taken, err := r.waitForEvent(name, timeout)
	if taken == nil {
		return value, false, err
	}
	if value, err = decode[T](taken.payload); err != nil {
		return value, true, named("the event", name, err)
	}
	return value, true, nil
}

// waitForEvent takes the oldest event of that name. It returns nil when the
// timeout passes first, if there is one.
func (r *run) waitForEvent(name string, timeout time.Duration) (*event, error) {
	wait := r.issue(stepAwait, name, func(bool) *kernel.Command {
		return &kernel.Command{What: &kernel.Command_AwaitEvent{AwaitEvent: &kernel.AwaitEvent{Name: name, Timeout: optionalDuration(timeout)}}}
	})
	// A deadline is a timer of its own, which takes its number whether or not
	// the event is here already.
	var deadline *call
	if timeout > 0 {
		deadline = r.issue(stepTimer, "event_timeout_"+name, func(bool) *kernel.Command {
			return &kernel.Command{What: &kernel.Command_StartTimer{StartTimer: &kernel.StartTimer{Duration: durationpb.New(timeout)}}}
		})
	}
	for {
		var passed *outcome
		if deadline != nil {
			passed = deadline.outcome
		}
		if events := r.events[name]; len(events) > 0 && !r.cancelledBy(events[0].sequence) &&
			(passed == nil || events[0].sequence < passed.sequence) {
			r.events[name] = events[1:]
			r.observe(events[0].at)
			wait.reached = true
			if deadline != nil && passed == nil {
				deadline.abandon()
			}
			return events[0], nil
		}
		if passed != nil && !r.cancelledBy(passed.sequence) {
			r.observe(passed.at)
			wait.reached = true
			return nil, nil
		}
		if r.cancelling() {
			r.cancelDelivered = true
			wait.abandon()
			if deadline != nil {
				deadline.abandon()
			}
			return nil, ErrWorkflowCanceled
		}
		r.park(func() bool {
			return len(r.events[name]) > 0 || deadline != nil && deadline.outcome != nil || r.cancelling()
		})
	}
}
