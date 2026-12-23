package orcher

import "fmt"

// Saga undoes the steps of a workflow when a later one fails: each step that
// succeeds leaves a compensation, and these run in reverse order.
//
//	var saga orcher.Saga
//	hotel, err := saga.AddStep(ctx.ExecuteTask(BookHotel, trip).Get).
//		WithCompensation(func() (bool, error) { return ctx.ExecuteTask(CancelHotel, trip).Get() }).
//		Execute()
//	if err != nil {
//		return Booking{}, err // what was booked before is cancelled
//	}
//	...
//	saga.Commit()
//
// A saga belongs to one run of a workflow and is rebuilt when the run is
// replayed. The zero value is ready to use.
type Saga struct {
	compensations []compensation
	completed     bool
	steps         int
}

type compensation struct {
	name string
	run  func() error
}

// SagaStep is a step to run with Execute.
type SagaStep[T any] struct {
	saga         *Saga
	action       func() (T, error)
	compensation func() error
	name         string
}

// AddStep is a step that does what action does, once Execute is called.
func (s *Saga) AddStep[T any](action func() (T, error)) *SagaStep[T] {
	return &SagaStep[T]{saga: s, action: action}
}

// WithCompensation undoes the step with f if a later one fails. What f returns
// other than its error is not used.
func (s *SagaStep[T]) WithCompensation[C any](f func() (C, error)) *SagaStep[T] {
	s.compensation = ignoring(f)
	return s
}

func ignoring[C any](f func() (C, error)) func() error {
	return func() error {
		_, err := f()
		return err
	}
}

// Name names the step's compensation in a SagaCompensationError. The default is
// "step_" and the step's number, from 1.
func (s *SagaStep[T]) Name(name string) *SagaStep[T] {
	s.name = name
	return s
}

// Execute runs the step. If it fails, the compensations of the steps before it
// run, and it returns the step's error, or a SagaCompensationError that holds
// it when one of those failed too.
func (s *SagaStep[T]) Execute() (T, error) {
	result, err := s.action()
	if err != nil {
		var zero T
		if _, failed := s.saga.Compensate(); failed != nil {
			failed := failed.(*SagaCompensationError)
			failed.StepFailure = err
			return zero, failed
		}
		return zero, err
	}
	if s.compensation == nil {
		s.saga.steps++
	} else {
		s.saga.add(s.name, s.compensation)
	}
	return result, nil
}

// AddCompensation adds what undoes something the workflow did itself, for a
// compensation that needs its result:
//
//	flight, err := ctx.ExecuteTask(BookFlight, trip).Get()
//	...
//	saga.AddCompensation("cancel-flight", func() (bool, error) {
//		return ctx.ExecuteTask(CancelFlight, flight.ID).Get()
//	})
//
// name is for a SagaCompensationError, and can be empty.
func (s *Saga) AddCompensation[C any](name string, f func() (C, error)) {
	s.add(name, ignoring(f))
}

func (s *Saga) add(name string, run func() error) {
	s.steps++
	if name == "" {
		name = fmt.Sprintf("step_%d", s.steps)
	}
	s.compensations = append(s.compensations, compensation{name, run})
}

// Compensate runs the compensations, the last added first, and returns how many
// ran. All of them run, also when one fails, and then it returns a
// SagaCompensationError. It does nothing once the saga is completed, by Commit
// or by compensating.
func (s *Saga) Compensate() (int, error) {
	if s.completed {
		return 0, nil
	}
	s.completed = true
	ran := 0
	var failed *SagaCompensationError
	for i := len(s.compensations) - 1; i >= 0; i-- {
		c := s.compensations[i]
		err := c.run()
		if err == nil {
			ran++
			continue
		}
		if failed == nil {
			failed = &SagaCompensationError{Reason: err}
		}
		failed.Failed = append(failed.Failed, c.name)
	}
	if failed != nil {
		return ran, failed
	}
	return ran, nil
}

// Commit completes the saga, so that nothing is undone.
func (s *Saga) Commit() { s.completed = true }

// IsCompleted says whether the saga was committed or compensated.
func (s *Saga) IsCompleted() bool { return s.completed }

// SagaCompensationError says that a saga could not undo all of its steps. It
// does not unwrap to the errors it holds: something was left half done, which
// is not to be taken for either of them.
type SagaCompensationError struct {
	// Failed is the names of the compensations that failed, in the order they
	// ran.
	Failed []string
	// Reason is the error of the first that failed.
	Reason error
	// StepFailure is the failure of the step that made the saga compensate, or
	// nil when the workflow called Compensate.
	StepFailure error
}

func (e *SagaCompensationError) Error() string {
	text := fmt.Sprintf("orcher: saga: compensation %q failed: %v", e.Failed[0], e.Reason)
	if n := len(e.Failed); n > 1 {
		text = fmt.Sprintf("orcher: saga: %d compensations failed, the first of them %q: %v", n, e.Failed[0], e.Reason)
	}
	if e.StepFailure != nil {
		text += fmt.Sprintf("; they ran because a step failed: %v", e.StepFailure)
	}
	return text
}
