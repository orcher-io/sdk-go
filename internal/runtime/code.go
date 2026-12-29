package runtime

import (
	"fmt"
	"log/slog"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
)

// Panicked is the failure of user code that panicked.
type Panicked struct {
	What  string
	Value any
}

func (e *Panicked) Error() string { return fmt.Sprintf("%s panicked: %v", e.What, e.Value) }

// Guarded runs the function of a task or an actor's operation. A panic, or a
// goroutine ended by runtime.Goexit, is its failure and not the worker's.
func Guarded(what string, log *slog.Logger, f func() ([]byte, error)) (result []byte, err error) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		returned := false
		defer func() {
			if returned {
				return
			}
			value := recover()
			if value == nil {
				value = "it called runtime.Goexit"
			}
			err = &Panicked{What: what, Value: value}
			log.Error(what+" panicked", "panic", value, "stack", stack())
		}()
		result, err = f()
		returned = true
	}()
	<-done
	return result, err
}

// Caught runs user code inside a worker's interceptors, which see a panic as
// the error it fails with. The panic that drops a run goes on.
func Caught[O any](what string, log func() *slog.Logger, f func() (O, error)) (result O, err error) {
	defer func() {
		switch p := recover().(type) {
		case nil:
		case runDropped:
			panic(p)
		default:
			err = &Panicked{What: what, Value: p}
			log().Error(what+" panicked", "panic", p, "stack", stack())
		}
	}()
	return f()
}

// CallSite is the file and line that called the function calling CallSite.
func CallSite() string {
	_, file, line, ok := runtime.Caller(2)
	if !ok {
		return "an unknown place"
	}
	return fmt.Sprintf("%s:%d", file, line)
}

// goroutineID is the running goroutine's number.
func goroutineID() uint64 {
	var buffer [64]byte
	text := string(buffer[:runtime.Stack(buffer[:], false)])
	id, _, _ := strings.Cut(strings.TrimPrefix(text, "goroutine "), " ")
	n, _ := strconv.ParseUint(id, 10, 64)
	return n
}

// stack is the running goroutine's stack, for a log.
func stack() string { return string(debug.Stack()) }
