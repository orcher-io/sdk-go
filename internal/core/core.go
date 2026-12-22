// Package core loads the ORCHER core library and makes its calls.
//
// The library is Rust's, behind a C interface. Every call that may wait is
// started with a request id and returns at once; its answer arrives on the
// library's completion queue, which one goroutine reads. So any number of
// waiting calls hold one OS thread between them, and the library never calls
// into Go.
package core

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"
)

// ABIVersion is the version of the C interface this package speaks.
const ABIVersion = 1

const (
	// waitBatch is how many answers one read of the queue takes at most.
	waitBatch = 64
	// waitMillis bounds one read of the queue. A read ends as soon as there
	// is an answer; the bound only makes an idle reader look again.
	waitMillis = 60_000
)

// How a call ended, as the library reports it.
const (
	statusOK        = 0
	statusEnded     = 1
	statusCancelled = 2
)

// ErrEnded is returned by a pull once there is nothing more to pull.
var ErrEnded = errors.New("orcher: no more work")

// Error is a call the library refused.
type Error struct {
	// Status is the library's status, always negative.
	Status int64
	// Encoded is an encoded orcher.client.v1.ClientError.
	Encoded []byte
}

func (e *Error) Error() string {
	return fmt.Sprintf("orcher: the core library refused the call (status %d)", e.Status)
}

// completion mirrors the library's OrcherDone. ptr is a uintptr, not a
// pointer: it is the library's memory, which the garbage collector must not
// follow.
type completion struct {
	id     uint64
	status int64
	ptr    uintptr
	len    uintptr
	handle uintptr
}

// Answer is what a call that succeeded returned.
type Answer struct {
	// Data is the answer's encoded message; nil when it has none.
	Data []byte
	// Handle is the host that was started, for the call that starts one.
	Handle uintptr
}

type answer struct {
	Answer
	status int64
}

// Library is the loaded core library and its runtime. It lives as long as the
// process: the runtime's threads are never stopped, so it is never unloaded.
type Library struct {
	handle  uintptr
	runtime uintptr

	wait      func(runtime uintptr, out *completion, capacity uintptr, timeoutMillis uint64) uintptr
	bytesFree func(ptr, length uintptr)
	cancel    func(runtime uintptr, id uint64)

	mu      sync.Mutex
	lastID  uint64
	waiting map[uint64]chan answer
}

// Load loads the library in image, the bytes of a shared library for this
// platform, and starts its runtime.
func Load(image []byte) (*Library, error) {
	handle, err := open(image)
	if err != nil {
		return nil, fmt.Errorf("orcher: loading the core library: %w", err)
	}
	l := &Library{handle: handle, waiting: make(map[uint64]chan answer)}

	var abiVersion func() uint32
	var runtimeNew func(workerThreads uint32) uintptr
	for _, f := range []struct {
		name string
		fn   any
	}{
		// The version is first: a library of another version may lack the rest.
		{"orcher_abi_version", &abiVersion},
		{"orcher_runtime_new", &runtimeNew},
		{"orcher_wait", &l.wait},
		{"orcher_bytes_free", &l.bytesFree},
		{"orcher_cancel", &l.cancel},
	} {
		if err := l.Bind(f.name, f.fn); err != nil {
			return nil, err
		}
		if f.name == "orcher_abi_version" {
			if got := abiVersion(); got != ABIVersion {
				return nil, fmt.Errorf("orcher: the core library speaks interface version %d, and this SDK needs %d", got, ABIVersion)
			}
		}
	}
	if l.runtime = runtimeNew(0); l.runtime == 0 {
		return nil, errors.New("orcher: the core library could not start its runtime")
	}
	go l.deliver()
	return l, nil
}

// Runtime is the library's runtime, which most of its functions take first.
func (l *Library) Runtime() uintptr { return l.runtime }

// Bind sets fn, a pointer to a func variable, to the library's function name.
func (l *Library) Bind(name string, fn any) error {
	symbol, err := lookup(l.handle, name)
	if err != nil {
		return fmt.Errorf("orcher: the core library has no function %s: %w", name, err)
	}
	purego.RegisterFunc(fn, symbol)
	return nil
}

// Call starts a call and waits for its answer. start is given the request id
// to pass to the library, must start exactly one call with it, and returns
// what the library did: 0 once the call is started.
//
// When ctx ends first the call is cancelled, and Call still waits for its
// answer, which then comes at once. An answer that won the race is returned as
// usual, so work the library handed over is never lost.
func (l *Library) Call(ctx context.Context, start func(id uint64) int32) (Answer, error) {
	if err := ctx.Err(); err != nil {
		return Answer{}, err
	}
	arrived := make(chan answer, 1)
	l.mu.Lock()
	l.lastID++
	id := l.lastID
	l.waiting[id] = arrived
	l.mu.Unlock()

	if started := start(id); started != 0 {
		l.mu.Lock()
		delete(l.waiting, id)
		l.mu.Unlock()
		return Answer{}, fmt.Errorf("orcher: the core library did not start the call (%d)", started)
	}

	var a answer
	select {
	case a = <-arrived:
	case <-ctx.Done():
		l.cancel(l.runtime, id)
		a = <-arrived
	}
	switch a.status {
	case statusOK:
		return a.Answer, nil
	case statusEnded:
		return Answer{}, ErrEnded
	case statusCancelled:
		// Only this call cancels its request, and only when ctx has ended.
		return Answer{}, ctx.Err()
	default:
		return Answer{}, &Error{Status: a.status, Encoded: a.Data}
	}
}

// deliver hands each answer on the completion queue to the call waiting for it.
func (l *Library) deliver() {
	batch := make([]completion, waitBatch)
	for {
		n := l.wait(l.runtime, &batch[0], waitBatch, waitMillis)
		for _, c := range batch[:n] {
			a := answer{Answer{Data: l.take(c.ptr, c.len), Handle: c.handle}, c.status}
			l.mu.Lock()
			arrived := l.waiting[c.id]
			delete(l.waiting, c.id)
			l.mu.Unlock()
			if arrived != nil {
				arrived <- a
			}
		}
	}
}

// take copies bytes the library returned and gives the library's back to it.
func (l *Library) take(ptr, length uintptr) []byte {
	if ptr == 0 {
		return nil
	}
	// The address is the library's own memory, so the conversion is safe
	// though vet cannot tell: reading it through &ptr says so.
	data := make([]byte, length)
	copy(data, unsafe.Slice(*(**byte)(unsafe.Pointer(&ptr)), length))
	l.bytesFree(ptr, length)
	return data
}

// Bytes is data as the pointer and length the library takes. The library
// copies what it is given before the call returns.
func Bytes(data []byte) (*byte, uintptr) {
	return unsafe.SliceData(data), uintptr(len(data))
}
