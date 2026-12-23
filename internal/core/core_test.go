package core

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var soak = flag.Duration("soak", 2*time.Second, "how long TestUnderLoad runs")

var (
	testEcho             func(rt uintptr, id uint64, ptr *byte, length uintptr, delayMillis uint64) int32
	testEnded, testPanic func(rt uintptr, id uint64) int32
	testConnect          func(rt uintptr, id uint64, ptr *byte, length uintptr) int32
	loadTestLibrary      = sync.OnceValues(loadTestLibraryNow)
)

func testImage() ([]byte, error) {
	path := os.Getenv("ORCHER_TEST_LIBRARY")
	if path == "" {
		name := map[string]string{"darwin": "liborcher_core.dylib", "windows": "orcher_core.dll"}[runtime.GOOS]
		if name == "" {
			name = "liborcher_core.so"
		}
		path = filepath.Join("testlib", "target", "release", name)
	}
	return os.ReadFile(path)
}

func loadTestLibraryNow() (*Library, error) {
	image, err := testImage()
	if err != nil {
		return nil, err
	}
	l, err := Load(image)
	if err != nil {
		return nil, err
	}
	for name, fn := range map[string]any{
		"test_echo": &testEcho, "test_ended": &testEnded, "test_panic": &testPanic, "test_connect": &testConnect,
	} {
		if err := l.Bind(name, fn); err != nil {
			return nil, err
		}
	}
	return l, nil
}

func library(t *testing.T) *Library {
	t.Helper()
	l, err := loadTestLibrary()
	if err != nil {
		t.Fatalf("%v (build it: cargo build --release --manifest-path internal/core/testlib/Cargo.toml)", err)
	}
	return l
}

func echo(ctx context.Context, l *Library, data []byte, delay time.Duration) ([]byte, error) {
	a, err := l.Call(ctx, func(id uint64) int32 {
		ptr, n := Bytes(data)
		return testEcho(l.Runtime(), id, ptr, n, uint64(delay.Milliseconds()))
	})
	return a.Data, err
}

func TestAnAnswerIsWhatWasSent(t *testing.T) {
	l := library(t)
	for _, size := range []int{0, 1, 1024, 8 << 20} {
		sent := bytes.Repeat([]byte{7}, size)
		got, err := echo(t.Context(), l, sent, 0)
		if err != nil || !bytes.Equal(got, sent) {
			t.Fatalf("%d bytes: got %d bytes, %v", size, len(got), err)
		}
	}
}

func TestAPullThatEnded(t *testing.T) {
	l := library(t)
	_, err := l.Call(t.Context(), func(id uint64) int32 { return testEnded(l.Runtime(), id) })
	if !errors.Is(err, ErrEnded) {
		t.Fatal(err)
	}
}

func TestACallTheLibraryDoesNotStart(t *testing.T) {
	l := library(t)
	// No runtime, so nothing is queued and no answer will come.
	_, err := l.Call(t.Context(), func(id uint64) int32 { return testEnded(0, id) })
	if err == nil {
		t.Fatal("it succeeded")
	}
	if len(l.waiting) != 0 {
		t.Fatal("the call is still waiting")
	}
}

func TestAPanicInTheLibraryIsAnError(t *testing.T) {
	l := library(t)
	_, err := l.Call(t.Context(), func(id uint64) int32 { return testPanic(l.Runtime(), id) })
	var refused *Error
	if !errors.As(err, &refused) || refused.Status >= 0 || len(refused.Encoded) == 0 {
		t.Fatal(err)
	}
}

// The real core's gRPC and TLS stack runs inside the Go process.
func TestTheCoreReportsAConnectionItCannotMake(t *testing.T) {
	l := library(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	for _, scheme := range []string{"http://", "https://"} {
		_, err = l.Call(t.Context(), func(id uint64) int32 {
			ptr, n := Bytes([]byte(scheme + address))
			return testConnect(l.Runtime(), id, ptr, n)
		})
		var refused *Error
		if !errors.As(err, &refused) || !strings.Contains(strings.ToLower(string(refused.Encoded)), "connect") {
			t.Fatalf("%s: %v", scheme, err)
		}
	}
}

func TestACancelledCallReturnsAtOnce(t *testing.T) {
	l := library(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := echo(ctx, l, []byte("x"), time.Minute)
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 10*time.Second {
		t.Fatalf("%v after %v", err, time.Since(start))
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.waiting) != 0 {
		t.Fatalf("%d calls are still waiting", len(l.waiting))
	}
}

// A call cancelled as it is answered returns the answer or the
// cancellation, and never hangs.
func TestCancellingRacesAnswers(t *testing.T) {
	l := library(t)
	var wg sync.WaitGroup
	for range 500 {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
			defer cancel()
			got, err := echo(ctx, l, []byte("x"), time.Millisecond)
			if err == nil && string(got) != "x" || err != nil && !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("%q, %v", got, err)
			}
		})
	}
	wg.Wait()
}

// Two thousand waiting calls hold no thread each.
func TestWaitingCallsRunTogether(t *testing.T) {
	l := library(t)
	start := time.Now()
	var wg sync.WaitGroup
	for range 2000 {
		wg.Go(func() {
			if _, err := echo(t.Context(), l, []byte("x"), 500*time.Millisecond); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if took := time.Since(start); took > 20*time.Second {
		t.Fatalf("took %v", took)
	}
}

// growStack leaves the goroutine's stack with 32 KB to spare. Windows writes a
// fault's registers to that stack, which are over 8 KB on a processor with AMX,
// and Go keeps only 4 KB for them and stops the process when that is not enough:
// https://go.dev/issue/81238.
//
//go:noinline
func growStack() {
	var room [32 << 10]byte
	runtime.KeepAlive(&room)
}

// Garbage collection and recovered faults go on while calls do. Run it longer
// with -soak.
func TestUnderLoad(t *testing.T) {
	l := library(t)
	end := time.Now().Add(*soak)
	var calls atomic.Int64
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	var wg sync.WaitGroup
	wg.Go(func() {
		for time.Now().Before(end) {
			runtime.GC()
			time.Sleep(time.Millisecond)
		}
	})
	wg.Go(func() {
		for time.Now().Before(end) {
			func() {
				defer func() {
					if recover() == nil {
						t.Error("a nil dereference was not caught")
					}
				}()
				growStack()
				var p *int
				*p = 1
			}()
			time.Sleep(time.Millisecond)
		}
	})
	for i := range 64 {
		sent := bytes.Repeat([]byte{byte(i)}, 1024)
		wg.Go(func() {
			for time.Now().Before(end) {
				got, err := echo(t.Context(), l, sent, 0)
				if err != nil || !bytes.Equal(got, sent) {
					t.Errorf("got %d bytes, %v", len(got), err)
					return
				}
				calls.Add(1)
			}
		})
	}
	wg.Wait()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	t.Logf("%d calls in %v, heap %d KB to %d KB", calls.Load(), *soak, before.HeapAlloc>>10, after.HeapAlloc>>10)
}

func TestWhatIsNotALibraryIsRefused(t *testing.T) {
	if _, err := Load([]byte("not a library")); err == nil {
		t.Fatal("it was loaded")
	}
}

func TestTheCachedLibraryIsReplacedWhenItDiffers(t *testing.T) {
	root := t.TempDir()
	path, err := cachedIn(root, []byte("library"), "lib")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("tampered"), 0o600); err != nil {
		t.Fatal(err)
	}
	again, err := cachedIn(root, []byte("library"), "lib")
	if err != nil || again != path {
		t.Fatal(again, err)
	}
	if have, _ := os.ReadFile(path); string(have) != "library" {
		t.Fatalf("%q", have)
	}
	if left, _ := os.ReadDir(filepath.Dir(path)); len(left) != 1 {
		t.Fatalf("%d files are left", len(left))
	}
}
