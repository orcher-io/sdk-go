// Probe recovers nil dereferences at many stack depths. It uses nothing but Go.
package main

import (
	"fmt"
	"os"
	"runtime"

	"golang.org/x/sys/cpu"
)

//go:noinline
func growStack() {
	var room [32 << 10]byte
	runtime.KeepAlive(&room)
}

//go:noinline
func fault(grow bool) {
	defer func() { recover() }()
	if grow {
		growStack()
	}
	var p *int
	*p = 1
}

//go:noinline
func deep(n int, grow bool) {
	var pad [64]byte
	pad[n%64] = 1
	if n == 0 {
		fault(grow)
	} else {
		deep(n-1, grow)
	}
	runtime.KeepAlive(&pad)
}

func main() {
	grow := len(os.Args) > 1
	fmt.Println("AMX", cpu.X86.HasAMXTile, "grow", grow)
	for range 200 {
		for n := range 60 {
			done := make(chan bool)
			go func() { defer close(done); deep(n, grow) }()
			<-done
		}
	}
	fmt.Println("survived")
}
