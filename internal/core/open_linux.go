package core

import (
	"fmt"
	"os"

	"github.com/ebitengine/purego"
	"golang.org/x/sys/unix"
)

// open loads the library from memory, so it needs no writable directory: a
// container's file system may be read-only.
func open(image []byte) (uintptr, error) {
	fd, err := unix.MemfdCreate("liborcher_core", unix.MFD_CLOEXEC)
	if err != nil {
		return 0, fmt.Errorf("creating a file in memory: %w", err)
	}
	// Loading maps the file, so it can be closed afterwards.
	file := os.NewFile(uintptr(fd), "liborcher_core")
	defer file.Close()
	if _, err := file.Write(image); err != nil {
		return 0, fmt.Errorf("writing it to memory: %w", err)
	}
	return purego.Dlopen(fmt.Sprintf("/proc/self/fd/%d", fd), purego.RTLD_NOW|purego.RTLD_LOCAL)
}

func lookup(handle uintptr, name string) (uintptr, error) { return purego.Dlsym(handle, name) }
