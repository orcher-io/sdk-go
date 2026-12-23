package orcher

import (
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/orcher-io/sdk-go/internal/core"
)

// coreLibraryVariable names a file to load the core library from.
const coreLibraryVariable = "ORCHER_CORE_LIBRARY"

// coreLibrary is the shared Rust core, loaded once for the whole process when
// the first worker or client needs it.
var coreLibrary = sync.OnceValues(func() (*core.API, error) {
	path := os.Getenv(coreLibraryVariable)
	if path == "" {
		return nil, errors.New("orcher: no core library for this platform is built in; set " +
			coreLibraryVariable + " to the path of liborcher_core")
	}
	image, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("orcher: reading the core library: %w", err)
	}
	return core.Open(image)
})
