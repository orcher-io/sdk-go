package orcher

import (
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/orcher-io/sdk-go/internal/core"
	"github.com/orcher-io/sdk-go/internal/prebuilt"
)

// coreLibraryVariable names a file to load the core library from, in place of
// the one that is built in.
const coreLibraryVariable = "ORCHER_CORE_LIBRARY"

// coreLibrary is the shared Rust core, loaded once for the whole process when
// the first worker or client needs it.
var coreLibrary = sync.OnceValues(loadCoreLibrary)

func loadCoreLibrary() (*core.API, error) {
	if path := os.Getenv(coreLibraryVariable); path != "" {
		image, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("orcher: reading the core library: %w", err)
		}
		return core.Open(image)
	}
	image, err := prebuilt.Library()
	if errors.Is(err, prebuilt.ErrNone) {
		return nil, fmt.Errorf("orcher: %w; set %s to the path of one", err, coreLibraryVariable)
	}
	if err != nil {
		return nil, fmt.Errorf("orcher: reading the core library that is built in: %w", err)
	}
	api, err := core.Open(image)
	if err != nil {
		return nil, prebuilt.Explain(err)
	}
	return api, nil
}
