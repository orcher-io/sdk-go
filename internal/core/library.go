package core

import (
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/orcher-io/sdk-go/internal/prebuilt"
)

// libraryVariable names a file to load the core library from, in place of
// the one that is built in.
const libraryVariable = "ORCHER_CORE_LIBRARY"

// Shared is the Rust core, loaded once for the whole process when
// the first worker or client needs it.
var Shared = sync.OnceValues(loadLibrary)

func loadLibrary() (*API, error) {
	if path := os.Getenv(libraryVariable); path != "" {
		image, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("orcher: reading the core library: %w", err)
		}
		return Open(image)
	}
	image, err := prebuilt.Library()
	if errors.Is(err, prebuilt.ErrNone) {
		return nil, fmt.Errorf("orcher: %w; set %s to the path of one", err, libraryVariable)
	}
	if err != nil {
		return nil, fmt.Errorf("orcher: reading the core library that is built in: %w", err)
	}
	api, err := Open(image)
	if err != nil {
		return nil, prebuilt.Explain(err)
	}
	return api, nil
}
