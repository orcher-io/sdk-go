// Package prebuilt holds the core library that is built into the program, for
// the platform it is built for.
package prebuilt

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"runtime"
)

// ErrNone says that no library is built in.
var ErrNone = fmt.Errorf("no core library is built for %s/%s", runtime.GOOS, runtime.GOARCH)

// Version is the version of sdk-core the library was built from.
func Version() string { return version }

// Library is the library, as Load of package core takes it.
func Library() ([]byte, error) {
	if len(compressed) == 0 {
		return nil, ErrNone
	}
	reader, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, err
	}
	// Reading to the end checks the library against its checksum.
	return io.ReadAll(reader)
}

// Explain adds to an error of loading the library what to build with, when the
// library is for another C library than the system's.
func Explain(err error) error {
	loaders, _ := filepath.Glob("/lib/ld-musl-*.so.1")
	return explain(err, runtime.GOOS, forMusl, loaders)
}

func explain(err error, system string, musl bool, loaders []string) error {
	switch {
	case system != "linux":
		return err
	case !musl && len(loaders) > 0:
		return errors.Join(err, fmt.Errorf("this is Alpine or another system with musl: build with -tags orcher_musl -ldflags '-I %s'", loaders[0]))
	case musl && len(loaders) == 0:
		return errors.Join(err, errors.New("this system has no musl: build without -tags orcher_musl"))
	}
	return err
}
