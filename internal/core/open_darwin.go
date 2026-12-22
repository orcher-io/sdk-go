package core

import "github.com/ebitengine/purego"

func open(image []byte) (uintptr, error) {
	path, err := cached(image, "liborcher_core.dylib")
	if err != nil {
		return 0, err
	}
	return purego.Dlopen(path, purego.RTLD_NOW|purego.RTLD_LOCAL)
}

func lookup(handle uintptr, name string) (uintptr, error) { return purego.Dlsym(handle, name) }
