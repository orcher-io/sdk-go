package core

import "golang.org/x/sys/windows"

func open(image []byte) (uintptr, error) {
	path, err := cached(image, "orcher_core.dll")
	if err != nil {
		return 0, err
	}
	handle, err := windows.LoadLibrary(path)
	return uintptr(handle), err
}

func lookup(handle uintptr, name string) (uintptr, error) {
	return windows.GetProcAddress(windows.Handle(handle), name)
}
