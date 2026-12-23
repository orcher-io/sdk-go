package core

import "testing"

func TestTheBuiltInLibraryLoads(t *testing.T) {
	t.Setenv(libraryVariable, "")
	if _, err := loadLibrary(); err != nil {
		t.Fatal(err)
	}
}
