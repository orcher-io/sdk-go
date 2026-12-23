package orcher

import "testing"

func TestTheBuiltInLibraryLoads(t *testing.T) {
	t.Setenv(coreLibraryVariable, "")
	if _, err := loadCoreLibrary(); err != nil {
		t.Fatal(err)
	}
}
