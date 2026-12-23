package prebuilt

import (
	"errors"
	"strings"
	"testing"
)

func TestTheLibraryIsBuiltIn(t *testing.T) {
	library, err := Library()
	if err != nil {
		t.Fatal(err)
	}
	if len(library) < 1<<20 || !strings.HasPrefix(Version(), "v") {
		t.Errorf("version %q has %d bytes", Version(), len(library))
	}
}

func TestALibraryForAnotherSystemIsExplained(t *testing.T) {
	failed := errors.New("it does not load")
	musl := []string{"/lib/ld-musl-x86_64.so.1"}
	for _, c := range []struct {
		system  string
		musl    bool
		loaders []string
		says    string
	}{
		{"linux", false, musl, "-tags orcher_musl -ldflags '-I /lib/ld-musl-x86_64.so.1'"},
		{"linux", true, nil, "without -tags orcher_musl"},
		{"linux", true, musl, ""},
		{"linux", false, nil, ""},
		{"darwin", false, nil, ""},
	} {
		err := explain(failed, c.system, c.musl, c.loaders)
		if !errors.Is(err, failed) || !strings.Contains(err.Error(), c.says) || (c.says == "") != (err == failed) {
			t.Errorf("%+v: %v", c, err)
		}
	}
}
