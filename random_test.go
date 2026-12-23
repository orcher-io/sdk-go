package orcher

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"testing"

	"github.com/orcher-io/sdk-go/internal/runtime"
)

// The values sdk-core publishes for its generator (random_v1.json), which
// every SDK must reproduce.
func TestRandomValuesAreSdkCores(t *testing.T) {
	data, err := os.ReadFile("testdata/random_v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var published struct {
		Cases []struct {
			Seed     string    `json:"seed"`
			Bits     []string  `json:"next_u64"`
			Below    []uint64  `json:"below_10"`
			Bools    []bool    `json:"next_bool"`
			Floats   []float64 `json:"next_f64"`
			Range    []int64   `json:"range_minus50_50"`
			Sample   []int     `json:"sample_5_of_20"`
			Shuffled []int     `json:"shuffle_0_to_9"`
			UUID     string    `json:"uuid"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(data, &published); err != nil {
		t.Fatal(err)
	}
	if len(published.Cases) == 0 {
		t.Fatal("no cases")
	}
	numbers := func(n int) []int {
		var all []int
		for i := range n {
			all = append(all, i)
		}
		return all
	}
	for _, c := range published.Cases {
		seed, err := hex.DecodeString(c.Seed)
		if err != nil {
			t.Fatal(err)
		}
		// The published values are drawn one after another, in this order.
		r := WorkflowRandom{runtime.NewRandom(seed)}
		shuffled := numbers(10)
		check := func(name string, got, want any) {
			if !reflect.DeepEqual(got, want) {
				t.Errorf("seed %s: %s gives %v, not %v", c.Seed, name, got, want)
			}
		}
		check("next", repeat(len(c.Bits), func() string { return fmt.Sprint(r.source.Next()) }), c.Bits)
		check("Random", repeat(len(c.Floats), r.Random), c.Floats)
		check("below", repeat(len(c.Below), func() uint64 { return r.source.Below(10) }), c.Below)
		check("RandomRange", repeat(len(c.Range), func() int64 { return r.RandomRange(-50, 50) }), c.Range)
		check("Bool", repeat(len(c.Bools), r.Bool), c.Bools)
		r.Shuffle(shuffled)
		check("Shuffle", shuffled, c.Shuffled)
		check("ChooseMultiple", r.ChooseMultiple(numbers(20), 5), c.Sample)
		check("UUID", r.UUID(), c.UUID)
	}
}

func repeat[T any](n int, draw func() T) []T {
	var all []T
	for range n {
		all = append(all, draw())
	}
	return all
}
