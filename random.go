package orcher

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"math/bits"
)

// WorkflowRandom gives a workflow random values that a replay repeats. They
// are the values sdk-core's generator gives for the same run in any language.
type WorkflowRandom struct {
	state [4]uint64
}

func newRandom(seed []byte) *WorkflowRandom {
	r := &WorkflowRandom{}
	for i := range r.state {
		r.state[i] = binary.LittleEndian.Uint64(seed[8*i:])
	}
	if r.state == [4]uint64{} {
		// The generator cannot leave this state.
		r.state[0] = 1
	}
	return r
}

// next is the next 64 random bits (xoshiro256**).
func (r *WorkflowRandom) next() uint64 {
	s := &r.state
	result := bits.RotateLeft64(s[1]*5, 7) * 9
	t := s[1] << 17
	s[2] ^= s[0]
	s[3] ^= s[1]
	s[1] ^= s[2]
	s[0] ^= s[3]
	s[2] ^= t
	s[3] = bits.RotateLeft64(s[3], 45)
	return result
}

// below is a number in [0, n), each as likely as the others.
func (r *WorkflowRandom) below(n uint64) uint64 {
	threshold := -n % n
	for {
		if x := r.next(); x >= threshold {
			return x % n
		}
	}
}

// UUID is a random (version 4) UUID.
func (r *WorkflowRandom) UUID() string {
	var b [16]byte
	binary.LittleEndian.PutUint64(b[:], r.next())
	binary.LittleEndian.PutUint64(b[8:], r.next())
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// Random is a number in [0, 1).
func (r *WorkflowRandom) Random() float64 { return float64(r.next()>>11) / (1 << 53) }

// RandomRange is a number in [low, high). It panics when low is not below
// high.
func (r *WorkflowRandom) RandomRange(low, high int64) int64 {
	if low >= high {
		panic(fmt.Sprintf("orcher: RandomRange(%d, %d) is empty", low, high))
	}
	return low + int64(r.below(uint64(high)-uint64(low)))
}

// Bool is true or false.
func (r *WorkflowRandom) Bool() bool { return r.next()>>63 == 1 }

// Choose is one of items. It panics when there are none.
func (r *WorkflowRandom) Choose[T any](items []T) T {
	if len(items) == 0 {
		panic("orcher: Choose has no items to choose from")
	}
	return items[r.below(uint64(len(items)))]
}

// ChooseMultiple is count different items in a random order, or all of them
// when there are fewer.
func (r *WorkflowRandom) ChooseMultiple[T any](items []T, count int) []T {
	count = max(min(count, len(items)), 0)
	chosen := append([]T(nil), items...)
	for i := range count {
		j := i + int(r.below(uint64(len(chosen)-i)))
		chosen[i], chosen[j] = chosen[j], chosen[i]
	}
	return chosen[:count:count]
}

// Shuffle puts items in a random order.
func (r *WorkflowRandom) Shuffle[T any](items []T) {
	for i := len(items) - 1; i > 0; i-- {
		j := r.below(uint64(i) + 1)
		items[i], items[j] = items[j], items[i]
	}
}

// newUUID is a UUID from the system's randomness, for use outside a workflow.
func newUUID() string {
	var seed [32]byte
	_, _ = rand.Read(seed[:]) // never fails
	return newRandom(seed[:]).UUID()
}
