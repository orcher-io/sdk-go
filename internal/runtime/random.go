package runtime

import (
	"encoding/binary"
	"fmt"
	"math/bits"
)

// Random gives the values sdk-core's generator gives for the same seed.
type Random struct {
	state [4]uint64
}

// NewRandom is the generator of a seed of 32 bytes.
func NewRandom(seed []byte) *Random {
	r := &Random{}
	for i := range r.state {
		r.state[i] = binary.LittleEndian.Uint64(seed[8*i:])
	}
	if r.state == [4]uint64{} {
		// The generator cannot leave this state.
		r.state[0] = 1
	}
	return r
}

// Next is the next 64 random bits (xoshiro256**).
func (r *Random) Next() uint64 {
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

// Below is a number in [0, n), each as likely as the others.
func (r *Random) Below(n uint64) uint64 {
	threshold := -n % n
	for {
		if x := r.Next(); x >= threshold {
			return x % n
		}
	}
}

// UUID is a random (version 4) UUID.
func (r *Random) UUID() string {
	var b [16]byte
	binary.LittleEndian.PutUint64(b[:], r.Next())
	binary.LittleEndian.PutUint64(b[8:], r.Next())
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}
