package v4

import (
	"fmt"
	"math/bits"
)

// gear is a fixed pseudo-random table (splitmix64) for the rolling hash.
var gear = func() [256]uint64 {
	var t [256]uint64
	x := uint64(0x9E3779B97F4A7C15)
	for i := range t {
		x += 0x9E3779B97F4A7C15
		z := x
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
		z = (z ^ (z >> 27)) * 0x94D049BB133111EB
		t[i] = z ^ (z >> 31)
	}
	return t
}()

// chunker finds content-defined chunk boundaries (FastCDC with normalized
// chunking) in a byte stream that is fed in arbitrary pieces.
//
// Only the sender runs it: the receiver learns boundaries from the
// chunk-end flag, so the two ends never have to agree on chunker settings.
// The state survives across calls and is reset only at a boundary, so a cut
// depends on the stream content alone, never on read sizes or flush timing.
type chunker struct {
	min, avg, max int
	maskS, maskL  uint64 // stricter mask before avg, looser after
	n             int    // bytes in the current chunk so far
	h             uint64
}

// ChunkParams returns min, avg, max for an average chunk size.
func ChunkParams(avg int) (min, max int) {
	return avg / 4, min2(avg*4, MaxChunk)
}

func validAvg(avg int) error {
	if avg < 256 || avg > MaxChunk/4 || avg&(avg-1) != 0 {
		return fmt.Errorf("chunk average %d must be a power of two in 256..%d", avg, MaxChunk/4)
	}
	return nil
}

func newChunker(avg int) *chunker {
	b := bits.TrailingZeros(uint(avg))
	c := &chunker{avg: avg}
	c.min, c.max = ChunkParams(avg)
	// Masks use the high bits of the gear hash: they depend on the last 64
	// bytes, unlike the low bits, which see only the last few bytes.
	c.maskS = ^uint64(0) << (64 - (b + 1))
	c.maskL = ^uint64(0) << (64 - (b - 1))
	return c
}

// next scans p, the next bytes of the stream. It returns the length of the
// prefix of p that completes the current chunk, or -1 if p does not complete
// it. After a cut the chunker is positioned at the start of the next chunk.
func (c *chunker) next(p []byte) int {
	n, h := c.n, c.h
	lo, avg, hi := c.min, c.avg, c.max
	ms, ml := c.maskS, c.maskL
	i := 0
	// The first min bytes of a chunk are never a boundary: skip them.
	if n < lo {
		skip := min2(lo-n, len(p))
		n += skip
		i = skip
	}
	for ; i < len(p); i++ {
		h = h<<1 + gear[p[i]]
		n++
		if n < avg {
			if h&ms == 0 {
				c.n, c.h = 0, 0
				return i + 1
			}
		} else if h&ml == 0 || n >= hi {
			c.n, c.h = 0, 0
			return i + 1
		}
	}
	c.n, c.h = n, h
	return -1
}

func min2(a, b int) int {
	if a < b {
		return a
	}
	return b
}
