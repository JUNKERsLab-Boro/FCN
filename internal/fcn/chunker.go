package fcn

import (
	"fmt"
)

// Chunking selects how the byte stream is cut into chunks.
type Chunking byte

const (
	// ChunkingFixed cuts every ChunkSize bytes. A shifted or inserted byte
	// misaligns all later chunks.
	ChunkingFixed Chunking = 0
	// ChunkingCDC cuts where a rolling gear hash over the content hits a
	// boundary, so an insertion only disturbs the chunks around it.
	ChunkingCDC Chunking = 1
)

// ParseChunking converts "fixed" or "cdc" to its value.
func ParseChunking(s string) (Chunking, error) {
	switch s {
	case "fixed", "":
		return ChunkingFixed, nil
	case "cdc":
		return ChunkingCDC, nil
	}
	return 0, fmt.Errorf("unknown chunking %q (want fixed or cdc)", s)
}

func (c Chunking) String() string {
	if c == ChunkingCDC {
		return "cdc"
	}
	return "fixed"
}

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

// chunker finds chunk boundaries in a buffer that only grows at its end.
//
// For CDC, the average chunk size is ChunkSize (a power of two), with hard
// limits at ChunkSize/4 and ChunkSize*4. Scan state is kept between calls, so
// the boundary decision depends only on the bytes of the stream, not on how
// the reads were split.
type chunker struct {
	kind Chunking
	size int
	min  int
	max  int
	mask uint64
	pos  int    // bytes already scanned in the current chunk
	h    uint64 // rolling hash state
}

func newChunker(kind Chunking, size int) *chunker {
	c := &chunker{kind: kind, size: size}
	if kind == ChunkingCDC {
		c.min = max(size/4, 1)
		// The hard maximum must never exceed a frame's payload limit, or the
		// receiver rejects the frame and the session fails (review R-01).
		c.max = min(size*4, MaxPayload)
		c.mask = uint64(size - 1)
	}
	return c
}

// cut returns the length of the next chunk at the start of buf, or -1 if more
// input is needed. After a cut the caller must drop those bytes and call reset.
func (c *chunker) cut(buf []byte) int {
	if c.kind == ChunkingFixed {
		if len(buf) >= c.size {
			return c.size
		}
		return -1
	}
	// Hot loop: keep the rolling state in locals so the compiler can keep it
	// in registers. The state is written back only when the scan stops.
	h, pos := c.h, c.pos
	lo, hi, mask := c.min, c.max, c.mask
	for ; pos < len(buf); pos++ {
		h = h<<1 + gear[buf[pos]]
		n := pos + 1
		if n < lo {
			continue
		}
		if n >= hi || h&mask == 0 {
			c.h, c.pos = h, pos
			return n
		}
	}
	c.h, c.pos = h, pos
	return -1
}

func (c *chunker) reset() {
	c.pos = 0
	c.h = 0
}
