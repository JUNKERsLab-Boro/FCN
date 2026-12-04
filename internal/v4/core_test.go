package v4

import (
	"bufio"
	"bytes"
	"math/rand"
	"testing"
)

func randBytes(rng *rand.Rand, n int) []byte {
	b := make([]byte, n)
	rng.Read(b)
	return b
}

// Compressed literals must round-trip across many frames that share history,
// including mixed compressible and random data and the adaptive bypass.
func TestDeflateInflateStream(t *testing.T) {
	for _, level := range []int{1, 6, 9} {
		d, err := newDeflater(level)
		if err != nil {
			t.Fatal(err)
		}
		f := newInflater()
		rng := rand.New(rand.NewSource(int64(level)))
		phrase := []byte("minecraft:player_position x=12.5 y=64.0 z=-301.25 ")
		var totalRaw, totalComp int
		for i := 0; i < 2000; i++ {
			var p []byte
			switch rng.Intn(4) {
			case 0:
				p = randBytes(rng, 1+rng.Intn(4000))
			case 1:
				p = bytes.Repeat(phrase, 1+rng.Intn(40))
			case 2:
				p = phrase[:1+rng.Intn(len(phrase)-1)]
			default:
				p = randBytes(rng, 1+rng.Intn(maxLiteral))
			}
			if !d.use(len(p)) {
				continue // sent raw: not part of the deflate history
			}
			comp, err := d.compress(p)
			if err != nil {
				t.Fatal(err)
			}
			got, err := f.decompress(append([]byte(nil), comp...), len(p))
			if err != nil {
				t.Fatalf("level %d frame %d (%d bytes): %v", level, i, len(p), err)
			}
			if !bytes.Equal(got, p) {
				t.Fatalf("level %d frame %d: content mismatch", level, i)
			}
			totalRaw += len(p)
			totalComp += len(comp)
		}
		t.Logf("level %d: %d -> %d bytes", level, totalRaw, totalComp)
	}
}

func TestInflateRejectsWrongLength(t *testing.T) {
	d, _ := newDeflater(1)
	f := newInflater()
	comp, _ := d.compress([]byte("hello world"))
	if _, err := f.decompress(comp, 5); err == nil {
		t.Fatal("expected error for declared length shorter than content")
	}
}

// Small repeated messages must compress well thanks to shared history.
func TestSmallMessagesCompressWithHistory(t *testing.T) {
	// Go's deflate emits stored blocks for tiny flushed inputs at levels 1-6;
	// level 9 (the default) uses the shared history.
	d, _ := newDeflater(9)
	f := newInflater()
	msg := []byte{0x12, 0x00, 0x1c, 0x40, 0x29, 0x00, 0x00, 0x00, 0x00, 0x00, 0x40, 0x50, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xc0, 0x72, 0xd4, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01}
	var comp int
	for i := 0; i < 100; i++ {
		m := append([]byte(nil), msg...)
		m[5] = byte(i)
		c, err := d.compress(m)
		if err != nil {
			t.Fatal(err)
		}
		got, err := f.decompress(append([]byte(nil), c...), len(m))
		if err != nil || !bytes.Equal(got, m) {
			t.Fatalf("round trip %d: %v", i, err)
		}
		comp += len(c)
	}
	if avg := float64(comp) / 100; avg > float64(len(msg))/2 {
		t.Fatalf("average compressed size %.1f for %d-byte messages; history is not helping", avg, len(msg))
	}
}

// Boundaries depend only on content, not on how the stream is split.
func TestChunkerIndependentOfReadSizes(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	data := randBytes(rng, 1<<20)
	cuts := func(step func() int) []int {
		c := newChunker(2048)
		var out []int
		pos := 0
		for pos < len(data) {
			n := min2(step(), len(data)-pos)
			p := data[pos : pos+n]
			off := 0
			for {
				k := c.next(p[off:])
				if k < 0 {
					break
				}
				off += k
				out = append(out, pos+off)
			}
			pos += n
		}
		return out
	}
	a := cuts(func() int { return 1 << 20 })
	b := cuts(func() int { return 1 + rng.Intn(100) })
	if len(a) < 100 || len(a) != len(b) {
		t.Fatalf("cut counts %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("cut %d differs: %d vs %d", i, a[i], b[i])
		}
	}
	prev := 0
	min, max := ChunkParams(2048)
	for i, c := range a {
		if l := c - prev; l > max || (l < min && i != len(a)-1) {
			t.Fatalf("chunk %d length %d outside %d..%d", i, l, min, max)
		}
		prev = c
	}
}

// Two mirrors fed the same operations stay identical, including evictions.
func TestMirrorsStayIdentical(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	a, b := newMirror(200<<10), newMirror(200<<10)
	pool := make([][]byte, 300)
	for i := range pool {
		pool[i] = randBytes(rng, 512+rng.Intn(4096))
	}
	for i := 0; i < 20000; i++ {
		p := pool[rng.Intn(len(pool))]
		ka := a.hash(p)
		ea := a.lookup(p, ka)
		if ea != nil {
			// Sender sends a reference by id; receiver resolves it.
			eb := b.get(ea.id)
			if eb == nil || !bytes.Equal(eb.data, p) || eb.sum != ea.sum {
				t.Fatalf("op %d: receiver mirror lacks id %d", i, ea.id)
			}
			a.touch(ea)
			b.touch(eb)
		} else {
			a.insert(append([]byte(nil), p...), ka)
			b.register(append([]byte(nil), p...), false)
		}
		if a.nextID != b.nextID || a.used != b.used {
			t.Fatalf("op %d: mirrors diverged", i)
		}
	}
	if a.evictions == 0 {
		t.Fatal("test did not exercise eviction")
	}
}

func TestReadFrameRejectsGarbage(t *testing.T) {
	cases := [][]byte{
		{0xf0},                             // unknown kind
		{kLit<<4 | 0, 1, 0},                // zero-length literal
		{kLit<<4 | 0, 1, 5, 'a'},           // truncated
		{kRef<<4 | 0, 1, 0, 1, 0, 0, 0, 0}, // distance 0
		{kOpen<<4 | 1, 1},                  // flags on control
		{kGroup<<4 | 0, 0xff, 0xff, 0xff, 0x7f, 1, 0}, // group raw length too large
		{kGroup<<4 | 1, 4, 1, 0},                      // flags on group
		{kLit<<4 | 3, 1, 1, 'a'},                      // chunk_end and nocache together
		{kLit<<4 | 2, 1, 0},                           // empty uncached literal
		{kLit<<4 | 0, 1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}, // varint overflow
	}
	for i, c := range cases {
		_, err := readFrame(bufio.NewReader(bytes.NewReader(c)), nil)
		if err == nil {
			t.Errorf("case %d: accepted garbage %x", i, c)
		}
	}
}
