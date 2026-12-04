package v4

import (
	"bytes"
	"compress/flate"
	"errors"
	"io"
)

// Compressed literals use one deflate stream per tunnel direction, so a
// small literal can match bytes from earlier literals of any stream (packet
// headers repeat a lot). Every LITZ frame ends with a sync flush; its fixed
// 4-byte tail (00 00 ff ff) is not sent and is restored by the receiver.
//
// The receiver does not keep a long-lived inflater. It decodes each frame
// with a fresh inflater state primed with the last 32 KiB of LITZ output as
// the dictionary. That is exactly the history the sender's deflater can
// reference, and it avoids any dependence on how the inflater buffers input.

const histSize = 32 << 10

var syncTail = []byte{0x00, 0x00, 0xff, 0xff}

// finalTail is the sync tail plus an empty final stored block, so the
// per-frame inflater reaches a clean end of stream.
var finalTail = []byte{0x00, 0x00, 0xff, 0xff, 0x01, 0x00, 0x00, 0xff, 0xff}

type deflater struct {
	level int
	buf   bytes.Buffer
	w     *flate.Writer

	// Adaptive bypass: after a large literal that did not compress, large
	// literals are sent raw for a while (they are probably already
	// compressed or encrypted). Small literals are always compressed.
	skip int

	rawIn, compOut uint64
}

const (
	bypassMin   = 1024      // literals shorter than this are always compressed
	bypassRatio = 0.92      // compressed/raw above this counts as incompressible
	bypassSpan  = 256 << 10 // raw bytes sent uncompressed before probing again
)

func newDeflater(level int) (*deflater, error) {
	d := &deflater{level: level}
	if level == 0 {
		return d, nil
	}
	w, err := flate.NewWriter(&d.buf, level)
	if err != nil {
		return nil, err
	}
	d.w = w
	return d, nil
}

// use reports whether a literal of n bytes should be compressed.
func (d *deflater) use(n int) bool {
	if d.w == nil {
		return false
	}
	if n >= bypassMin && d.skip > 0 {
		d.skip -= n
		return false
	}
	return true
}

// compress feeds p into the stream and returns the frame payload. The
// returned slice is valid until the next call.
func (d *deflater) compress(p []byte) ([]byte, error) {
	d.buf.Reset()
	if _, err := d.w.Write(p); err != nil {
		return nil, err
	}
	if err := d.w.Flush(); err != nil {
		return nil, err
	}
	out := d.buf.Bytes()
	if !bytes.HasSuffix(out, syncTail) {
		return nil, errors.New("fcn4: deflate flush without sync tail")
	}
	out = out[:len(out)-len(syncTail)]
	if len(p) >= bypassMin && float64(len(out)) > bypassRatio*float64(len(p)) {
		d.skip = bypassSpan
	}
	d.rawIn += uint64(len(p))
	d.compOut += uint64(len(out))
	return out, nil
}

// inflater decodes LITZ frames.
type inflater struct {
	r    io.ReadCloser
	hist []byte // last histSize bytes of LITZ output (cap 2*histSize)
	src  tailReader
}

func newInflater() *inflater {
	f := &inflater{hist: make([]byte, 0, 2*histSize)}
	f.r = flate.NewReader(&f.src)
	return f
}

// decompress decodes comp into a new slice of exactly rawLen bytes.
func (f *inflater) decompress(comp []byte, rawLen int) ([]byte, error) {
	f.src = tailReader{a: comp, b: finalTail}
	if err := f.r.(flate.Resetter).Reset(&f.src, f.hist); err != nil {
		return nil, err
	}
	out := make([]byte, rawLen)
	if _, err := io.ReadFull(f.r, out); err != nil {
		return nil, protoErr("inflate: %v", err)
	}
	var one [1]byte
	if n, err := f.r.Read(one[:]); n != 0 || err != io.EOF {
		return nil, protoErr("inflate: literal longer than declared %d bytes", rawLen)
	}
	f.remember(out)
	return out, nil
}

func (f *inflater) remember(p []byte) {
	if len(p) >= histSize {
		f.hist = append(f.hist[:0], p[len(p)-histSize:]...)
		return
	}
	if len(f.hist)+len(p) > cap(f.hist) {
		keep := histSize - len(p)
		copy(f.hist, f.hist[len(f.hist)-keep:])
		f.hist = f.hist[:keep]
	}
	f.hist = append(f.hist, p...)
	if len(f.hist) > histSize {
		// The dictionary passed to Reset is the last histSize bytes.
		// Keeping a little more is fine; Reset uses only the tail.
	}
}

// tailReader reads a then b. It implements io.ByteReader, so the inflater
// does not wrap it in its own buffer.
type tailReader struct {
	a, b []byte
}

func (t *tailReader) Read(p []byte) (int, error) {
	if len(t.a) == 0 {
		t.a, t.b = t.b, nil
		if len(t.a) == 0 {
			return 0, io.EOF
		}
	}
	n := copy(p, t.a)
	t.a = t.a[n:]
	return n, nil
}

func (t *tailReader) ReadByte() (byte, error) {
	if len(t.a) == 0 {
		t.a, t.b = t.b, nil
		if len(t.a) == 0 {
			return 0, io.EOF
		}
	}
	c := t.a[0]
	t.a = t.a[1:]
	return c, nil
}
