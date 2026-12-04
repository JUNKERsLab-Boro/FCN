// Package v4 implements FCN protocol version 4: one multiplexed tunnel per
// gateway/origin pair, carrying many TCP streams. Each direction of the
// tunnel has a mirrored chunk cache (both ends apply the same updates in the
// same order, so references are short sequence numbers) and a streaming
// deflate context for literal bytes. See PROTOCOL_V4.md.
package v4

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Frame kinds (high nibble of the first byte). The low nibble carries flags.
const (
	kLit    = 0x1 // literal bytes: stream, len, bytes
	kGroup  = 0x2 // deflate-compressed run of frames: rawLen, compLen, bytes
	kRef    = 0x3 // cached chunks: stream, distance, count, check(u32)
	kOpen   = 0x4 // new stream (gateway -> origin): stream
	kFin    = 0x5 // sender's direction of stream ended cleanly: stream
	kRst    = 0x6 // sender's direction of stream aborted: stream, code
	kStop   = 0x7 // receiver asks sender to stop sending on stream: stream, code
	kWindow = 0x8 // flow-control credit: stream, increment
	kPing   = 0x9 // keepalive: 8 opaque bytes
	kPong   = 0xA // keepalive answer: 8 opaque bytes
	kGoAway = 0xB // sender closes the tunnel: code

	flagChunkEnd = 0x1 // literal completes a chunk; receiver registers it
	flagNoCache  = 0x2 // literal belongs to no chunk; receiver only delivers it
)

// Protocol limits. They bound every buffer a peer can make us allocate.
const (
	maxLiteral  = 64 << 10  // raw bytes in one literal frame
	maxGroupRaw = 128 << 10 // decompressed bytes of one group
	maxCompLen  = maxGroupRaw + 1024
	MaxChunk    = 64 << 10     // longest chunk (receiver enforces)
	maxRefCount = 4096         // chunks in one REF run
	minWindow   = 4 * MaxChunk // see PROTOCOL_V3.md, flow control
	maxWindow   = 64 << 20
	pingLen     = 8
)

// Error codes carried by RST, STOP and GOAWAY.
const (
	CodeNone       = 0
	CodeAppClosed  = 1 // local application connection failed or vanished
	CodeDialFailed = 2 // origin could not reach the target
	CodeRefused    = 3 // stream limit reached
	CodeShutdown   = 4 // endpoint is shutting down
	CodeProtocol   = 5 // peer violated the protocol
)

var errProtocol = errors.New("fcn4: protocol violation")

func protoErr(format string, a ...any) error {
	return fmt.Errorf("%w: %s", errProtocol, fmt.Sprintf(format, a...))
}

// frameWriter appends frames to w: the tunnel's buffered writer, or the
// pending group. It is used only by the tunnel's writer goroutine.
type frameWriter struct {
	w   io.Writer
	tmp [1 + 4*binary.MaxVarintLen64 + pingLen]byte
}

// groupBuf collects the frames of the next group.
type groupBuf struct{ b []byte }

func (g *groupBuf) Write(p []byte) (int, error) {
	g.b = append(g.b, p...)
	return len(p), nil
}

func (fw *frameWriter) head(kind, flags byte, fields ...uint64) error {
	_, err := fw.w.Write(fw.headBuf(kind, flags, fields...))
	return err
}

// headBuf encodes a frame head into fw.tmp.
func (fw *frameWriter) headBuf(kind, flags byte, fields ...uint64) []byte {
	b := fw.tmp[:0]
	b = append(b, kind<<4|flags&0x0f)
	for _, f := range fields {
		b = binary.AppendUvarint(b, f)
	}
	return b
}

func (fw *frameWriter) lit(sid uint64, flags byte, p []byte) error {
	if err := fw.head(kLit, flags, sid, uint64(len(p))); err != nil {
		return err
	}
	_, err := fw.w.Write(p)
	return err
}

func (fw *frameWriter) group(rawLen int, comp []byte) error {
	if err := fw.head(kGroup, 0, uint64(rawLen), uint64(len(comp))); err != nil {
		return err
	}
	_, err := fw.w.Write(comp)
	return err
}

func (fw *frameWriter) ref(sid, dist, count uint64, check uint32) error {
	b := binary.BigEndian.AppendUint32(fw.headBuf(kRef, 0, sid, dist, count), check)
	_, err := fw.w.Write(b)
	return err
}

func (fw *frameWriter) ping(kind byte, data [pingLen]byte) error {
	b := append(fw.headBuf(kind, 0), data[:]...)
	_, err := fw.w.Write(b)
	return err
}

func endFlag(chunkEnd bool) byte {
	if chunkEnd {
		return flagChunkEnd
	}
	return 0
}

// frame is a decoded frame. payload is owned by the caller after readFrame.
type frame struct {
	kind, flags byte
	sid         uint64
	a, b        uint64 // kind-specific fields (see readFrame)
	check       uint32
	payload     []byte
	ping        [pingLen]byte
	shared      bool // payload is part of a group buffer
}

// frameSource is what frames are decoded from: the tunnel's buffered
// reader, or the decompressed bytes of a group.
type frameSource interface {
	io.Reader
	io.ByteReader
}

// sliceSource reads frames from a decompressed group. Literal payloads are
// sub-slices of the group buffer, not copies.
type sliceSource struct {
	b   []byte
	off int
}

func (s *sliceSource) Read(p []byte) (int, error) {
	if s.off >= len(s.b) {
		return 0, io.EOF
	}
	n := copy(p, s.b[s.off:])
	s.off += n
	return n, nil
}

func (s *sliceSource) ReadByte() (byte, error) {
	if s.off >= len(s.b) {
		return 0, io.EOF
	}
	c := s.b[s.off]
	s.off++
	return c, nil
}

func (s *sliceSource) take(n int) ([]byte, error) {
	if len(s.b)-s.off < n {
		s.off = len(s.b)
		return nil, io.ErrUnexpectedEOF
	}
	p := s.b[s.off : s.off+n : s.off+n]
	s.off += n
	return p, nil
}

func readPayload(r frameSource, n int) ([]byte, error) {
	if s, ok := r.(*sliceSource); ok {
		return s.take(n)
	}
	p := make([]byte, n)
	_, err := io.ReadFull(r, p)
	return p, err
}

// readFrame decodes one frame. Field meaning by kind:
//
//	LIT:    a = len, payload
//	GROUP:  a = rawLen, payload = compressed frames
//	REF:    a = distance, b = count, check
//	RST, STOP: a = code
//	WINDOW: a = increment
//	GOAWAY: a = code (sid unused)
//
// scratch, if not nil, holds a reusable buffer for GROUP payloads, which are
// only needed until they are decompressed.
func readFrame(r frameSource, scratch *[]byte) (frame, error) {
	var f frame
	h, err := r.ReadByte()
	if err != nil {
		return f, err // io.EOF here is a clean end at a frame boundary
	}
	f.kind, f.flags = h>>4, h&0x0f
	// The fields are read without closures or io.ReadFull into f, so f
	// stays on the stack (one heap allocation less per frame).
	fr := fieldReader{r: r}
	uv := fr.uv
	switch f.kind {
	case kLit:
		f.sid, f.a = uv(), uv()
		err = fr.err
		// An empty literal is allowed only to end a chunk whose bytes were
		// all sent already.
		if err == nil && ((f.a == 0 && f.flags != flagChunkEnd) || f.a > maxLiteral) {
			return f, protoErr("literal length %d", f.a)
		}
		if err == nil && f.a > 0 {
			f.payload, err = readPayload(r, int(f.a))
		}
	case kGroup:
		var clen uint64
		f.a, clen = uv(), uv()
		err = fr.err
		if err == nil && (f.a == 0 || f.a > maxGroupRaw || clen == 0 || clen > maxCompLen) {
			return f, protoErr("group lengths %d/%d", f.a, clen)
		}
		if err == nil {
			if scratch != nil {
				if cap(*scratch) < int(clen) {
					*scratch = make([]byte, clen)
				}
				f.payload = (*scratch)[:clen]
				_, err = io.ReadFull(r, f.payload)
			} else {
				f.payload, err = readPayload(r, int(clen))
			}
		}
	case kRef:
		f.sid, f.a, f.b = uv(), uv(), uv()
		err = fr.err
		if err == nil && (f.a == 0 || f.b == 0 || f.b > maxRefCount) {
			return f, protoErr("reference distance %d count %d", f.a, f.b)
		}
		f.check = uint32(fr.be(4))
	case kOpen, kFin:
		f.sid = uv()
	case kRst, kStop, kWindow:
		f.sid, f.a = uv(), uv()
	case kPing, kPong:
		binary.BigEndian.PutUint64(f.ping[:], fr.be(8))
	case kGoAway:
		f.a = uv()
	default:
		return f, protoErr("unknown frame kind %#x", f.kind)
	}
	if err == nil {
		err = fr.err
	}
	if f.kind != kLit && f.flags != 0 {
		return f, protoErr("flags %#x on frame kind %#x", f.flags, f.kind)
	}
	if f.kind == kLit && f.flags != 0 && f.flags != flagChunkEnd && f.flags != flagNoCache {
		return f, protoErr("literal flags %#x", f.flags)
	}
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return f, protoErr("truncated frame kind %#x", f.kind)
		}
		return f, err
	}
	return f, nil
}

// fieldReader reads frame fields and remembers the first error.
type fieldReader struct {
	r   frameSource
	err error
}

func (fr *fieldReader) uv() uint64 {
	if fr.err != nil {
		return 0
	}
	v, err := binary.ReadUvarint(fr.r)
	fr.err = err
	return v
}

// be reads an n-byte big-endian value.
func (fr *fieldReader) be(n int) uint64 {
	var v uint64
	for i := 0; i < n && fr.err == nil; i++ {
		var b byte
		b, fr.err = fr.r.ReadByte()
		v = v<<8 | uint64(b)
	}
	return v
}
