// Package v3 implements FCN protocol version 3: one multiplexed tunnel per
// gateway/origin pair, carrying many TCP streams. Each direction of the
// tunnel has a mirrored chunk cache (both ends apply the same updates in the
// same order, so references are short sequence numbers) and a streaming
// deflate context for literal bytes. See PROTOCOL_V3.md.
package v3

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Frame kinds (high nibble of the first byte). The low nibble carries flags.
const (
	kLit    = 0x1 // literal bytes: stream, len, bytes
	kLitZ   = 0x2 // compressed literal: stream, rawLen, compLen, bytes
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
)

// Protocol limits. They bound every buffer a peer can make us allocate.
const (
	maxLiteral  = 64 << 10 // raw bytes in one literal frame
	maxCompLen  = maxLiteral + 1024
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

var errProtocol = errors.New("fcn3: protocol violation")

func protoErr(format string, a ...any) error {
	return fmt.Errorf("%w: %s", errProtocol, fmt.Sprintf(format, a...))
}

// frameWriter appends frames to a buffered writer. It is used only by the
// tunnel's writer goroutine.
type frameWriter struct {
	w   *bufio.Writer
	tmp [1 + 4*binary.MaxVarintLen64 + 4]byte
}

func (fw *frameWriter) head(kind, flags byte, fields ...uint64) error {
	b := fw.tmp[:0]
	b = append(b, kind<<4|flags&0x0f)
	for _, f := range fields {
		b = binary.AppendUvarint(b, f)
	}
	_, err := fw.w.Write(b)
	return err
}

func (fw *frameWriter) lit(sid uint64, chunkEnd bool, p []byte) error {
	if err := fw.head(kLit, endFlag(chunkEnd), sid, uint64(len(p))); err != nil {
		return err
	}
	_, err := fw.w.Write(p)
	return err
}

func (fw *frameWriter) litz(sid uint64, chunkEnd bool, rawLen int, comp []byte) error {
	if err := fw.head(kLitZ, endFlag(chunkEnd), sid, uint64(rawLen), uint64(len(comp))); err != nil {
		return err
	}
	_, err := fw.w.Write(comp)
	return err
}

func (fw *frameWriter) ref(sid, dist, count uint64, check uint32) error {
	if err := fw.head(kRef, 0, sid, dist, count); err != nil {
		return err
	}
	var c [4]byte
	binary.BigEndian.PutUint32(c[:], check)
	_, err := fw.w.Write(c[:])
	return err
}

func (fw *frameWriter) ping(kind byte, data [pingLen]byte) error {
	if err := fw.head(kind, 0); err != nil {
		return err
	}
	_, err := fw.w.Write(data[:])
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
}

// readFrame decodes one frame. Field meaning by kind:
//
//	LIT:    a = len, payload
//	LITZ:   a = rawLen, payload = compressed bytes
//	REF:    a = distance, b = count, check
//	RST, STOP: a = code
//	WINDOW: a = increment
//	GOAWAY: a = code (sid unused)
func readFrame(r *bufio.Reader) (frame, error) {
	var f frame
	h, err := r.ReadByte()
	if err != nil {
		return f, err // io.EOF here is a clean end at a frame boundary
	}
	f.kind, f.flags = h>>4, h&0x0f
	uv := func() uint64 {
		if err != nil {
			return 0
		}
		var v uint64
		v, err = binary.ReadUvarint(r)
		return v
	}
	switch f.kind {
	case kLit:
		f.sid, f.a = uv(), uv()
		if err == nil && (f.a == 0 || f.a > maxLiteral) {
			return f, protoErr("literal length %d", f.a)
		}
		if err == nil {
			f.payload = make([]byte, f.a)
			_, err = io.ReadFull(r, f.payload)
		}
	case kLitZ:
		var clen uint64
		f.sid, f.a, clen = uv(), uv(), uv()
		if err == nil && (f.a == 0 || f.a > maxLiteral || clen == 0 || clen > maxCompLen) {
			return f, protoErr("compressed literal lengths %d/%d", f.a, clen)
		}
		if err == nil {
			f.payload = make([]byte, clen)
			_, err = io.ReadFull(r, f.payload)
		}
	case kRef:
		f.sid, f.a, f.b = uv(), uv(), uv()
		if err == nil && (f.a == 0 || f.b == 0 || f.b > maxRefCount) {
			return f, protoErr("reference distance %d count %d", f.a, f.b)
		}
		if err == nil {
			var c [4]byte
			_, err = io.ReadFull(r, c[:])
			f.check = binary.BigEndian.Uint32(c[:])
		}
	case kOpen, kFin:
		f.sid = uv()
	case kRst, kStop, kWindow:
		f.sid, f.a = uv(), uv()
	case kPing, kPong:
		_, err = io.ReadFull(r, f.ping[:])
	case kGoAway:
		f.a = uv()
	default:
		return f, protoErr("unknown frame kind %#x", f.kind)
	}
	if f.kind != kLit && f.kind != kLitZ && f.flags != 0 {
		return f, protoErr("flags %#x on frame kind %#x", f.flags, f.kind)
	}
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return f, protoErr("truncated frame kind %#x", f.kind)
		}
		return f, err
	}
	return f, nil
}
