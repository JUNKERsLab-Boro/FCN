// Package fcn implements the chunk-cache transfer protocol used inside the
// tunnel. Each direction of a session is an ordered stream of frames. Data
// chunks are sent literally the first time; repeated chunks are sent as
// references to the receiver's cache. A reference that misses on the receiver
// is recovered with NACK and a retransmitted literal, so the byte stream is
// never corrupted.
package fcn

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"fcn/internal/chunk"
)

// MaxPayload bounds the size of a single chunk on the wire.
const MaxPayload = 4 << 20

const (
	typeData byte = 1 // literal chunk; payload carried, hash verified by receiver
	typeRef  byte = 2 // reference to a chunk the receiver should have cached
	typeFin  byte = 3 // end of stream; seq is the total number of chunks
	typeNack byte = 4 // receiver asks for seq again as literal data (control)
	typeAck  byte = 5 // receiver has delivered all seq < Seq (control)
	typeRaw  byte = 6 // literal bytes that are not cached and not hashed (small/interactive)

)

type frame struct {
	typ     byte
	seq     uint64
	hash    chunk.Hash
	payload []byte
}

var errBadFrame = errors.New("fcn: malformed frame")

// Wire format (version 2):
//
//	type    1 byte
//	seq     uvarint
//	hash    32 bytes, only for typeData and typeRef
//	length  uvarint payload length (0 for control frames)
//	payload length bytes
//
// A RAW frame with a small sequence number and payload costs about 3 bytes
// of header, against 45 for the fixed header of version 1.

func hasHash(typ byte) bool { return typ == typeData || typ == typeRef }

func writeFrame(w *bufio.Writer, f frame) error {
	var hdr [1 + binary.MaxVarintLen64 + chunk.Len + binary.MaxVarintLen64]byte
	n := 0
	hdr[n] = f.typ
	n++
	n += binary.PutUvarint(hdr[n:], f.seq)
	if hasHash(f.typ) {
		n += copy(hdr[n:], f.hash[:])
	}
	n += binary.PutUvarint(hdr[n:], uint64(len(f.payload)))
	if _, err := w.Write(hdr[:n]); err != nil {
		return err
	}
	if len(f.payload) > 0 {
		if _, err := w.Write(f.payload); err != nil {
			return err
		}
	}
	return w.Flush()
}

func readFrame(r *bufio.Reader) (frame, error) {
	typ, err := r.ReadByte()
	if err != nil {
		return frame{}, err
	}
	var f frame
	f.typ = typ
	switch typ {
	case typeData, typeRef, typeFin, typeNack, typeAck, typeRaw:
	default:
		return frame{}, fmt.Errorf("%w: unknown type %d", errBadFrame, typ)
	}
	if f.seq, err = binary.ReadUvarint(r); err != nil {
		return frame{}, wrapEOF(err)
	}
	if hasHash(typ) {
		if _, err := io.ReadFull(r, f.hash[:]); err != nil {
			return frame{}, wrapEOF(err)
		}
	}
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return frame{}, wrapEOF(err)
	}
	if n > MaxPayload || ((typ != typeData && typ != typeRaw) && n != 0) {
		return frame{}, fmt.Errorf("%w: bad length %d for type %d", errBadFrame, n, typ)
	}
	if n > 0 {
		f.payload = make([]byte, n)
		if _, err := io.ReadFull(r, f.payload); err != nil {
			return frame{}, wrapEOF(err)
		}
	}
	return f, nil
}

// wrapEOF keeps a clean end of stream at a frame boundary as io.EOF, and
// reports a stream that ends inside a frame as malformed.
func wrapEOF(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: truncated frame", errBadFrame)
	}
	return err
}
