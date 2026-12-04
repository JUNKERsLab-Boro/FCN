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

	headerLen = 1 + 8 + chunk.Len + 4
)

type frame struct {
	typ     byte
	seq     uint64
	hash    chunk.Hash
	payload []byte
}

var errBadFrame = errors.New("fcn: malformed frame")

func writeFrame(w *bufio.Writer, f frame) error {
	var hdr [headerLen]byte
	hdr[0] = f.typ
	binary.BigEndian.PutUint64(hdr[1:9], f.seq)
	copy(hdr[9:9+chunk.Len], f.hash[:])
	binary.BigEndian.PutUint32(hdr[9+chunk.Len:], uint32(len(f.payload)))
	if _, err := w.Write(hdr[:]); err != nil {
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
	var hdr [headerLen]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return frame{}, err
	}
	var f frame
	f.typ = hdr[0]
	f.seq = binary.BigEndian.Uint64(hdr[1:9])
	copy(f.hash[:], hdr[9:9+chunk.Len])
	n := binary.BigEndian.Uint32(hdr[9+chunk.Len:])
	switch f.typ {
	case typeData, typeRef, typeFin, typeNack, typeAck, typeRaw:
	default:
		return frame{}, fmt.Errorf("%w: unknown type %d", errBadFrame, f.typ)
	}
	if n > MaxPayload || (f.typ != typeData && f.typ != typeRaw && n != 0) {
		return frame{}, fmt.Errorf("%w: bad length %d for type %d", errBadFrame, n, f.typ)
	}
	if n > 0 {
		f.payload = make([]byte, n)
		if _, err := io.ReadFull(r, f.payload); err != nil {
			return frame{}, err
		}
	}
	return f, nil
}
