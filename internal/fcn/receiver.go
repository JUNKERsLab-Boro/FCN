package fcn

import (
	"fmt"
	"io"
	"sync/atomic"

	"fcn/internal/cache"
	"fcn/internal/chunk"
)

const ackEvery = 32

// maxPendingBytes bounds the payload the receiver holds for in-order delivery.
// A peer that keeps sending past a missing sequence number cannot grow memory
// without limit; the session fails instead (review R-07).
const maxPendingBytes = 64 << 20

type slot struct {
	data  []byte
	ready bool
}

// receiver reassembles the peer's byte stream in order and writes it to dst.
// It is driven from a single goroutine, the session reader.
type receiver struct {
	cache *cache.Cache
	ob    *outbox
	dst   io.Writer

	next         uint64
	pendingBytes int
	pending      map[uint64]*slot
	nacked       map[uint64]bool
	finSeen      bool
	finSeq       uint64
	sinceAck     int

	nacks     atomic.Uint64
	delivered atomic.Uint64
	finished  atomic.Bool
	done      chan struct{}
}

func newReceiver(c *cache.Cache, ob *outbox, dst io.Writer) *receiver {
	return &receiver{
		cache:   c,
		ob:      ob,
		dst:     dst,
		pending: make(map[uint64]*slot),
		nacked:  make(map[uint64]bool),
		done:    make(chan struct{}),
	}
}

func (r *receiver) slot(seq uint64) *slot {
	s, ok := r.pending[seq]
	if !ok {
		s = &slot{}
		r.pending[seq] = s
	}
	return s
}

func (r *receiver) handle(f frame) error {
	switch f.typ {
	case typeData:
		if chunk.Sum(f.payload) != f.hash {
			return fmt.Errorf("fcn: integrity check failed for seq %d", f.seq)
		}
		r.cache.Put(f.hash, f.payload)
		if f.seq < r.next {
			return nil
		}
		if err := r.accept(f.seq, f.payload); err != nil {
			return err
		}

	case typeRaw:
		// Literal bytes that the sender did not cache: no hash to check and
		// nothing to store. They join the ordered stream like any chunk.
		if f.seq < r.next {
			return nil
		}
		if err := r.accept(f.seq, f.payload); err != nil {
			return err
		}

	case typeRef:
		if f.seq < r.next {
			return nil
		}
		s := r.slot(f.seq)
		if s.ready {
			return nil
		}
		if data, ok := r.cache.Get(f.hash); ok {
			if r.pendingBytes+len(data) > maxPendingBytes {
				return errPendingLimit
			}
			s.data = data
			s.ready = true
			r.pendingBytes += len(data)
		} else if !r.nacked[f.seq] {
			r.nacked[f.seq] = true
			r.nacks.Add(1)
			r.ob.pushCtrl(frame{typ: typeNack, seq: f.seq})
		}

	case typeFin:
		r.finSeen = true
		r.finSeq = f.seq

	default:
		return fmt.Errorf("fcn: unexpected frame type %d", f.typ)
	}
	return r.flush()
}

func (r *receiver) flush() error {
	for {
		s, ok := r.pending[r.next]
		if !ok || !s.ready {
			break
		}
		if _, err := r.dst.Write(s.data); err != nil {
			return err
		}
		r.delivered.Add(uint64(len(s.data)))
		r.pendingBytes -= len(s.data)
		delete(r.pending, r.next)
		delete(r.nacked, r.next)
		r.next++
		r.sinceAck++
		if r.sinceAck >= ackEvery {
			r.ob.pushCtrl(frame{typ: typeAck, seq: r.next})
			r.sinceAck = 0
		}
	}
	if r.finSeen && r.next == r.finSeq && !r.finished.Load() {
		r.ob.pushCtrl(frame{typ: typeAck, seq: r.next})
		if cw, ok := r.dst.(interface{ CloseWrite() error }); ok {
			if err := cw.CloseWrite(); err != nil {
				return err
			}
		}
		r.finished.Store(true)
		close(r.done)
	}
	return nil
}

func (r *receiver) isFinished() bool {
	return r.finished.Load()
}

var errPendingLimit = fmt.Errorf("fcn: receive buffer limit of %d bytes exceeded", maxPendingBytes)

// accept stores a literal chunk for seq, enforcing the buffer limit.
func (r *receiver) accept(seq uint64, data []byte) error {
	if seq < r.next {
		return nil
	}
	s := r.slot(seq)
	if s.ready {
		return nil
	}
	if r.pendingBytes+len(data) > maxPendingBytes {
		return errPendingLimit
	}
	s.data = data
	s.ready = true
	r.pendingBytes += len(data)
	return nil
}
