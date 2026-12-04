package fcn

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"fcn/internal/cache"
	"fcn/internal/chunk"
)

type inflightEntry struct {
	hash chunk.Hash
	data []byte
}

type senderStats struct {
	chunks, hits, misses, retransmits, payloadBytes uint64
}

// sender turns an outgoing byte stream into chunk frames.
//
// It keeps the data of every reference it has sent until the receiver
// acknowledges it, so a NACK can be answered without the reference having to
// remain in the cache.
type sender struct {
	cache      *cache.Cache
	ob         *outbox
	chunkSize  int
	chunking   Chunking
	window     int
	flushDelay time.Duration

	mu       sync.Mutex
	cond     *sync.Cond
	nextSeq  uint64
	inflight map[uint64]inflightEntry
	err      error
	stats    senderStats
}

func newSender(c *cache.Cache, ob *outbox, cfg Config) *sender {
	s := &sender{
		cache:      c,
		ob:         ob,
		chunkSize:  cfg.ChunkSize,
		chunking:   cfg.Chunking,
		window:     cfg.Window,
		flushDelay: cfg.FlushDelay,
		inflight:   make(map[uint64]inflightEntry),
	}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// pump reads src, cuts it into chunks, and sends them followed by FIN. It
// returns once the receiver has acknowledged every reference.
//
// Chunks are full-size where possible. A partial chunk is flushed after
// flushDelay of input idleness so interactive traffic is not held back. A
// flush shifts the chunk grid, which reduces matches for later repeats.
func (s *sender) pump(src io.Reader) error {
	type piece struct {
		b   []byte
		err error
	}
	ch := make(chan piece, 16)
	quit := make(chan struct{})
	defer close(quit)
	go func() {
		for {
			buf := make([]byte, 32<<10)
			n, err := src.Read(buf)
			if n > 0 {
				select {
				case ch <- piece{b: buf[:n]}:
				case <-quit:
					return
				}
			}
			if err != nil {
				select {
				case ch <- piece{err: err}:
				case <-quit:
				}
				return
			}
		}
	}()

	ck := newChunker(s.chunking, s.chunkSize)
	var pend []byte
	for {
		var flush <-chan time.Time
		if len(pend) > 0 {
			flush = time.After(s.flushDelay)
		}
		select {
		case p := <-ch:
			if p.err != nil {
				if len(pend) > 0 {
					if err := s.sendChunk(pend); err != nil {
						return err
					}
				}
				if errors.Is(p.err, io.EOF) {
					return s.finish()
				}
				return p.err
			}
			pend = append(pend, p.b...)
			for {
				n := ck.cut(pend)
				if n < 0 {
					break
				}
				if err := s.sendChunk(pend[:n]); err != nil {
					return err
				}
				pend = pend[n:]
				ck.reset()
			}
		case <-flush:
			// Idle: send what is buffered so interactive traffic is not held back.
			if err := s.sendChunk(pend); err != nil {
				return err
			}
			pend = nil
			ck.reset()
		}
	}
}

func (s *sender) sendChunk(data []byte) error {
	h := chunk.Sum(data)

	s.mu.Lock()
	for len(s.inflight) >= s.window && s.err == nil {
		s.cond.Wait()
	}
	if s.err != nil {
		err := s.err
		s.mu.Unlock()
		return err
	}
	seq := s.nextSeq
	s.nextSeq++
	s.stats.chunks++
	s.stats.payloadBytes += uint64(len(data))

	var f frame
	if cached, ok := s.cache.Get(h); ok {
		s.stats.hits++
		s.inflight[seq] = inflightEntry{hash: h, data: cached}
		f = frame{typ: typeRef, seq: seq, hash: h}
	} else {
		s.stats.misses++
		cp := append([]byte(nil), data...)
		s.cache.Put(h, cp)
		f = frame{typ: typeData, seq: seq, hash: h, payload: cp}
	}
	s.mu.Unlock()
	return s.ob.pushData(f)
}

// finish sends FIN and waits until every reference is acknowledged.
func (s *sender) finish() error {
	s.mu.Lock()
	seq := s.nextSeq
	s.mu.Unlock()
	if err := s.ob.pushData(frame{typ: typeFin, seq: seq}); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.inflight) > 0 && s.err == nil {
		s.cond.Wait()
	}
	return s.err
}

func (s *sender) onAck(upTo uint64) {
	s.mu.Lock()
	for seq := range s.inflight {
		if seq < upTo {
			delete(s.inflight, seq)
		}
	}
	s.mu.Unlock()
	s.cond.Broadcast()
}

// onNack answers a cache miss on the receiver by resending the chunk as a
// literal. The retransmission goes through the control queue so the reader
// never blocks on it.
func (s *sender) onNack(seq uint64) error {
	s.mu.Lock()
	e, ok := s.inflight[seq]
	if ok {
		s.stats.retransmits++
	}
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("fcn: NACK for unacknowledged seq %d", seq)
	}
	s.ob.pushCtrl(frame{typ: typeData, seq: seq, hash: e.hash, payload: e.data})
	return nil
}

func (s *sender) abort(err error) {
	s.mu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.mu.Unlock()
	s.cond.Broadcast()
}

func (s *sender) snapshot() senderStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}
