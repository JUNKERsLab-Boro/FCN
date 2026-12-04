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
	chunks, hits, misses, raw, retransmits, payloadBytes uint64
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
	maxWait    time.Duration
	minCache   int // pieces at least this long are cached as chunks; shorter ones go RAW
	cacheWait  time.Duration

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
		maxWait:    cfg.MaxWait,
		cacheWait:  max(cfg.MaxWait, 50*time.Millisecond),
		minCache:   max(cfg.ChunkSize/4, 1),
		inflight:   make(map[uint64]inflightEntry),
	}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// pump reads src, cuts it into chunks, and sends them followed by FIN. It
// returns once the receiver has acknowledged every reference.
//
// Full-size chunks are cut by content (or by size for fixed chunking). Input
// that is not yet a full chunk is held for at most flushDelay of idleness and
// at most maxWait from its first byte. Such a piece is sent as a RAW frame if
// it is shorter than minCache, so interactive traffic is not delayed by
// caching and small fragments do not pollute the cache. Longer pieces are
// sent as ordinary chunks.
func (s *sender) pump(src io.Reader) error {
	type piece struct {
		buf []byte // full buffer, returned to free once consumed
		b   []byte
		err error
	}
	ch := make(chan piece, 16)
	quit := make(chan struct{})
	defer close(quit)
	// Read buffers are recycled: pump copies every piece into its own
	// accumulation buffer before returning the read buffer to free.
	free := make(chan []byte, 8)
	for i := 0; i < cap(free); i++ {
		free <- make([]byte, 32<<10)
	}
	go func() {
		for {
			var buf []byte
			select {
			case buf = <-free:
			case <-quit:
				return
			}
			n, err := src.Read(buf)
			if n > 0 {
				select {
				case ch <- piece{buf: buf, b: buf[:n]}:
				case <-quit:
					return
				}
			} else {
				select {
				case free <- buf:
				default:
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
	// pend holds the not-yet-sent bytes. It lives in base, whose storage is
	// reused: sendChunk and sendRaw copy what they keep before returning, so
	// the bytes can be moved to the front of base after every cut.
	base := make([]byte, 0, 64<<10)
	var pend []byte
	var firstAt, lastAt time.Time
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		var flush <-chan time.Time
		// One timer is reused for every wait instead of allocating a new one
		// per input piece (time.After). It is stopped and drained before reuse.
		if len(pend) > 0 {
			// Short pieces (interactive) get the short cap so they go out as RAW
			// quickly. Pieces that would be cached get a longer cap: a flush
			// there cuts the chunk grid, so it should happen rarely.
			capWait := s.maxWait
			if len(pend) >= s.minCache {
				capWait = s.cacheWait
			}
			deadline := lastAt.Add(s.flushDelay)
			if capAt := firstAt.Add(capWait); capAt.Before(deadline) {
				deadline = capAt
			}
			d := max(time.Until(deadline), 0)
			if timer == nil {
				timer = time.NewTimer(d)
			} else {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(d)
			}
			flush = timer.C
		}
		select {
		case p := <-ch:
			if p.err != nil {
				if len(pend) > 0 {
					if err := s.sendTail(pend); err != nil {
						return err
					}
				}
				if errors.Is(p.err, io.EOF) {
					return s.finish()
				}
				return p.err
			}
			now := time.Now()
			if len(pend) == 0 {
				firstAt = now
			}
			lastAt = now
			if len(pend)+len(p.b) > cap(base) {
				nb := make([]byte, 0, 2*(len(pend)+len(p.b)))
				base = append(nb, pend...)
				pend = base
			}
			pend = append(pend, p.b...)
			select {
			case free <- p.buf:
			default:
			}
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
			if len(pend) == 0 {
				ck.reset()
			}
			if len(pend) > 0 {
				m := copy(base[:cap(base)], pend) // memmove: safe when ranges overlap
				pend = base[:m]
			} else {
				pend = base[:0]
			}
		case <-flush:
			if err := s.sendTail(pend); err != nil {
				return err
			}
			pend = base[:0]
			ck.reset()
		}
	}
}

// sendTail sends a partial piece that was flushed before a full chunk formed.
func (s *sender) sendTail(data []byte) error {
	if len(data) >= s.minCache {
		return s.sendChunk(data)
	}
	return s.sendRaw(data)
}

// sendRaw sends a literal piece that is neither cached nor hashed. It carries
// a sequence number, so it stays in order with chunk frames.
func (s *sender) sendRaw(data []byte) error {
	cp := append([]byte(nil), data...)

	s.mu.Lock()
	if s.err != nil {
		err := s.err
		s.mu.Unlock()
		return err
	}
	seq := s.nextSeq
	s.nextSeq++
	s.stats.raw++
	s.stats.payloadBytes += uint64(len(data))
	s.mu.Unlock()
	return s.ob.pushData(frame{typ: typeRaw, seq: seq, payload: cp})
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
