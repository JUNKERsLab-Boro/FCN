package v4

import (
	"errors"
	"io"
	"net"
	"sync"
	"time"
)

// stream is one TCP connection carried by the tunnel. Fields marked (mu)
// are guarded by the tunnel mutex.
type stream struct {
	id     uint64
	t      *Tunnel
	app    net.Conn // (mu) nil on the origin until the target is dialed
	opened time.Time

	// Send direction (mu).
	sbuf      []byte
	sStart    int
	sEnd      int
	base      int64   // stream offset of sbuf[sStart]
	cuts      []cut   // segment ends, ascending
	openSent  int     // bytes of the current segment already emitted
	openKind  segKind // kind those bytes were sent as
	tailKind  segKind // kind of the bytes after the last cut, if sent early
	flushable bool    // the partial segment at the end may be sent now
	eof       bool
	abort     bool
	abortCode uint64
	sendDone  bool
	credit    int64
	space     *sync.Cond
	sent      uint64

	openAcc []byte // writer only: emitted bytes of the current chunk

	// Receive direction (mu).
	rq       [][]byte
	unacked  int // bytes delivered by the reader and not yet credited back
	recvFin  bool
	recvDone bool
	discard  bool
	data     *sync.Cond
	recv     uint64
	freed    bool
	recvTerm bool   // reader only: FIN or RST received
	ropen    []byte // reader only: received bytes of the current chunk
}

// startLocked starts the goroutines that move bytes between app and tunnel.
func (s *stream) startLocked() {
	go s.pump(s.app)
	go s.drain(s.app)
}

func (s *stream) pendingLocked() int { return s.sEnd - s.sStart }

// unitReadyLocked reports whether the writer can take a unit from s now.
func (s *stream) unitReadyLocked() bool {
	if s.sendDone {
		return false
	}
	if s.abort {
		return true
	}
	pending := s.sEnd - s.sStart
	if pending == 0 {
		return s.eof
	}
	var n int
	if len(s.cuts) > 0 {
		n = int(s.cuts[0].end - s.base)
	} else if s.flushable || s.eof {
		n = pending
	} else {
		return false
	}
	return int64(n) <= s.credit
}

// appendLocked adds bytes read from the application and the segment ends
// found in them.
func (s *stream) appendLocked(p []byte, cuts []cut) {
	if s.sEnd+len(p) > cap(s.sbuf) {
		live := s.sEnd - s.sStart
		if live+len(p) <= cap(s.sbuf) {
			copy(s.sbuf[:cap(s.sbuf)], s.sbuf[s.sStart:s.sEnd])
		} else {
			c := max(2*cap(s.sbuf), live+len(p), 4<<10)
			nb := make([]byte, c)
			copy(nb, s.sbuf[s.sStart:s.sEnd])
			s.sbuf = nb
		}
		s.sStart, s.sEnd = 0, live
	}
	s.sbuf = s.sbuf[:cap(s.sbuf)]
	copy(s.sbuf[s.sEnd:], p)
	s.sEnd += len(p)
	if len(s.cuts) == 0 && s.openSent > 0 && len(cuts) > 0 {
		// Part of this segment already went out early, as openKind; the
		// receiver has to see one kind for the whole segment.
		cuts[0].kind = cuts[0].kind&^segCache | s.openKind&segCache
	}
	s.cuts = append(s.cuts, cuts...)
	s.sent += uint64(len(p))
}

func (s *stream) dropSendLocked() {
	s.sStart, s.sEnd = 0, 0
	s.base = 0
	s.cuts = nil
	s.sbuf = nil
	s.space.Broadcast()
}

// abortSendLocked ends this side's direction with RST (unless it already
// ended). Unsent bytes are dropped; they were never registered in a cache.
func (s *stream) abortSendLocked(code uint64) {
	if s.sendDone || s.abort {
		return
	}
	s.abort = true
	s.abortCode = code
	s.dropSendLocked()
	s.t.wcond.Signal()
}

// refuseLocked fails a stream that has no usable application connection:
// stop the peer, drop what it sends until its direction ends, and end ours.
func (s *stream) refuseLocked(code uint64) {
	s.discard = true
	s.rq = nil
	s.abortSendLocked(code)
	s.t.queueCtrlLocked(ctrlFrame{kind: kStop, sid: s.id, a: code})
	if s.recvTerm {
		s.recvDone = true
	}
	s.data.Broadcast()
	s.t.freeLocked(s)
}

// pump reads the application and appends to the send buffer. It runs the
// chunker on each read, so chunk ends are known before the writer looks.
//
// Flush policy: a read shorter than the buffer means the socket had nothing
// more queued, so the partial chunk at the end is sent at once (no added
// latency for interactive traffic). A full read means more is probably
// waiting; the partial chunk is held for at most ReadGrace so it can grow
// into a whole chunk that may be sent as a reference.
func (s *stream) pump(app net.Conn) {
	t := s.t
	sp := t.newSplitter()
	buf := make([]byte, readSize)
	var cuts []cut
	var off int64
	armed, holding := false, false
	var wait time.Duration // how long the next read may wait (0 = no limit)
	for {
		t.mu.Lock()
		for !t.closed && !s.abort && !s.freed && s.pendingLocked()+readSize > sendLimit {
			s.space.Wait()
		}
		stop := t.closed || s.abort || s.freed
		t.mu.Unlock()
		if stop {
			return
		}

		// The deadline is set just before the read, so time spent waiting
		// for buffer space (a slow tunnel) does not count as waiting for
		// the application.
		if wait > 0 {
			app.SetReadDeadline(time.Now().Add(wait))
			armed = true
		} else if armed {
			app.SetReadDeadline(time.Time{})
			armed = false
		}
		n, err := app.Read(buf)
		if n > 0 {
			p := buf[:n]
			cuts = sp.scan(p, off, cuts[:0])
			off += int64(n)
			full := n == len(buf)
			hold, kind := sp.tail(full)
			if t.cfg.NoCache {
				for i := range cuts {
					cuts[i].kind &^= segCache
				}
				kind &^= segCache
			}
			t.mu.Lock()
			if s.abort || s.freed || t.closed {
				t.mu.Unlock()
				return
			}
			s.appendLocked(p, cuts)
			s.tailKind = kind
			s.flushable = !full && !hold
			t.wcond.Signal()
			t.mu.Unlock()
			t.appIn.Add(uint64(n))
			// Wait a little for the rest of an incomplete packet (hold) or
			// for more of a burst (full read).
			holding = hold
			switch {
			case hold:
				wait = t.cfg.HoldMax
			case full:
				wait = t.cfg.ReadGrace
			default:
				wait = 0
			}
		}
		if err == nil {
			continue
		}
		if isTimeout(err) && armed {
			wait = 0
			if holding {
				sp.holdExpired()
				holding = false
			}
			t.mu.Lock()
			s.flushable = true
			t.wcond.Signal()
			t.mu.Unlock()
			continue
		}
		t.mu.Lock()
		if errors.Is(err, io.EOF) {
			s.eof = true
			s.flushable = true
			t.wcond.Signal()
		} else if !s.freed && !t.closed {
			// The application connection broke: nothing more can be read
			// or written. End both directions.
			s.abortSendLocked(CodeAppClosed)
			if !s.discard {
				s.discard = true
				s.rq = nil
				t.queueCtrlLocked(ctrlFrame{kind: kStop, sid: s.id, a: CodeAppClosed})
				if s.recvTerm {
					s.recvDone = true
				}
				s.data.Broadcast()
			}
			t.freeLocked(s)
		}
		t.mu.Unlock()
		return
	}
}

// drain writes received bytes to the application and returns credit.
func (s *stream) drain(app net.Conn) {
	t := s.t
	var bufs, batch net.Buffers
	consumed := 0
	for {
		t.mu.Lock()
		for !t.closed && !s.freed && !s.discard && len(s.rq) == 0 && !s.recvFin {
			s.data.Wait()
		}
		if t.closed || s.freed || s.discard {
			t.mu.Unlock()
			return
		}
		bufs = append(bufs[:0], s.rq...)
		for i := range s.rq {
			s.rq[i] = nil
		}
		s.rq = s.rq[:0]
		fin := s.recvFin
		t.mu.Unlock()

		n := 0
		for _, b := range bufs {
			n += len(b)
		}
		if n > 0 {
			app.SetWriteDeadline(time.Now().Add(t.cfg.WriteTimeout))
			batch = bufs
			_, err := batch.WriteTo(app)
			for i := range bufs {
				bufs[i] = nil
			}
			if err != nil {
				t.mu.Lock()
				if !s.freed && !t.closed {
					s.discard = true
					s.rq = nil
					t.queueCtrlLocked(ctrlFrame{kind: kStop, sid: s.id, a: CodeAppClosed})
					s.abortSendLocked(CodeAppClosed)
					if s.recvTerm {
						s.recvDone = true
					}
					t.freeLocked(s)
				}
				t.mu.Unlock()
				app.Close()
				return
			}
			t.appOut.Add(uint64(n))
			consumed += n
			if consumed >= t.recvWindow/4 {
				t.mu.Lock()
				s.unacked -= consumed
				if !s.recvFin { // after FIN the peer sends nothing more
					t.queueCtrlLocked(ctrlFrame{kind: kWindow, sid: s.id, a: uint64(consumed)})
				}
				t.mu.Unlock()
				consumed = 0
			}
		}
		if fin {
			t.mu.Lock()
			done := len(s.rq) == 0
			if done {
				closeWrite(app)
				s.recvDone = true
				t.freeLocked(s)
			}
			t.mu.Unlock()
			if done {
				return
			}
		}
	}
}

func closeWrite(c net.Conn) {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		cw.CloseWrite()
	}
}
