package fcn

import (
	"bufio"
	"errors"
	"sync"
)

var errClosed = errors.New("fcn: outbox closed")

// outbox serializes all outgoing frames onto one writer goroutine.
//
// Control frames (ACK, NACK retransmissions) never block the caller, so the
// reader goroutine can always make progress. Data frames are bounded by
// maxData, which applies backpressure to the source.
type outbox struct {
	mu      sync.Mutex
	cond    *sync.Cond
	ctrl    []frame
	data    []frame
	maxData int
	// maxDataBytes bounds the payload bytes queued in data. A single frame
	// larger than the bound is still admitted when the queue is empty.
	maxDataBytes int
	dataBytes    int
	closed       bool
	err          error
}

func newOutbox(maxData, maxDataBytes int) *outbox {
	o := &outbox{maxData: maxData, maxDataBytes: maxDataBytes}
	o.cond = sync.NewCond(&o.mu)
	return o
}

func (o *outbox) pushData(f frame) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	for o.full(len(f.payload)) && o.err == nil && !o.closed {
		o.cond.Wait()
	}
	if o.err != nil {
		return o.err
	}
	if o.closed {
		return errClosed
	}
	o.data = append(o.data, f)
	o.dataBytes += len(f.payload)
	o.cond.Broadcast()
	return nil
}

// full reports whether a data frame of n payload bytes must wait. Callers hold o.mu.
func (o *outbox) full(n int) bool {
	if len(o.data) >= o.maxData {
		return true
	}
	return len(o.data) > 0 && o.dataBytes+n > o.maxDataBytes
}

func (o *outbox) pushCtrl(f frame) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed || o.err != nil {
		return
	}
	o.ctrl = append(o.ctrl, f)
	o.cond.Broadcast()
}

// close lets run drain the queues and return nil.
func (o *outbox) close() {
	o.mu.Lock()
	o.closed = true
	o.cond.Broadcast()
	o.mu.Unlock()
}

// fail aborts the outbox; run returns err at its next wakeup.
func (o *outbox) fail(err error) {
	o.mu.Lock()
	if o.err == nil {
		o.err = err
	}
	o.cond.Broadcast()
	o.mu.Unlock()
}

// run writes queued frames until the outbox is closed and drained, or fails.
func (o *outbox) run(w *bufio.Writer) error {
	for {
		o.mu.Lock()
		for len(o.ctrl) == 0 && len(o.data) == 0 && !o.closed && o.err == nil {
			o.cond.Wait()
		}
		if o.err != nil {
			err := o.err
			o.mu.Unlock()
			return err
		}
		if len(o.ctrl) == 0 && len(o.data) == 0 {
			o.mu.Unlock()
			return nil
		}
		var f frame
		if len(o.ctrl) > 0 {
			f = o.ctrl[0]
			o.ctrl = o.ctrl[1:]
		} else {
			f = o.data[0]
			o.data = o.data[1:]
			o.dataBytes -= len(f.payload)
		}
		o.cond.Broadcast()
		o.mu.Unlock()

		if err := writeFrame(w, f); err != nil {
			o.fail(err)
			return err
		}
	}
}
