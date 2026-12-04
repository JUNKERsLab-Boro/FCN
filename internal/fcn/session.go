package fcn

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"fcn/internal/cache"
)

const (
	defaultWindow     = 1024
	defaultFlushDelay = 2 * time.Millisecond
	defaultMaxWait    = 5 * time.Millisecond
	outboxDepth       = 256
	// outboxBytes bounds the payload queued per direction. Together with the
	// two caches (CacheBytes each) and the window, it sets the per-session
	// memory ceiling.
	outboxBytes = 8 << 20
	// writeTimeout bounds one tunnel write. A peer that stops reading would
	// otherwise block the writer goroutine forever (review R-06). A write
	// that takes longer than this on a live link is treated as a dead peer.
	writeTimeout   = 2 * time.Minute
	peerCloseGrace = 5 * time.Second
)

// Config controls one FCN endpoint. Both endpoints must use the same ChunkSize
// for cache hits to line up; the gateway chooses it and the origin follows
// the handshake.
type Config struct {
	ChunkSize  int           // fixed: bytes per chunk; cdc: average chunk size (power of two)
	Chunking   Chunking      // fixed (default) or cdc
	CacheBytes int64         // capacity of each direction's cache
	Window     int           // max unacknowledged references (default 1024)
	FlushDelay time.Duration // idle time before buffered input is flushed (default 2ms)
	MaxWait    time.Duration // longest a buffered byte may wait before flush (default 5ms)
}

// Report summarizes one session on one endpoint.
type Report struct {
	Chunks      uint64 // chunks sent
	CacheHits   uint64 // chunks sent as references
	CacheMisses uint64 // chunks sent as literal data
	RawFrames   uint64 // small pieces sent uncached as RAW frames (low-latency path)
	Retransmits uint64 // literal resends answering a NACK
	NacksSent   uint64 // NACKs this endpoint issued for missing references
	PayloadSent uint64 // bytes read from the local app and sent to the peer
	PayloadRecv uint64 // bytes received from the peer and written to the local app
}

// RunSession relays bytes between app (a local connection) and tun (the
// tunnel connection to the peer endpoint) until both directions finish.
func RunSession(app, tun net.Conn, cfg Config) (Report, error) {
	if cfg.ChunkSize <= 0 || cfg.ChunkSize > MaxPayload {
		return Report{}, fmt.Errorf("fcn: chunk size %d out of range", cfg.ChunkSize)
	}
	if cfg.Chunking == ChunkingCDC && (cfg.ChunkSize&(cfg.ChunkSize-1) != 0 || cfg.ChunkSize < 64) {
		return Report{}, fmt.Errorf("fcn: cdc needs a power-of-two average >= 64, got %d", cfg.ChunkSize)
	}
	if cfg.Window <= 0 {
		cfg.Window = defaultWindow
	}
	if cfg.FlushDelay <= 0 {
		cfg.FlushDelay = defaultFlushDelay
	}
	if cfg.MaxWait <= 0 {
		cfg.MaxWait = defaultMaxWait
	}

	ob := newOutbox(outboxDepth, outboxBytes)
	snd := newSender(cache.New(cfg.CacheBytes), ob, cfg)
	rcv := newReceiver(cache.New(cfg.CacheBytes), ob, app)

	errs := make(chan error, 4)
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		dw := deadlineWriter{conn: tun, timeout: writeTimeout}
		if err := ob.run(bufio.NewWriterSize(dw, 64<<10)); err != nil {
			errs <- err
		}
	}()
	go func() {
		br := bufio.NewReaderSize(tun, 64<<10)
		for {
			f, err := readFrame(br)
			if err != nil {
				errs <- err
				return
			}
			var herr error
			switch f.typ {
			case typeAck:
				snd.onAck(f.seq)
			case typeNack:
				herr = snd.onNack(f.seq)
			default:
				herr = rcv.handle(f)
			}
			if herr != nil {
				errs <- herr
				return
			}
		}
	}()
	outDone := make(chan error, 1)
	go func() { outDone <- snd.pump(app) }()

	var (
		failure  error
		outOK    bool
		inOK     bool
		rcvDone  = rcv.done
		eofTimer <-chan time.Time
	)
loop:
	for !(outOK && inOK) {
		select {
		case err := <-outDone:
			if err != nil {
				failure = err
				break loop
			}
			outOK = true
		case <-rcvDone:
			inOK = true
			rcvDone = nil
		case err := <-errs:
			if errors.Is(err, io.EOF) && rcv.isFinished() {
				// The peer closed after finishing its side. Its last ACKs may
				// still be in flight, so give our sender a short grace period.
				inOK = true
				rcvDone = nil
				if !outOK {
					eofTimer = time.After(peerCloseGrace)
				}
				continue
			}
			failure = fmt.Errorf("fcn: tunnel failed: %w", err)
			break loop
		case <-eofTimer:
			failure = errors.New("fcn: peer closed before acknowledging all data")
			break loop
		}
	}

	if failure != nil {
		snd.abort(failure)
		ob.fail(failure)
		tun.Close()
		app.Close()
		return report(snd, rcv), failure
	}
	ob.close()
	<-writerDone
	tun.Close()
	app.Close()
	return report(snd, rcv), nil
}

func report(snd *sender, rcv *receiver) Report {
	st := snd.snapshot()
	return Report{
		Chunks:      st.chunks,
		CacheHits:   st.hits,
		CacheMisses: st.misses,
		RawFrames:   st.raw,
		Retransmits: st.retransmits,
		NacksSent:   rcv.nacks.Load(),
		PayloadSent: st.payloadBytes,
		PayloadRecv: rcv.delivered.Load(),
	}
}

// deadlineWriter sets a write deadline before each write to the tunnel.
type deadlineWriter struct {
	conn    net.Conn
	timeout time.Duration
}

func (d deadlineWriter) Write(p []byte) (int, error) {
	if err := d.conn.SetWriteDeadline(time.Now().Add(d.timeout)); err != nil {
		return 0, err
	}
	return d.conn.Write(p)
}
