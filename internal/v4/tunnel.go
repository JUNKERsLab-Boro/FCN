package v4

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// Config holds local settings of one tunnel end. They affect only what this
// end sends, so the two ends may differ.
type Config struct {
	ChunkAvg      int           // average chunk size of this end's sender (power of two)
	CompressLevel int           // deflate level for literals, 0 = off (default 9)
	ReadGrace     time.Duration // after a full read, how long a partial chunk may wait for more input
	Framing       Framing       // how the sender finds segment boundaries (default FramingAuto)
	MinChunk      int           // auto framing: packets at least this long are cached (default 128)
	NoCache       bool          // benchmark only: send everything as uncached literals (no references)
	HoldMax       time.Duration // auto framing: how long an incomplete packet may wait for its rest
	Cache         *CacheStore   // keeps mirrors across tunnels for resume (nil = no resume)
	BatchBytes    int           // payload bytes the writer takes per scheduling round
	WriteTimeout  time.Duration // one write to the tunnel or an application connection
	IdleTimeout   time.Duration // peer silence before the tunnel is declared dead
	PingInterval  time.Duration
	DialTimeout   time.Duration // origin: connecting to the target
	Logger        *slog.Logger
}

// Framing selects how the sender divides a stream into segments.
type Framing int

const (
	// FramingAuto cuts at Minecraft packet boundaries and falls back to CDC
	// for a stream that does not look like Minecraft framing.
	FramingAuto Framing = iota
	// FramingCDC uses content-defined chunking only (as v3 does).
	FramingCDC
)

// Defaults.
const (
	DefaultMinChunk   = 128
	DefaultChunkAvg   = 4096
	DefaultCompress   = 7
	DefaultWindow     = 256 << 10
	DefaultMaxStreams = 256
	readSize          = 16 << 10
	sendLimit         = 2*MaxChunk + readSize // per-stream send buffer bound
	maxCtrlQueue      = 1 << 14
	interactiveBytes  = 1024 // streams with at most this much pending are served first
)

func (c *Config) setDefaults() {
	if c.ChunkAvg == 0 {
		c.ChunkAvg = DefaultChunkAvg
	}
	if c.CompressLevel < 0 {
		c.CompressLevel = 0
	}
	if c.ReadGrace <= 0 {
		c.ReadGrace = time.Millisecond
	}
	if c.MinChunk <= 0 {
		c.MinChunk = DefaultMinChunk
	}
	if c.HoldMax <= 0 {
		c.HoldMax = 10 * time.Millisecond
	}
	if c.BatchBytes <= 0 {
		c.BatchBytes = 32 << 10
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 2 * time.Minute
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = 60 * time.Second
	}
	if c.PingInterval <= 0 {
		c.PingInterval = 15 * time.Second
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = 10 * time.Second
	}
}

// Validate checks c after defaults are applied.
func (c Config) Validate() error {
	c.setDefaults()
	if err := validAvg(c.ChunkAvg); err != nil {
		return err
	}
	if c.MinChunk > MaxChunk {
		return fmt.Errorf("min chunk %d exceeds %d", c.MinChunk, MaxChunk)
	}
	if c.Framing != FramingAuto && c.Framing != FramingCDC {
		return fmt.Errorf("unknown framing %d", c.Framing)
	}
	if c.CompressLevel > 9 {
		return fmt.Errorf("compress level %d must be 0..9", c.CompressLevel)
	}
	return nil
}

// Stats are cumulative tunnel counters.
type Stats struct {
	Streams      uint64 // streams opened
	AppIn        uint64 // bytes read from local applications (sent through the tunnel)
	AppOut       uint64 // bytes written to local applications
	WireOut      uint64 // bytes this end wrote to the tunnel connection
	WireIn       uint64 // bytes this end read from the tunnel connection
	LitRaw       uint64 // literal bytes sent outside groups (not compressed)
	LitGrouped   uint64 // literal bytes sent inside compressed groups
	ZRaw         uint64 // frame bytes put into groups (before compression)
	ZWire        uint64 // compressed group payload bytes
	RefChunks    uint64 // chunks sent as references
	RefBytes     uint64 // bytes those references stood for
	RefFrames    uint64
	Frames       uint64 // frames written
	Writes       uint64 // write calls on the tunnel connection
	CacheInserts uint64 // send-side mirror inserts
	CacheEvicts  uint64
}

type role int

const (
	roleGateway role = iota
	roleOrigin
)

type ctrlFrame struct {
	kind byte
	sid  uint64
	a    uint64
	ping [pingLen]byte
}

type unitKind int

const (
	uData unitKind = iota
	uFin
	uRst
)

type unit struct {
	kind       unitKind
	s          *stream
	data       []byte  // in the writer's arena
	chunkStart bool    // data begins a segment and nothing of it was sent
	chunkEnd   bool    // data completes the segment
	seg        segKind // kind of the segment
	code       uint64
}

type refRun struct {
	s      *stream
	first  uint64
	count  uint64
	sums   []uint32
	active bool
}

func (t *Tunnel) newSplitter() splitter {
	if t.cfg.Framing == FramingCDC {
		return &cdcSplitter{newChunker(t.cfg.ChunkAvg)}
	}
	m := newMCSplitter(t.cfg.ChunkAvg, t.cfg.MinChunk)
	m.upstream = t.role == roleGateway
	return m
}

// Tunnel is one end of a v4 tunnel.
type Tunnel struct {
	role   role
	conn   net.Conn
	cfg    Config
	params Params
	log    *slog.Logger

	recvWindow int // credit we grant per stream
	peerWindow int // initial credit we get per stream

	br *bufio.Reader
	bw *bufio.Writer
	fw frameWriter

	// Writer goroutine only.
	sendMirror *mirror
	defl       *deflater
	gbuf       groupBuf    // frames of the group being built
	gfw        frameWriter // writes into gbuf
	arena      []byte
	run        refRun
	rate       float64 // estimated tunnel write rate, bytes/s (0 = unknown)
	budget     int     // payload bytes per batch

	// Reader goroutine only.
	recvMirror *mirror
	infl       *inflater
	gscratch   []byte      // compressed group payload
	gsrc       sliceSource // frames of the group being handled

	mu         sync.Mutex
	wcond      *sync.Cond
	ctrl       []ctrlFrame
	streams    map[uint64]*stream
	order      []*stream
	rr         int
	orderDirty bool
	nextID     uint64 // gateway: next stream id; origin: highest id seen + 1
	closed     bool
	err        error
	goaway     int64 // code of the GOAWAY the writer sends before stopping (-1 = none)

	done     chan struct{}
	wdone    chan struct{} // closed when the writer goroutine has stopped
	retained chan struct{} // closed once the loops stopped and the mirrors were handed to cfg.Cache
	loops    sync.WaitGroup
	epoch    [epochLen]byte
	resumed  bool
	lastRecv atomic.Int64
	dial     func() (net.Conn, error) // origin only

	appIn, appOut, wireOut, wireIn                atomic.Uint64
	litRaw, litGrouped, zRaw, zWire               atomic.Uint64
	refChunks, refBytes, refFrames, frames, opens atomic.Uint64
	writes, inserts, evicts                       atomic.Uint64
}

type countWriter struct {
	w io.Writer
	n *atomic.Uint64
}

func (c countWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n.Add(uint64(n))
	return n, err
}

type countReader struct {
	r io.Reader
	n *atomic.Uint64
}

func (c countReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n.Add(uint64(n))
	return n, err
}

// deadlineWriter bounds every write to the tunnel connection.
type deadlineWriter struct {
	c       net.Conn
	timeout time.Duration
}

func (d deadlineWriter) Write(p []byte) (int, error) {
	d.c.SetWriteDeadline(time.Now().Add(d.timeout))
	return d.c.Write(p)
}

// newTunnel builds a tunnel end. st, if not nil, holds the resumed mirrors.
func newTunnel(r role, conn net.Conn, br *bufio.Reader, bw *bufio.Writer, cfg Config, p Params, st *cacheState, epoch [epochLen]byte) (*Tunnel, error) {
	cfg.setDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	t := &Tunnel{
		role:     r,
		conn:     conn,
		cfg:      cfg,
		params:   p,
		log:      cfg.Logger,
		streams:  make(map[uint64]*stream),
		done:     make(chan struct{}),
		wdone:    make(chan struct{}),
		goaway:   -1,
		retained: make(chan struct{}),
		epoch:    epoch,
		nextID:   1,
		infl:     newInflater(),
	}
	if t.log == nil {
		t.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	sendCache, recvCache := p.CacheUp, p.CacheDown
	t.recvWindow, t.peerWindow = p.GatewayWindow, p.OriginWindow
	if r == roleOrigin {
		sendCache, recvCache = p.CacheDown, p.CacheUp
		t.recvWindow, t.peerWindow = p.OriginWindow, p.GatewayWindow
	}
	if st != nil {
		t.sendMirror, t.recvMirror, t.resumed = st.send, st.recv, true
	} else {
		t.sendMirror = newMirror(sendCache)
		t.recvMirror = newMirror(recvCache)
	}
	var err error
	if t.defl, err = newDeflater(cfg.CompressLevel); err != nil {
		return nil, err
	}
	// The handshake already buffered conn; keep counting from here on.
	t.br = bufio.NewReaderSize(countReader{br, &t.wireIn}, 64<<10)
	t.bw = bufio.NewWriterSize(countWriter{deadlineWriter{conn, cfg.WriteTimeout}, &t.wireOut}, 64<<10)
	_ = bw // handshake writer is fully flushed; the tunnel writes through t.bw
	t.fw = frameWriter{w: t.bw}
	t.gfw = frameWriter{w: &t.gbuf}
	t.budget = cfg.BatchBytes
	t.wcond = sync.NewCond(&t.mu)
	t.lastRecv.Store(time.Now().UnixNano())
	return t, nil
}

func (t *Tunnel) start() {
	t.loops.Add(2)
	go func() { defer t.loops.Done(); t.writeLoop() }()
	go func() { defer t.loops.Done(); t.readLoop() }()
	go t.keepalive()
}

// retire runs after the tunnel failed: once the loops that own the mirrors
// have stopped, the mirrors are kept for the next tunnel.
func (t *Tunnel) retire() {
	t.loops.Wait()
	if t.cfg.Cache != nil {
		t.cfg.Cache.keep(t)
	}
	close(t.retained)
}

// Resumed reports whether this tunnel continued with the previous tunnel's
// caches.
func (t *Tunnel) Resumed() bool { return t.resumed }

// Done is closed when the tunnel has stopped.
func (t *Tunnel) Done() <-chan struct{} { return t.done }

// Err returns why the tunnel stopped.
func (t *Tunnel) Err() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.err
}

// Close stops the tunnel and every stream on it. The peer is told with a
// GOAWAY (CodeShutdown) if the link takes it within goawayWait.
func (t *Tunnel) Close() error {
	t.failWith(errClosed, CodeShutdown)
	return nil
}

// goawayWait bounds how long stopping a tunnel waits for its GOAWAY to be
// written (a stuck link must not delay the shutdown).
const goawayWait = time.Second

var errClosed = errors.New("fcn4: tunnel closed")

func (t *Tunnel) isClosed() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.closed
}

// Params returns the negotiated parameters.
func (t *Tunnel) Params() Params { return t.params }

// Stats returns a snapshot of the counters.
func (t *Tunnel) Stats() Stats {
	return Stats{
		Streams:    t.opens.Load(),
		AppIn:      t.appIn.Load(),
		AppOut:     t.appOut.Load(),
		WireOut:    t.wireOut.Load(),
		WireIn:     t.wireIn.Load(),
		LitRaw:     t.litRaw.Load(),
		LitGrouped: t.litGrouped.Load(),
		ZRaw:       t.zRaw.Load(),
		ZWire:      t.zWire.Load(),
		RefChunks:  t.refChunks.Load(),
		RefBytes:   t.refBytes.Load(),
		RefFrames:  t.refFrames.Load(),
		Frames:     t.frames.Load(),
		Writes:     t.writes.Load(),

		CacheInserts: t.inserts.Load(),
		CacheEvicts:  t.evicts.Load(),
	}
}

// NumStreams returns the number of live streams.
func (t *Tunnel) NumStreams() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.streams)
}

func (t *Tunnel) fail(err error) { t.failWith(err, -1) }

// failWith stops the tunnel. If code >= 0, the writer first sends GOAWAY
// with that code: it finishes the batch it is writing (so the frame starts
// at a frame boundary), writes the GOAWAY and stops, all within goawayWait.
// Must not be called by the writer goroutine with code >= 0.
func (t *Tunnel) failWith(err error, code int64) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	t.err = err
	t.goaway = code
	streams := make([]*stream, 0, len(t.streams))
	for _, s := range t.streams {
		streams = append(streams, s)
		s.space.Broadcast()
		s.data.Broadcast()
	}
	t.wcond.Broadcast()
	t.mu.Unlock()

	if code >= 0 {
		t.conn.SetWriteDeadline(time.Now().Add(goawayWait))
		select {
		case <-t.wdone:
		case <-time.After(goawayWait + 100*time.Millisecond):
		}
	}
	t.conn.Close()
	for _, s := range streams {
		if s.app != nil {
			s.app.Close()
		}
	}
	if !errors.Is(err, errClosed) {
		t.log.Warn("fcn4 tunnel stopped", "err", err)
	}
	close(t.done)
	go t.retire()
}

func (t *Tunnel) queueCtrlLocked(c ctrlFrame) {
	if len(t.ctrl) >= maxCtrlQueue {
		go t.failWith(protoErr("control frame flood"), CodeProtocol)
		return
	}
	t.ctrl = append(t.ctrl, c)
	t.wcond.Signal()
}

// OpenStream (gateway) carries app over a new stream. The tunnel owns app
// from now on and closes it when the stream ends.
func (t *Tunnel) OpenStream(app net.Conn) error {
	if t.role != roleGateway {
		return errors.New("fcn4: only the gateway opens streams")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return errClosed
	}
	if len(t.streams) >= t.params.MaxStreams {
		return fmt.Errorf("fcn4: stream limit %d reached", t.params.MaxStreams)
	}
	s := t.newStreamLocked(t.nextID)
	t.nextID++
	s.app = app
	t.queueCtrlLocked(ctrlFrame{kind: kOpen, sid: s.id})
	s.startLocked()
	return nil
}

func (t *Tunnel) newStreamLocked(id uint64) *stream {
	s := &stream{id: id, t: t, credit: int64(t.peerWindow), opened: time.Now()}
	s.space = sync.NewCond(&t.mu)
	s.data = sync.NewCond(&t.mu)
	t.streams[id] = s
	t.order = append(t.order, s)
	t.opens.Add(1)
	return s
}

func (t *Tunnel) freeLocked(s *stream) {
	if s.freed || !s.sendDone || !s.recvDone {
		return
	}
	s.freed = true
	delete(t.streams, s.id)
	t.orderDirty = true // removed from t.order outside any iteration
	s.space.Broadcast()
	s.data.Broadcast()
	if s.app != nil {
		go s.app.Close()
	}
	side := "gateway"
	if t.role == roleOrigin {
		side = "origin"
	}
	// One line per finished connection, like the v2 session report. The
	// tunnel is shared, so wire bytes are cumulative for the whole tunnel.
	t.log.Info("session", "side", side, "mode", "v4", "stream", s.id,
		"payload_sent", s.sent, "payload_recv", s.recv,
		"wire_total", t.wireOut.Load(), "ref_bytes_total", t.refBytes.Load(),
		"duration", time.Since(s.opened))
}

// ---- writer ----

func (t *Tunnel) workLocked() bool {
	if len(t.ctrl) > 0 {
		return true
	}
	for _, s := range t.order {
		if s.unitReadyLocked() {
			return true
		}
	}
	return false
}

func (t *Tunnel) writeLoop() {
	defer close(t.wdone)
	var ctrl []ctrlFrame
	var units []unit
	for {
		t.mu.Lock()
		for !t.closed && !t.workLocked() {
			t.wcond.Wait()
		}
		if t.closed {
			code := t.goaway
			t.mu.Unlock()
			// Every earlier batch was flushed completely (a failed write
			// stops the loop), so the GOAWAY starts at a frame boundary.
			if code >= 0 {
				if t.fw.head(kGoAway, 0, uint64(code)) == nil {
					t.bw.Flush()
				}
			}
			return
		}
		ctrl, t.ctrl = t.ctrl, ctrl[:0]
		t.arena = t.arena[:0]
		units = t.collectLocked(units[:0])
		t.mu.Unlock()

		err := t.writeCtrl(ctrl)
		for i := 0; err == nil && i < len(units); i++ {
			err = t.emit(&units[i])
		}
		if err == nil {
			err = t.flushRun()
		}
		if err == nil {
			err = t.flushGroup()
		}
		// Flush every batch. On a slow link the bytes buffered here are a
		// queue that a later interactive frame would wait behind, so the
		// batch size is matched to the measured link rate (see pace).
		if n := t.bw.Buffered(); err == nil && n > 0 {
			start := time.Now()
			t.writes.Add(1)
			t.inserts.Store(t.sendMirror.inserts)
			t.evicts.Store(t.sendMirror.evictions)
			err = t.bw.Flush()
			t.pace(n, time.Since(start))
		}
		if err != nil {
			t.fail(fmt.Errorf("fcn4: tunnel write: %w", err))
			return
		}
	}
}

// out is where the next compressible frame goes: the group being built
// when compression is on, else straight to the connection buffer.
func (t *Tunnel) out() *frameWriter {
	if t.defl.w != nil {
		return &t.gfw
	}
	return &t.fw
}

// flushGroup compresses the frames collected since the last group and
// writes them as one GROUP frame (one deflate flush for all of them).
func (t *Tunnel) flushGroup() error {
	g := t.gbuf.b
	if len(g) == 0 {
		return nil
	}
	t.gbuf.b = g[:0]
	comp, err := t.defl.compress(g)
	if err != nil {
		return err
	}
	t.frames.Add(1)
	t.zRaw.Add(uint64(len(g)))
	t.zWire.Add(uint64(len(comp)))
	return t.fw.group(len(g), comp)
}

// groupFull keeps groups well below maxGroupRaw: a literal unit is at most
// BatchBytes, so a group never exceeds groupFlush+BatchBytes plus headers.
const groupFlush = 32 << 10

func (t *Tunnel) groupCheck() error {
	if len(t.gbuf.b) >= groupFlush {
		return t.flushGroup()
	}
	return nil
}

func (t *Tunnel) writeCtrl(ctrl []ctrlFrame) error {
	fw := t.out()
	for _, c := range ctrl {
		var err error
		switch c.kind {
		case kOpen, kFin:
			err = fw.head(c.kind, 0, c.sid)
		case kRst, kStop, kWindow:
			err = fw.head(c.kind, 0, c.sid, c.a)
		case kPing, kPong:
			err = fw.ping(c.kind, c.ping)
		case kGoAway:
			err = fw.head(c.kind, 0, c.a)
		}
		if err != nil {
			return err
		}
		t.frames.Add(1)
	}
	return nil
}

// Pacing: queueDelay is how long one batch may take on the wire. A flush that
// returns quickly means the link is not the bottleneck right now.
const (
	queueDelay  = 10 * time.Millisecond
	minBatch    = 2 << 10
	blockedTime = 200 * time.Microsecond
)

// pace updates the link rate estimate from a flush of n bytes that took d,
// and sets the next batch budget to about queueDelay worth of bytes.
func (t *Tunnel) pace(n int, d time.Duration) {
	if d < blockedTime {
		// Not blocked: grow toward the configured maximum. Once the link
		// rate is known, stay within a few queueDelays of it: a quick flush
		// of a batch of references (a few bytes on the wire for many
		// payload bytes) says nothing about how long the next batch of
		// literals will hold the link. Only a sizeable batch that went out
		// quickly raises the estimate, so a faster link is still found.
		b := min(t.cfg.BatchBytes, t.budget*2)
		if t.rate > 0 {
			if n >= t.budget/2 {
				t.rate *= 1.05 // a sizeable batch went out quickly
			}
			b = min(b, max(minBatch, int(t.rate*4*queueDelay.Seconds())))
		}
		t.budget = b
		return
	}
	r := float64(n) / d.Seconds()
	if t.rate == 0 {
		t.rate = r
	} else {
		t.rate = 0.7*t.rate + 0.3*r
	}
	t.budget = max(minBatch, min(t.cfg.BatchBytes, int(t.rate*queueDelay.Seconds())))
}

// collectLocked takes the next units to send. Streams with little pending
// data (interactive traffic) go first; the rest share the batch round-robin,
// one unit per stream per turn.
func (t *Tunnel) collectLocked(units []unit) []unit {
	t.compactOrderLocked()
	defer t.compactOrderLocked()
	budget := t.budget
	for _, s := range t.order {
		if s.pendingLocked() <= interactiveBytes {
			for budget > 0 {
				u, ok := t.takeLocked(s, budget)
				if !ok {
					break
				}
				units = append(units, u)
				budget -= len(u.data)
			}
		}
	}
	for budget > 0 && len(t.order) > 0 {
		progress := false
		n := len(t.order)
		for i := 0; i < n && budget > 0; i++ {
			s := t.order[(t.rr+i)%n]
			if u, ok := t.takeLocked(s, budget); ok {
				units = append(units, u)
				budget -= len(u.data)
				progress = true
			}
		}
		if len(t.order) > 0 {
			t.rr = (t.rr + 1) % len(t.order)
		}
		if !progress {
			break
		}
	}
	return units
}

// compactOrderLocked drops freed streams from the scheduling order.
func (t *Tunnel) compactOrderLocked() {
	if !t.orderDirty {
		return
	}
	live := t.order[:0]
	for _, s := range t.order {
		if !s.freed {
			live = append(live, s)
		}
	}
	for i := len(live); i < len(t.order); i++ {
		t.order[i] = nil
	}
	t.order = live
	t.orderDirty = false
	if t.rr >= len(t.order) {
		t.rr = 0
	}
}

// takeLocked removes the next sendable unit from s.
//
// A literal longer than budget is split (only the last piece carries
// chunk_end), so on a slow link one large chunk does not hold the wire for
// long. A chunk that the mirror already holds is never split: it goes out as
// a reference. takeLocked runs on the writer goroutine, which owns the
// sender's mirror; emit repeats the lookup, so an eviction by an earlier unit
// of the same batch only turns a reference back into a literal.
func (t *Tunnel) takeLocked(s *stream, budget int) (unit, bool) {
	if !s.unitReadyLocked() {
		return unit{}, false
	}
	if s.abort {
		s.sendDone = true
		s.dropSendLocked()
		t.freeLocked(s)
		return unit{kind: uRst, s: s, code: s.abortCode}, true
	}
	pending := s.sEnd - s.sStart
	if pending == 0 { // eof and everything sent
		s.sendDone = true
		t.freeLocked(s)
		return unit{kind: uFin, s: s}, true
	}
	n, end, kind := pending, false, s.tailKind
	if len(s.cuts) > 0 {
		n, end, kind = int(s.cuts[0].end-s.base), true, s.cuts[0].kind
	}
	if n == 0 {
		// A cut exactly where sending stopped: the segment was already
		// sent in full, early. A cached chunk still needs its end marked
		// (an empty literal); a plain segment needs nothing.
		s.cuts = s.cuts[1:]
		open, ok := s.openSent > 0, s.openKind&segCache != 0
		s.openSent = 0
		if open && ok {
			return unit{kind: uData, s: s, chunkEnd: true, seg: segCache | segRaw}, true
		}
		return t.takeLocked(s, budget)
	}
	if s.openSent > 0 {
		kind = kind&^segCache | s.openKind&segCache
	}
	limit := max(budget, minBatch)
	if n > limit {
		whole := s.sbuf[s.sStart : s.sStart+n]
		if !(end && kind&segCache != 0 && s.openSent == 0 && t.sendMirror.lookup(whole, t.sendMirror.hash(whole)) != nil) {
			n, end = limit, false
		}
	}
	if end {
		s.cuts = s.cuts[1:]
	}
	u := unit{kind: uData, s: s, chunkStart: s.openSent == 0, chunkEnd: end, seg: kind}
	start := len(t.arena)
	t.arena = append(t.arena, s.sbuf[s.sStart:s.sStart+n]...)
	u.data = t.arena[start : start+n : start+n]
	s.sStart += n
	s.base += int64(n)
	s.credit -= int64(n)
	if end {
		s.openSent = 0
	} else {
		if s.openSent == 0 {
			s.openKind = kind
		}
		s.openSent += n
	}
	s.space.Signal()
	return u, true
}

// emit writes one unit. Cache operations happen here, in frame order, which
// is the order the receiver will replay them.
func (t *Tunnel) emit(u *unit) error {
	s := u.s
	switch u.kind {
	case uFin, uRst:
		if err := t.flushRun(); err != nil {
			return err
		}
		s.openAcc = nil
		t.frames.Add(1)
		if u.kind == uFin {
			return t.out().head(kFin, 0, s.id)
		}
		return t.out().head(kRst, 0, s.id, u.code)
	}
	if u.seg&segCache == 0 {
		return t.writeLiteral(s, false, true, u.seg&segRaw != 0, u.data)
	}
	raw := u.seg&segRaw != 0
	if u.chunkStart && u.chunkEnd {
		key := t.sendMirror.hash(u.data)
		if e := t.sendMirror.lookup(u.data, key); e != nil {
			return t.addRef(s, e)
		}
		if err := t.writeLiteral(s, true, false, raw, u.data); err != nil {
			return err
		}
		t.sendMirror.insert(append([]byte(nil), u.data...), key)
		return nil
	}
	if err := t.writeLiteral(s, u.chunkEnd, false, raw, u.data); err != nil {
		return err
	}
	if u.chunkEnd {
		chunk := make([]byte, 0, len(s.openAcc)+len(u.data))
		chunk = append(append(chunk, s.openAcc...), u.data...)
		s.openAcc = s.openAcc[:0]
		t.sendMirror.register(chunk, false)
	} else {
		s.openAcc = append(s.openAcc, u.data...)
	}
	return nil
}

// writeLiteral sends p as a literal. end completes a cached chunk; nocache
// marks bytes that belong to no chunk; raw skips deflate for bytes that are
// known to be compressed already.
func (t *Tunnel) writeLiteral(s *stream, end, nocache, raw bool, p []byte) error {
	if err := t.flushRun(); err != nil {
		return err
	}
	t.frames.Add(1)
	fl := endFlag(end)
	if nocache {
		fl = flagNoCache
	}
	if !raw && t.defl.use(len(p)) {
		t.litGrouped.Add(uint64(len(p)))
		if err := t.gfw.lit(s.id, fl, p); err != nil {
			return err
		}
		return t.groupCheck()
	}
	// Sent as is: known to be compressed already, or compression is off or
	// paused. Earlier grouped frames go first to keep the order.
	if err := t.flushGroup(); err != nil {
		return err
	}
	t.litRaw.Add(uint64(len(p)))
	return t.fw.lit(s.id, fl, p)
}

func (t *Tunnel) addRef(s *stream, e *entry) error {
	t.sendMirror.touch(e)
	t.refChunks.Add(1)
	t.refBytes.Add(uint64(len(e.data)))
	r := &t.run
	if r.active && r.s == s && r.first+r.count == e.id && r.count < maxRefCount {
		r.count++
		r.sums = append(r.sums, e.sum)
		return nil
	}
	if err := t.flushRun(); err != nil {
		return err
	}
	*r = refRun{s: s, first: e.id, count: 1, sums: append(r.sums[:0], e.sum), active: true}
	return nil
}

func (t *Tunnel) flushRun() error {
	r := &t.run
	if !r.active {
		return nil
	}
	r.active = false
	t.frames.Add(1)
	t.refFrames.Add(1)
	return t.out().ref(r.s.id, t.sendMirror.nextID-r.first, r.count, runCheck(r.sums))
}

// ---- reader ----

func (t *Tunnel) readLoop() {
	for {
		f, err := readFrame(t.br, &t.gscratch)
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = errors.New("fcn4: peer closed the tunnel")
			}
			if errors.Is(err, errProtocol) {
				t.failWith(err, CodeProtocol) // malformed frame: tell the peer
			} else {
				t.fail(err)
			}
			return
		}
		t.lastRecv.Store(time.Now().UnixNano())
		if err := t.handle(&f); err != nil {
			code := int64(CodeProtocol)
			if !errors.Is(err, errProtocol) {
				code = -1 // the peer said GOAWAY itself, or a local failure
			}
			t.failWith(err, code)
			return
		}
	}
}

func (t *Tunnel) handle(f *frame) error {
	switch f.kind {
	case kLit:
		return t.deliver(f.sid, f.payload, f.flags, f.shared)
	case kGroup:
		if f.shared {
			return protoErr("group inside a group")
		}
		data, err := t.infl.decompress(f.payload, int(f.a))
		if err != nil {
			return err
		}
		src := &t.gsrc // reused: the reader handles one group at a time
		*src = sliceSource{b: data}
		var g frame // one per group, not per frame (&g escapes: handle recurses)
		for src.off < len(src.b) {
			g, err = readFrame(src, nil)
			if err != nil {
				return protoErr("frame in group: %v", err)
			}
			g.shared = true
			if g.kind == kGroup {
				return protoErr("group inside a group")
			}
			if err := t.handle(&g); err != nil {
				return err
			}
		}
		return nil
	case kRef:
		return t.deliverRef(f)
	case kOpen:
		return t.remoteOpen(f.sid)
	case kFin, kRst:
		return t.remoteEnd(f.sid, f.kind == kRst)
	case kStop:
		t.mu.Lock()
		if s := t.streams[f.sid]; s != nil {
			s.abortSendLocked(CodeAppClosed)
		}
		t.mu.Unlock()
	case kWindow:
		t.mu.Lock()
		// Bound the increment before adding: a value of 2^63 or more
		// would turn negative as int64 and silently stall the stream.
		if f.a > uint64(t.peerWindow) {
			t.mu.Unlock()
			return protoErr("stream %d window increment %d above window", f.sid, f.a)
		}
		if s := t.streams[f.sid]; s != nil && !s.sendDone {
			s.credit += int64(f.a)
			if s.credit > int64(t.peerWindow) {
				t.mu.Unlock()
				return protoErr("stream %d credit above window", f.sid)
			}
			t.wcond.Signal()
		}
		t.mu.Unlock()
	case kPing:
		t.mu.Lock()
		t.queueCtrlLocked(ctrlFrame{kind: kPong, ping: f.ping})
		t.mu.Unlock()
	case kPong:
	case kGoAway:
		return fmt.Errorf("fcn4: peer closed the tunnel (code %d)", f.a)
	}
	return nil
}

func (t *Tunnel) recvStream(sid uint64) (*stream, error) {
	t.mu.Lock()
	s := t.streams[sid]
	t.mu.Unlock()
	if s == nil {
		return nil, protoErr("data for unknown stream %d", sid)
	}
	if s.recvTerm {
		return nil, protoErr("data after end of stream %d", sid)
	}
	return s, nil
}

// deliver replays the sender's cache operation for a literal and queues the
// bytes for the application.
// deliver hands a literal to its stream. shared means data is part of a
// larger buffer (a group), so the mirror must keep a copy, not data itself.
func (t *Tunnel) deliver(sid uint64, data []byte, flags byte, shared bool) error {
	s, err := t.recvStream(sid)
	if err != nil {
		return err
	}
	if flags&flagNoCache != 0 {
		if len(s.ropen) > 0 {
			return protoErr("stream %d uncached literal inside a chunk", sid)
		}
		return t.queue(s, ownCopy(data, shared))
	}
	chunkEnd := flags&flagChunkEnd != 0
	if len(s.ropen)+len(data) > MaxChunk {
		return protoErr("stream %d chunk longer than %d", sid, MaxChunk)
	}
	if chunkEnd {
		chunk := data
		if len(s.ropen) > 0 {
			chunk = append(s.ropen, data...)
			s.ropen = nil
			shared = false
		}
		t.recvMirror.register(chunk, shared)
	} else {
		s.ropen = append(s.ropen, data...)
	}
	return t.queue(s, ownCopy(data, shared))
}

// ownCopy returns data itself, or a copy if it is part of a group buffer.
// A queued literal that pointed into the group would keep the whole
// decompressed group (up to maxGroupRaw) alive until the application reads
// it; a slow reader with many small queued literals could pin hundreds of
// megabytes that the flow-control window does not count.
func ownCopy(data []byte, shared bool) []byte {
	if !shared || len(data) == 0 {
		return data
	}
	return append([]byte(nil), data...)
}

func (t *Tunnel) deliverRef(f *frame) error {
	s, err := t.recvStream(f.sid)
	if err != nil {
		return err
	}
	if len(s.ropen) > 0 {
		return protoErr("stream %d: reference inside an open chunk", f.sid)
	}
	m := t.recvMirror
	if f.a >= m.nextID {
		return protoErr("reference distance %d beyond cache", f.a)
	}
	first := m.nextID - f.a
	entries := make([]*entry, f.b)
	sums := make([]uint32, f.b)
	for i := range entries {
		e := m.get(first + uint64(i))
		if e == nil {
			return protoErr("cache desync: chunk %d not in mirror", first+uint64(i))
		}
		entries[i], sums[i] = e, e.sum
	}
	if runCheck(sums) != f.check {
		return protoErr("cache desync: reference check mismatch")
	}
	for _, e := range entries {
		m.touch(e)
		if err := t.queue(s, e.data); err != nil {
			return err
		}
	}
	return nil
}

func (t *Tunnel) queue(s *stream, data []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	s.recv += uint64(len(data))
	if s.discard {
		return nil
	}
	if len(data) == 0 {
		return nil
	}
	s.unacked += len(data)
	if s.unacked > t.recvWindow {
		return protoErr("stream %d exceeded flow-control window", s.id)
	}
	s.rq = append(s.rq, data)
	s.data.Signal()
	return nil
}

func (t *Tunnel) remoteOpen(sid uint64) error {
	if t.role != roleOrigin {
		return protoErr("OPEN sent to gateway")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if sid < t.nextID {
		return protoErr("stream id %d reused", sid)
	}
	t.nextID = sid + 1
	s := t.newStreamLocked(sid)
	if len(t.streams) > t.params.MaxStreams {
		s.refuseLocked(CodeRefused)
		return nil
	}
	go t.dialTarget(s)
	return nil
}

func (t *Tunnel) dialTarget(s *stream) {
	app, err := t.dial()
	t.mu.Lock()
	defer t.mu.Unlock()
	if err != nil {
		t.log.Warn("fcn4 dial target failed", "stream", s.id, "err", err)
		s.refuseLocked(CodeDialFailed)
		return
	}
	if t.closed || s.freed || s.abort || s.discard {
		app.Close()
		return
	}
	s.app = app
	s.startLocked()
}

func (t *Tunnel) remoteEnd(sid uint64, rst bool) error {
	s, err := t.recvStream(sid)
	if err != nil {
		return err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	s.recvTerm = true
	s.ropen = nil
	if rst {
		// The peer's side failed: the connection as a whole is broken.
		s.discard = true
		s.rq = nil
		s.recvDone = true
		s.abortSendLocked(CodeAppClosed)
		if s.app != nil {
			go s.app.Close()
		}
		t.freeLocked(s)
		return nil
	}
	s.recvFin = true
	if s.discard {
		s.recvDone = true
		t.freeLocked(s)
	}
	s.data.Signal()
	return nil
}

func (t *Tunnel) keepalive() {
	tick := time.NewTicker(t.cfg.PingInterval / 3)
	defer tick.Stop()
	last := time.Now()
	for {
		select {
		case <-t.done:
			return
		case now := <-tick.C:
			if now.Sub(time.Unix(0, t.lastRecv.Load())) > t.cfg.IdleTimeout {
				t.fail(errors.New("fcn4: peer silent, tunnel declared dead"))
				return
			}
			if now.Sub(last) >= t.cfg.PingInterval {
				last = now
				t.mu.Lock()
				if !t.closed {
					var p [pingLen]byte
					b := now.UnixNano()
					for i := range p {
						p[i] = byte(b >> (8 * i))
					}
					t.queueCtrlLocked(ctrlFrame{kind: kPing, ping: p})
				}
				t.mu.Unlock()
			}
		}
	}
}

// isTimeout reports a read deadline expiry.
func isTimeout(err error) bool { return errors.Is(err, os.ErrDeadlineExceeded) }
