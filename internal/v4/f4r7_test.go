package v4

// F4R7: reproduction and regression tests for reported issues. Each test
// failed (or crashed) before its fix.

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math/rand"
	"net"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// rawGateway completes a gateway handshake on a raw connection to the
// harness origin and returns a frame writer on it.
func rawGateway(t *testing.T, h *harness) (net.Conn, *bufio.Reader, *bufio.Writer) {
	t.Helper()
	conn, err := net.Dial("tcp", h.originLn.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	br, bw := bufio.NewReader(conn), bufio.NewWriter(conn)
	if _, _, _, err := clientHandshake(conn, br, bw, defaultOpts(nil).want, nil, nil); err != nil {
		t.Fatal(err)
	}
	return conn, br, bw
}

// 1. A WINDOW increment of 2^63 or more turned the stream's credit
// negative (int64 conversion), stalling the stream without any error.
func TestWindowIncrementOverflowRejected(t *testing.T) {
	for _, inc := range []uint64{1 << 63, 1<<63 - 1, 1<<64 - 1} {
		dial, _ := echoServer(t)
		h := newHarness(t, defaultOpts(dial))
		_, _, bw := rawGateway(t, h)
		fw := frameWriter{w: bw}
		fw.head(kOpen, 0, 1)
		fw.head(kWindow, 0, 1, inc)
		bw.Flush()
		waitFor(t, "origin to reject the window increment", func() bool {
			o := h.origin()
			return o != nil && o.isClosed()
		})
		if err := h.origin().Err(); !errors.Is(err, errProtocol) {
			t.Fatalf("increment %d: expected protocol error, got %v", inc, err)
		}
	}
}

// 2. A refusal whose message length does not fit an int made the gateway
// allocate with a negative size (panic).
func TestRefusalMessageLengthChecked(t *testing.T) {
	for _, n := range []uint64{1 << 63, 1<<64 - 1, 1 << 40} {
		ln := listen(t)
		go func() {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()
			io.ReadFull(c, make([]byte, len(Magic)+1+nonceLen))
			b := append([]byte(Magic), statusBadParams)
			b = append(b, make([]byte, nonceLen)...)
			b = append(b, 0)
			b = binary.AppendUvarint(b, n)
			b = append(b, "refused"...)
			b = append(b, bytes.Repeat([]byte{'.'}, maxErrMsg)...)
			c.Write(b)
			io.Copy(io.Discard, c)
		}()
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("length %d: gateway panicked: %v", n, r)
				}
			}()
			_, err := DialTunnel(ln.Addr().String(), Config{}, defaultOpts(nil).want, nil)
			if err == nil || !strings.Contains(err.Error(), "refused") {
				t.Fatalf("length %d: expected a refusal error, got %v", n, err)
			}
		}()
		ln.Close()
	}
}

// 4. Literals delivered from a group were sub-slices of the whole
// decompressed group. A stream whose application reads slowly kept every
// group buffer alive through a few bytes each.
func TestGroupBufferNotPinnedByQueuedLiterals(t *testing.T) {
	ln := listen(t)
	defer ln.Close()
	accepted := make(chan net.Conn, 2)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted <- c
		}
	}()
	var dials atomic.Int32
	dial := func() (net.Conn, error) {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err == nil && dials.Add(1) == 2 {
			c.(*net.TCPConn).SetWriteBuffer(4 << 10) // stream 2: fills quickly
		}
		return c, err
	}
	h := newHarness(t, defaultOpts(dial))
	_, br, bw := rawGateway(t, h)
	fw := frameWriter{w: bw}
	// Track the credit the origin returns for stream 1 (we must respect it).
	var credit1, credit2 atomic.Int64
	credit1.Store(int64(defaultOpts(nil).limits.OriginWindow))
	credit2.Store(int64(defaultOpts(nil).limits.OriginWindow))
	go func() {
		for {
			f, err := readFrame(br, nil)
			if err != nil {
				return
			}
			if f.kind == kWindow && f.sid == 1 {
				credit1.Add(int64(f.a))
			}
			if f.kind == kWindow && f.sid == 2 {
				credit2.Add(int64(f.a))
			}
		}
	}()

	// Stream 1: its target reads everything. Stream 2: its target never reads.
	fw.head(kOpen, 0, 1)
	bw.Flush()
	c1 := <-accepted
	go io.Copy(io.Discard, c1)
	defer c1.Close()
	fw.head(kOpen, 0, 2)
	bw.Flush()
	c2 := <-accepted
	defer c2.Close()
	c2.(*net.TCPConn).SetReadBuffer(4 << 10)
	// Fill stream 2's socket so its drain blocks (its client stopped reading).
	// Send while the origin returns credit; when no credit comes back for
	// 500 ms the socket is full and the drain is blocked.
	fill := randData(50, 8<<10)
	for {
		for credit2.Load() >= int64(len(fill))+1024 {
			fw.lit(2, flagNoCache, fill)
			credit2.Add(-int64(len(fill)))
		}
		bw.Flush()
		was := credit2.Load()
		time.Sleep(500 * time.Millisecond)
		if credit2.Load() == was {
			break
		}
	}

	defl, err := newDeflater(1)
	if err != nil {
		t.Fatal(err)
	}
	big := randData(41, 60<<10) // incompressible: the group stays large
	var g groupBuf
	gfw := frameWriter{w: &g}
	const groups = 400
	var before runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := 0; i < groups; i++ {
		bw.Flush()
		for credit1.Load() < int64(len(big)) {
			time.Sleep(time.Millisecond)
		}
		credit1.Add(-int64(len(big)))
		g.b = g.b[:0]
		gfw.lit(2, flagNoCache, []byte("ab")) // 2 bytes: 400 fit in the remaining credit
		gfw.lit(1, flagNoCache, big)
		comp, err := defl.compress(g.b)
		if err != nil {
			t.Fatal(err)
		}
		fw.group(len(g.b), comp)
	}
	bw.Flush()
	waitFor(t, "origin to deliver all groups", func() bool {
		o := h.origin()
		return o != nil && o.Stats().WireIn >= uint64(groups*len(big))
	})
	time.Sleep(200 * time.Millisecond)
	o := h.origin()
	o.mu.Lock()
	queued := 0
	if s2 := o.streams[2]; s2 != nil {
		queued = len(s2.rq)
		t.Logf("stream 2: unacked %d recv %d discard %v", s2.unacked, s2.recv, s2.discard)
	} else {
		t.Logf("stream 2 missing; streams %d", len(o.streams))
	}
	o.mu.Unlock()
	t.Logf("stream 2 has %d literals queued", queued)
	var after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&after)
	grew := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("heap grew %d KiB with %d small literals queued on a stalled stream", grew>>10, groups)
	if grew > 8<<20 {
		t.Fatalf("heap grew %d MiB: queued literals keep whole group buffers alive", grew>>20)
	}
	if h.origin().isClosed() {
		t.Fatalf("origin failed: %v", h.origin().Err())
	}
}

// 5. Gateway.Tunnel held the gateway lock while dialing and handshaking,
// so Current (stats) and Close waited for a slow origin.
func TestGatewayLockNotHeldWhileDialing(t *testing.T) {
	ln := listen(t)
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close() // silent origin: never answers the handshake
		}
	}()
	g := &Gateway{OriginAddr: ln.Addr().String(), Want: defaultOpts(nil).want}
	done := make(chan struct{})
	go func() { g.Tunnel(); close(done) }()
	time.Sleep(200 * time.Millisecond) // the dial is in its handshake now
	start := time.Now()
	g.Current()
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("Current waited %v for a dial in progress", d)
	}
	start = time.Now()
	g.Close()
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("Close waited %v for a dial in progress", d)
	}
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("Tunnel did not return")
	}
	if _, err := g.Tunnel(); err == nil {
		t.Fatal("Tunnel dialed after Close")
	}
}

// 5b. A dial that completes after Close must not leave a live tunnel.
func TestGatewayCloseDuringDialLeavesNoTunnel(t *testing.T) {
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial))
	// Delay the handshake by 500 ms through a proxy.
	px := listen(t)
	defer px.Close()
	go func() {
		for {
			c, err := px.Accept()
			if err != nil {
				return
			}
			go func() {
				time.Sleep(500 * time.Millisecond)
				o, err := net.Dial("tcp", h.originLn.Addr().String())
				if err != nil {
					c.Close()
					return
				}
				go func() { io.Copy(o, c); o.Close() }()
				io.Copy(c, o)
				c.Close()
			}()
		}
	}()
	g := &Gateway{OriginAddr: px.Addr().String(), Want: defaultOpts(nil).want}
	res := make(chan *Tunnel, 1)
	go func() { tun, _ := g.Tunnel(); res <- tun }()
	time.Sleep(100 * time.Millisecond)
	g.Close()
	tun := <-res
	if tun != nil && !tun.isClosed() {
		t.Fatal("a tunnel dialed during Close is still open")
	}
	if g.Current() != nil {
		t.Fatal("gateway has a live tunnel after Close")
	}
}

// 6. The GOAWAY queued on a protocol error was never written: the tunnel
// was marked closed first, and the writer stopped without sending it.
func TestGoAwaySentOnProtocolError(t *testing.T) {
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial))
	conn, br, bw := rawGateway(t, h)
	bw.WriteByte(0xF0) // unknown frame kind
	bw.Flush()
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var got []byte
	for {
		f, err := readFrame(br, nil)
		if err != nil {
			break
		}
		got = append(got, f.kind)
		if f.kind == kGoAway {
			if f.a != CodeProtocol {
				t.Fatalf("GOAWAY code %d, want %d", f.a, CodeProtocol)
			}
			return
		}
	}
	t.Fatalf("no GOAWAY before the connection closed (frames %v)", got)
}

// 6b. Closing a tunnel tells the peer why (GOAWAY with CodeShutdown).
func TestGoAwaySentOnClose(t *testing.T) {
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial))
	c := h.dial()
	defer c.Close()
	data := randData(42, 4<<10)
	if got := roundTrip(t, c, data, rand.New(rand.NewSource(43)), false); !bytes.Equal(got, data) {
		t.Fatal("mismatch")
	}
	gw := h.gateway.Current()
	h.origin().Close()
	waitFor(t, "gateway tunnel to stop", gw.isClosed)
	if err := gw.Err(); err == nil || !strings.Contains(err.Error(), "code 4") {
		t.Fatalf("gateway stopped with %v, want a GOAWAY with code %d", err, CodeShutdown)
	}
}

// 9. The gateway took its kept caches out of the store before the
// handshake; a failed handshake lost them, so the next tunnel started cold.
func TestKeptCacheSurvivesFailedHandshake(t *testing.T) {
	ln := listen(t)
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			c.Close() // origin restarting: connection accepted and dropped
		}
	}()
	var store CacheStore
	kept := &cacheState{send: newMirror(1 << 20), recv: newMirror(1 << 20)}
	kept.epoch[0] = 7
	store.kept = kept
	if _, err := DialTunnel(ln.Addr().String(), Config{Cache: &store}, defaultOpts(nil).want, nil); err == nil {
		t.Fatal("handshake with a dropped connection succeeded")
	}
	if st := store.take(); st != kept {
		t.Fatal("kept caches were lost by a failed handshake")
	}
}

// 13. A gateway configured with a key accepted an origin that does not
// ask for authentication (a misconfigured or impersonating origin).
func TestGatewayKeyRequiresAuthenticatingOrigin(t *testing.T) {
	dial, _ := echoServer(t)
	o := defaultOpts(dial)
	o.gwKey = []byte("secret")
	h := newHarness(t, o)
	if _, err := DialTunnel(h.originLn.Addr().String(), Config{}, o.want, o.gwKey); err == nil {
		t.Fatal("gateway with a key accepted an origin without authentication")
	}
}

// 10. Control frames: every field is a bounded varint; an overlong varint
// and a ping flood fail the tunnel (confirms existing limits).
func TestControlFrameLimits(t *testing.T) {
	over := append([]byte{kWindow << 4, 1}, bytes.Repeat([]byte{0xff}, 11)...)
	if _, err := readFrame(bufio.NewReader(bytes.NewReader(over)), nil); err == nil {
		t.Fatal("overlong varint accepted")
	}
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial))
	conn, _, bw := rawGateway(t, h)
	_ = conn // the peer never reads: PONGs pile up
	fw := frameWriter{w: bw}
	for i := 0; i < 200000; i++ {
		fw.ping(kPing, [pingLen]byte{})
	}
	bw.Flush()
	waitFor(t, "origin to stop the ping flood", func() bool {
		o := h.origin()
		return o != nil && o.isClosed()
	})
}

// 11/14. Minecraft login: upstream packets before Login Acknowledged are
// never cached (forwarding data, profiles), and once a connection turns
// encrypted (online mode) nothing more of it is cached in either direction.
func TestMCLoginAndEncryptionNotCached(t *testing.T) {
	varint := func(v int) []byte { return binary.AppendUvarint(nil, uint64(v)) }
	str := func(s string) []byte { return append(varint(len(s)), s...) }
	handshake := mcPacket(append(append(append(append([]byte{0x00}, varint(774)...), str("localhost")...), 0x63, 0xdd), 2))
	loginStart := mcPacket(append(append([]byte{0x00}, str("Player")...), randData(1, 16)...))
	forwarding := mcPacket(append([]byte{0x02, 0x01, 0x01}, randData(2, 900)...)) // Login Plugin Response
	ack := mcPacket([]byte{0x03})
	encResp := mcPacket(append(append(append([]byte{0x01}, varint(128)...), randData(3, 128)...), append(varint(128), randData(4, 128)...)...))
	encReq := mcPacket(append(append(append(append([]byte{0x01}, str("")...), varint(162)...), randData(5, 162)...), append(append(varint(4), randData(6, 4)...), 1)...))

	feedAll := func(sp splitter, parts ...[]byte) []cut {
		var cuts []cut
		var off int64
		for _, p := range parts {
			cuts = sp.scan(p, off, cuts)
			sp.tail(false)
			off += int64(len(p))
		}
		return cuts
	}
	cached := func(cuts []cut, from int64) int {
		n := 0
		for _, c := range cuts {
			if c.kind&segCache != 0 && c.end > from {
				n++
			}
		}
		return n
	}
	bigs := [][]byte{mcPacket(append([]byte{0x27}, randData(11, 8000)...)), mcPacket(append([]byte{0x27}, randData(12, 6000)...))}
	play := mcStream(7, 300, bigs) // big uncompressed packets: normally cached

	// Upstream through Velocity (offline backend): login packets are plain,
	// play packets after Login Acknowledged are cached as before.
	up := newMCSplitter(DefaultChunkAvg, DefaultMinChunk)
	up.upstream = true
	login := bytes.Join([][]byte{handshake, loginStart, forwarding, ack}, nil)
	cuts := feedAll(up, handshake, loginStart, forwarding, ack, play)
	for _, c := range cuts {
		if c.end <= int64(len(login)) && c.kind&segCache != 0 {
			t.Fatalf("login packet bytes cached (cut at %d of %d login bytes)", c.end, len(login))
		}
	}
	if cached(cuts, int64(len(login))) == 0 {
		t.Fatal("play packets after login are no longer cached")
	}

	// Upstream, online mode: everything after Encryption Response is plain.
	up = newMCSplitter(DefaultChunkAvg, DefaultMinChunk)
	up.upstream = true
	pre := int64(len(handshake) + len(loginStart) + len(encResp))
	cuts = feedAll(up, handshake, loginStart, encResp, randData(8, 512<<10))
	if n := cached(cuts, pre); n != 0 {
		t.Fatalf("%d encrypted upstream segments cached", n)
	}

	// Downstream, online mode: everything after Encryption Request is plain.
	down := newMCSplitter(DefaultChunkAvg, DefaultMinChunk)
	cuts = feedAll(down, encReq, randData(9, 1<<20))
	if n := cached(cuts, int64(len(encReq))); n != 0 {
		t.Fatalf("%d encrypted downstream segments cached", n)
	}

	// Downstream, offline backend (Velocity): no Encryption Request, play
	// data is cached as before.
	down = newMCSplitter(DefaultChunkAvg, DefaultMinChunk)
	setComp := mcPacket([]byte{0x03, 0x80, 0x02})
	cuts = feedAll(down, setComp, play)
	if cached(cuts, 0) == 0 {
		t.Fatal("offline downstream no longer cached")
	}
}

// 12. The origin accepted any number of connections that never finish a
// handshake; each held a goroutine and a socket for the handshake timeout.
// Tested in package relay (TestOriginLimitsPendingHandshakes).

// Deployment check: repeated link failures (WireGuard drop, origin side not
// noticing) neither hang nor leak. Every cycle: a client exchanges data, the
// link is cut, the gateway re-dials and resumes the caches. At the end the
// goroutine count and heap are back near the start.
func TestRepeatedLinkLossNoLeak(t *testing.T) {
	h, p, store := resumeHarness(t)
	runtime.GC()
	var m0 runtime.MemStats
	runtime.ReadMemStats(&m0)
	g0 := runtime.NumGoroutine()
	data := randData(60, 256<<10)
	const cycles = 25
	for i := 0; i < cycles; i++ {
		c := h.dial()
		if got := roundTrip(t, c, data, rand.New(rand.NewSource(int64(i))), false); !bytes.Equal(got, data) {
			t.Fatalf("cycle %d: mismatch", i)
		}
		c.Close()
		tun := h.gateway.Current()
		p.cut()
		if tun != nil {
			select {
			case <-tun.Done():
			case <-time.After(10 * time.Second):
				t.Fatalf("cycle %d: gateway tunnel did not notice the cut", i)
			}
		}
		time.Sleep(retryDelay + 50*time.Millisecond)
	}
	c := h.dial()
	if got := roundTrip(t, c, data, rand.New(rand.NewSource(99)), false); !bytes.Equal(got, data) {
		t.Fatal("after the cycles: mismatch")
	}
	c.Close()
	t.Logf("cache resumes on the origin: %d of %d re-dials", store.Resumes(), cycles)
	// Close the live tunnel; half-open origin tunnels from the cuts are
	// replaced on resume or end on keepalive, so allow a margin.
	time.Sleep(500 * time.Millisecond)
	runtime.GC()
	var m1 runtime.MemStats
	runtime.ReadMemStats(&m1)
	g1 := runtime.NumGoroutine()
	t.Logf("goroutines %d -> %d, heap %d -> %d KiB", g0, g1, m0.HeapAlloc>>10, m1.HeapAlloc>>10)
	if g1 > g0+40 {
		t.Fatalf("goroutines grew from %d to %d over %d link losses", g0, g1, cycles)
	}
	if int64(m1.HeapAlloc)-int64(m0.HeapAlloc) > 64<<20 {
		t.Fatalf("heap grew by %d MiB over %d link losses", (int64(m1.HeapAlloc)-int64(m0.HeapAlloc))>>20, cycles)
	}
}
