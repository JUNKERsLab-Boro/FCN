package v4

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"math/rand"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// harness runs an origin and a gateway on loopback. Clients connect to gw.
type harness struct {
	t         testing.TB
	gwAddr    string
	gateway   *Gateway
	originLn  net.Listener
	gatewayLn net.Listener
	mu        sync.Mutex
	origins   []*Tunnel
}

type harnessOpts struct {
	gwCfg, orCfg Config
	want         Params
	limits       Params
	gwKey, orKey []byte
	dial         func() (net.Conn, error)
	wrapOrigin   func(net.Conn) net.Conn // e.g. a rate limit on the origin's writes
}

func listen(t testing.TB) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func defaultOpts(dial func() (net.Conn, error)) harnessOpts {
	return harnessOpts{
		want:   WantFromConfig(64<<20, 0, 0),
		limits: LimitsFromConfig(64<<20, 0, 0),
		dial:   dial,
	}
}

func newHarness(t testing.TB, o harnessOpts) *harness {
	t.Helper()
	h := &harness{t: t, originLn: listen(t), gatewayLn: listen(t)}
	go func() {
		for {
			c, err := h.originLn.Accept()
			if err != nil {
				return
			}
			go func() {
				br := bufio.NewReaderSize(c, 64<<10)
				magic := make([]byte, 4)
				if _, err := io.ReadFull(br, magic); err != nil || string(magic) != Magic {
					c.Close()
					return
				}
				var conn net.Conn = c
				if o.wrapOrigin != nil {
					conn = o.wrapOrigin(c)
				}
				tun, err := AcceptTunnel(conn, br, o.orCfg, o.limits, o.orKey, o.dial)
				if err != nil {
					return
				}
				h.mu.Lock()
				h.origins = append(h.origins, tun)
				h.mu.Unlock()
			}()
		}
	}()
	h.gateway = &Gateway{OriginAddr: h.originLn.Addr().String(), Config: o.gwCfg, Want: o.want, AuthKey: o.gwKey}
	go h.gateway.Serve(h.gatewayLn)
	h.gwAddr = h.gatewayLn.Addr().String()
	t.Cleanup(h.close)
	return h
}

func (h *harness) close() {
	h.gatewayLn.Close()
	h.originLn.Close()
	h.gateway.Close()
	h.mu.Lock()
	for _, o := range h.origins {
		o.Close()
	}
	h.mu.Unlock()
}

func (h *harness) origin() *Tunnel {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.origins) == 0 {
		return nil
	}
	return h.origins[len(h.origins)-1]
}

func (h *harness) dial() net.Conn {
	h.t.Helper()
	c, err := net.Dial("tcp", h.gwAddr)
	if err != nil {
		h.t.Fatal(err)
	}
	return c
}

// echoServer echoes every connection.
func echoServer(t testing.TB) (func() (net.Conn, error), net.Listener) {
	ln := listen(t)
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				io.Copy(c, c)
				c.(*net.TCPConn).CloseWrite()
				// Wait for the far side to close before releasing.
				io.Copy(io.Discard, c)
				c.Close()
			}()
		}
	}()
	addr := ln.Addr().String()
	return func() (net.Conn, error) { return net.Dial("tcp", addr) }, ln
}

// roundTrip writes data in random-sized pieces and reads the echo.
func roundTrip(t *testing.T, c net.Conn, data []byte, rng *rand.Rand, pause bool) []byte {
	t.Helper()
	errc := make(chan error, 1)
	go func() {
		for off := 0; off < len(data); {
			n := 1 + rng.Intn(20000)
			if n > len(data)-off {
				n = len(data) - off
			}
			if _, err := c.Write(data[off : off+n]); err != nil {
				errc <- err
				return
			}
			off += n
			if pause && rng.Intn(10) == 0 {
				time.Sleep(time.Millisecond)
			}
		}
		errc <- c.(*net.TCPConn).CloseWrite()
	}()
	c.SetReadDeadline(time.Now().Add(30 * time.Second))
	got, err := io.ReadAll(c)
	if err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if err := <-errc; err != nil {
		t.Fatalf("write: %v", err)
	}
	return got
}

func randData(seed int64, n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestEchoRandomData(t *testing.T) {
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial))
	data := randData(1, 3<<20)
	c := h.dial()
	defer c.Close()
	got := roundTrip(t, c, data, rand.New(rand.NewSource(2)), true)
	if !bytes.Equal(got, data) {
		t.Fatalf("echo mismatch: got %d bytes want %d", len(got), len(data))
	}
}

func TestRepeatedDataSentAsReferences(t *testing.T) {
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial))
	block := randData(3, 1<<20)
	data := bytes.Repeat(block, 5)
	c := h.dial()
	defer c.Close()
	got := roundTrip(t, c, data, rand.New(rand.NewSource(4)), false)
	if !bytes.Equal(got, data) {
		t.Fatal("echo mismatch")
	}
	gw, _ := h.gateway.Tunnel()
	st := gw.Stats()
	t.Logf("gateway: %s", st.Describe())
	if st.RefBytes < uint64(3*len(block)) {
		t.Fatalf("references cover %d bytes; want most of the 4 repeats (%d)", st.RefBytes, 4*len(block))
	}
	if st.WireOut > uint64(len(block))*2 {
		t.Fatalf("wire %d bytes for %d payload: repeats were not deduplicated", st.WireOut, len(data))
	}
}

// The cache is shared by all streams of a tunnel: a second connection that
// sends the same bytes gets references.
func TestCacheSharedAcrossStreams(t *testing.T) {
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial))
	block := randData(5, 512<<10)
	c1 := h.dial()
	if got := roundTrip(t, c1, block, rand.New(rand.NewSource(6)), false); !bytes.Equal(got, block) {
		t.Fatal("first stream mismatch")
	}
	c1.Close()
	gw, _ := h.gateway.Tunnel()
	before := gw.Stats().RefBytes
	c2 := h.dial()
	defer c2.Close()
	if got := roundTrip(t, c2, block, rand.New(rand.NewSource(7)), false); !bytes.Equal(got, block) {
		t.Fatal("second stream mismatch")
	}
	if ref := gw.Stats().RefBytes - before; ref < uint64(len(block))/2 {
		t.Fatalf("second stream: only %d of %d bytes as references", ref, len(block))
	}
}

// Partially changed data: only chunks around the changes are resent.
func TestPartialChangeResync(t *testing.T) {
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial))
	block := randData(8, 1<<20)
	changed := append([]byte(nil), block...)
	rng := rand.New(rand.NewSource(9))
	for i := 0; i < 16; i++ {
		changed[rng.Intn(len(changed))] ^= 0xff
	}
	// Insert bytes near the front: content-defined chunks must re-align.
	changed = append(append(append([]byte(nil), changed[:1000]...), []byte("inserted!")...), changed[1000:]...)
	c := h.dial()
	defer c.Close()
	data := append(append([]byte(nil), block...), changed...)
	if got := roundTrip(t, c, data, rng, false); !bytes.Equal(got, data) {
		t.Fatal("echo mismatch")
	}
	gw, _ := h.gateway.Tunnel()
	st := gw.Stats()
	if st.RefBytes < uint64(len(block))*3/4 {
		t.Fatalf("only %d bytes of the changed copy were references", st.RefBytes)
	}
}

func TestManyConcurrentStreams(t *testing.T) {
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial))
	const n = 48
	var wg sync.WaitGroup
	errs := make(chan error, n)
	shared := randData(10, 200<<10)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(100 + i)))
			var data []byte
			if i%2 == 0 {
				data = randData(int64(i), 10+rng.Intn(300<<10))
			} else {
				data = append(append([]byte(nil), shared...), randData(int64(i), rng.Intn(1000))...)
			}
			c, err := net.Dial("tcp", h.gwAddr)
			if err != nil {
				errs <- err
				return
			}
			defer c.Close()
			got := roundTrip(t, c, data, rng, true)
			if !bytes.Equal(got, data) {
				errs <- errors.New("stream data mismatch")
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	gw, _ := h.gateway.Tunnel()
	waitFor(t, "all streams freed", func() bool { return gw.NumStreams() == 0 && h.origin().NumStreams() == 0 })
}

// Small interactive messages must not wait for a full chunk or a timer.
func TestInteractiveLatency(t *testing.T) {
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial))
	c := h.dial()
	defer c.Close()
	msg := bytes.Repeat([]byte("x"), 60)
	buf := make([]byte, len(msg))
	var worst time.Duration
	var lat []time.Duration
	for i := 0; i < 50; i++ {
		start := time.Now()
		c.Write(msg)
		c.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, err := io.ReadFull(c, buf); err != nil {
			t.Fatal(err)
		}
		d := time.Since(start)
		lat = append(lat, d)
		if d > worst {
			worst = d
		}
		time.Sleep(2 * time.Millisecond)
	}
	med := median(lat)
	t.Logf("echo RTT through gateway+origin: median %v worst %v", med, worst)
	if med > 20*time.Millisecond {
		t.Fatalf("median RTT %v: interactive data is being held", med)
	}
}

func median(d []time.Duration) time.Duration {
	s := append([]time.Duration(nil), d...)
	for i := range s {
		for j := i + 1; j < len(s); j++ {
			if s[j] < s[i] {
				s[i], s[j] = s[j], s[i]
			}
		}
	}
	return s[len(s)/2]
}

// The client half-closes, then the server answers after seeing EOF.
func TestHalfClose(t *testing.T) {
	ln := listen(t)
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				in, _ := io.ReadAll(c)
				sum := sha256.Sum256(in)
				c.Write(sum[:])
			}()
		}
	}()
	addr := ln.Addr().String()
	h := newHarness(t, defaultOpts(func() (net.Conn, error) { return net.Dial("tcp", addr) }))
	c := h.dial()
	defer c.Close()
	data := randData(11, 700<<10)
	c.Write(data)
	c.(*net.TCPConn).CloseWrite()
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	got, err := io.ReadAll(c)
	if err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256(data)
	if !bytes.Equal(got, want[:]) {
		t.Fatalf("got %x want %x", got, want)
	}
}

// A target that cannot be dialed closes the client; the tunnel keeps working.
func TestTargetDialFailure(t *testing.T) {
	dial, _ := echoServer(t)
	var fail atomic.Bool
	fail.Store(true)
	h := newHarness(t, defaultOpts(func() (net.Conn, error) {
		if fail.Load() {
			return nil, errors.New("target down")
		}
		return dial()
	}))
	c := h.dial()
	c.Write([]byte("hello"))
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadAll(c); err != nil && !isReset(err) {
		t.Fatalf("expected EOF or reset, got %v", err)
	}
	c.Close()
	gw, _ := h.gateway.Tunnel()
	waitFor(t, "refused stream freed", func() bool { return gw.NumStreams() == 0 && h.origin().NumStreams() == 0 })
	fail.Store(false)
	c2 := h.dial()
	defer c2.Close()
	data := randData(12, 50<<10)
	if got := roundTrip(t, c2, data, rand.New(rand.NewSource(13)), false); !bytes.Equal(got, data) {
		t.Fatal("stream after failure mismatch")
	}
}

func isReset(err error) bool {
	var ne *net.OpError
	return errors.As(err, &ne)
}

// A client that stops reading must not stall other streams.
func TestStalledReaderDoesNotBlockOthers(t *testing.T) {
	ln := listen(t)
	defer ln.Close()
	big := randData(14, 8<<20)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				var cmd [1]byte
				if _, err := io.ReadFull(c, cmd[:]); err != nil {
					return
				}
				if cmd[0] == 'B' { // bulk: flood the client
					c.Write(big)
					return
				}
				io.Copy(c, c) // echo
			}()
		}
	}()
	addr := ln.Addr().String()
	h := newHarness(t, defaultOpts(func() (net.Conn, error) { return net.Dial("tcp", addr) }))
	stalled := h.dial()
	defer stalled.Close()
	stalled.Write([]byte("B")) // never read
	time.Sleep(200 * time.Millisecond)

	c := h.dial()
	defer c.Close()
	c.Write([]byte("E"))
	msg := []byte("ping through a busy tunnel")
	buf := make([]byte, len(msg))
	for i := 0; i < 20; i++ {
		c.Write(msg)
		c.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, err := io.ReadFull(c, buf); err != nil {
			t.Fatalf("echo stream stalled behind a stalled stream: %v", err)
		}
	}
}

// A client that disconnects in the middle of a transfer frees the stream on
// both ends.
func TestClientAbortFreesStream(t *testing.T) {
	ln := listen(t)
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				for {
					if _, err := c.Write(make([]byte, 32<<10)); err != nil {
						return
					}
				}
			}()
		}
	}()
	addr := ln.Addr().String()
	h := newHarness(t, defaultOpts(func() (net.Conn, error) { return net.Dial("tcp", addr) }))
	c := h.dial()
	io.ReadFull(c, make([]byte, 100<<10))
	c.(*net.TCPConn).SetLinger(0)
	c.Close()
	gw, _ := h.gateway.Tunnel()
	waitFor(t, "aborted stream freed", func() bool { return gw.NumStreams() == 0 && h.origin().NumStreams() == 0 })
}

// When the tunnel connection dies, its streams end and the next client gets
// a fresh tunnel with fresh caches.
func TestTunnelLossRecovers(t *testing.T) {
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial))
	c := h.dial()
	data := randData(15, 100<<10)
	c.Write(data[:1000])
	io.ReadFull(c, make([]byte, 1000))
	first, _ := h.gateway.Tunnel()
	h.origin().conn.Close() // cut the link
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadAll(c); err != nil && !isReset(err) {
		t.Fatalf("client on dead tunnel: %v", err)
	}
	c.Close()
	<-first.Done()
	time.Sleep(retryDelay)
	c2 := h.dial()
	defer c2.Close()
	if got := roundTrip(t, c2, data, rand.New(rand.NewSource(16)), false); !bytes.Equal(got, data) {
		t.Fatal("after reconnect: mismatch")
	}
	second, _ := h.gateway.Tunnel()
	if second == first {
		t.Fatal("gateway reused a dead tunnel")
	}
}

// Garbage after the handshake fails the tunnel without a panic.
func TestGarbageFramesFailTunnel(t *testing.T) {
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial))
	conn, err := net.Dial("tcp", h.originLn.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	br := bufio.NewReader(conn)
	bw := bufio.NewWriter(conn)
	if _, _, _, err := clientHandshake(conn, br, bw, defaultOpts(nil).want, nil, nil); err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(17))
	for i := 0; i < 20; i++ {
		conn.Write(randData(rng.Int63(), 64))
	}
	waitFor(t, "origin tunnel to fail", func() bool {
		o := h.origin()
		return o != nil && o.isClosed()
	})
	if err := h.origin().Err(); !errors.Is(err, errProtocol) {
		t.Logf("origin stopped with: %v", err)
	}
}

// A REF the receiver cannot resolve is a desync and fails the tunnel.
func TestBadReferenceDetected(t *testing.T) {
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial))
	conn, _ := net.Dial("tcp", h.originLn.Addr().String())
	defer conn.Close()
	br, bw := bufio.NewReader(conn), bufio.NewWriter(conn)
	if _, _, _, err := clientHandshake(conn, br, bw, defaultOpts(nil).want, nil, nil); err != nil {
		t.Fatal(err)
	}
	fw := frameWriter{w: bw}
	fw.head(kOpen, 0, 1)
	fw.ref(1, 1, 1, 0)
	bw.Flush()
	waitFor(t, "origin to reject the reference", func() bool {
		o := h.origin()
		return o != nil && o.isClosed()
	})
	if err := h.origin().Err(); !errors.Is(err, errProtocol) {
		t.Fatalf("expected protocol error, got %v", err)
	}
}

// A v2 origin closes the connection on the v3 magic: the gateway must say so.
func TestVersionMismatchDetected(t *testing.T) {
	ln := listen(t)
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		b := make([]byte, 10)
		io.ReadFull(c, b) // v2 reads its 10-byte handshake, sees bad magic, closes
		c.Close()
	}()
	_, err := DialTunnel(ln.Addr().String(), Config{}, defaultOpts(nil).want, nil)
	if !errors.Is(err, ErrVersion) {
		t.Fatalf("expected ErrVersion, got %v", err)
	}
}

func TestAuth(t *testing.T) {
	dial, _ := echoServer(t)
	o := defaultOpts(dial)
	o.orKey = []byte("correct horse")
	o.gwKey = []byte("wrong key")
	h := newHarness(t, o)
	c := h.dial()
	c.Write([]byte("x"))
	c.SetReadDeadline(time.Now().Add(3 * time.Second))
	if n, _ := c.Read(make([]byte, 1)); n != 0 {
		t.Fatal("unauthenticated gateway got data through")
	}
	c.Close()

	o.gwKey = o.orKey
	h2 := newHarness(t, o)
	c2 := h2.dial()
	defer c2.Close()
	data := randData(18, 10<<10)
	if got := roundTrip(t, c2, data, rand.New(rand.NewSource(19)), false); !bytes.Equal(got, data) {
		t.Fatal("authenticated tunnel mismatch")
	}
}

func TestNoGoroutineLeak(t *testing.T) {
	before := runtime.NumGoroutine()
	func() {
		dial, ln := echoServer(t)
		h := newHarness(t, defaultOpts(dial))
		for i := 0; i < 10; i++ {
			c := h.dial()
			data := randData(int64(i), 20<<10)
			if got := roundTrip(t, c, data, rand.New(rand.NewSource(int64(i))), false); !bytes.Equal(got, data) {
				t.Fatal("mismatch")
			}
			c.Close()
		}
		h.close()
		ln.Close()
	}()
	waitFor(t, "goroutines to exit", func() bool { return runtime.NumGoroutine() <= before+2 })
}

// A gateway announcing another protocol version gets an explicit refusal
// (status 1) instead of a tunnel.
func TestUnknownVersionRefused(t *testing.T) {
	dial, _ := echoServer(t)
	h := newHarness(t, defaultOpts(dial))
	c, err := net.Dial("tcp", h.originLn.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	hello := append([]byte(Magic), 9)                // version 9
	hello = append(hello, make([]byte, nonceLen)...) // nonce
	hello = append(hello, 0)                         // no parameters
	c.Write(hello)
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	reply := make([]byte, 5)
	if _, err := io.ReadFull(c, reply); err != nil {
		t.Fatal(err)
	}
	if string(reply[:4]) != Magic || reply[4] != statusVersion {
		t.Fatalf("reply %q, want version refusal", reply)
	}
	if h.origin() != nil {
		t.Fatal("a tunnel was created for an unknown version")
	}
}
