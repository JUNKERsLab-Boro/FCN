package v4

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"errors"
	"io"
	"math/rand"
	"net"
	"testing"
	"time"
)

// mcPacket frames body as a Minecraft packet: VarInt(len) + body.
func mcPacket(body []byte) []byte {
	var b []byte
	v := len(body)
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	b = append(b, byte(v))
	return append(b, body...)
}

// mcZlibPacket frames data the way a server with compression on does:
// VarInt(len) + VarInt(dataLength) + zlib(data).
func mcZlibPacket(data []byte) []byte {
	var z bytes.Buffer
	w := zlib.NewWriter(&z)
	w.Write(data)
	w.Close()
	var body []byte
	v := len(data)
	for v >= 0x80 {
		body = append(body, byte(v)|0x80)
		v >>= 7
	}
	body = append(body, byte(v))
	return mcPacket(append(body, z.Bytes()...))
}

// mcStream builds a stream of small packets with big ones (some repeated)
// between them, like chunk data among entity updates.
func mcStream(seed int64, n int, bigs [][]byte) []byte {
	rng := rand.New(rand.NewSource(seed))
	var s []byte
	for i := 0; i < n; i++ {
		small := make([]byte, 5+rng.Intn(60))
		small[0] = byte(0x30 + rng.Intn(8)) // packet id
		for j := 1; j < len(small); j++ {
			small[j] = byte(rng.Intn(4)) // compressible
		}
		s = append(s, mcPacket(small)...)
		if rng.Intn(3) == 0 {
			s = append(s, bigs[rng.Intn(len(bigs))]...)
		}
	}
	return s
}

func feed(sp splitter, data []byte, rng *rand.Rand) []cut {
	var all []cut
	var off int64
	for len(data) > 0 {
		n := 1 + rng.Intn(5000)
		if n > len(data) {
			n = len(data)
		}
		all = sp.scan(data[:n], off, all)
		sp.tail(true) // full reads: random piece ends are not evidence against framing
		off += int64(n)
		data = data[n:]
	}
	return all
}

// Cached-chunk boundaries depend on the packets, never on read sizes.
func TestMCSplitterIndependentOfReads(t *testing.T) {
	bigs := [][]byte{mcPacket(randData(1, 3000)), mcPacket(randData(2, 70000)), mcZlibPacket(bytes.Repeat([]byte("chunk"), 4000))}
	data := mcStream(5, 400, bigs)
	cached := func(cs []cut) []cut {
		var out []cut
		for _, c := range cs {
			if c.kind&segCache != 0 {
				out = append(out, c)
			}
		}
		return out
	}
	a := cached(feed(newMCSplitter(DefaultChunkAvg, DefaultMinChunk), data, rand.New(rand.NewSource(1))))
	b := cached(feed(newMCSplitter(DefaultChunkAvg, DefaultMinChunk), data, rand.New(rand.NewSource(2))))
	if len(a) == 0 || len(a) != len(b) {
		t.Fatalf("cut counts %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("cut %d differs: %+v vs %+v", i, a[i], b[i])
		}
	}
	// Every segment, cached or not, must respect the chunk size limit when
	// cached, and cuts must be strictly increasing.
	prev := int64(0)
	for _, c := range feed(newMCSplitter(DefaultChunkAvg, DefaultMinChunk), data, rand.New(rand.NewSource(3))) {
		if c.end <= prev {
			t.Fatalf("cut %d not after %d", c.end, prev)
		}
		if c.kind&segCache != 0 && c.end-prev > MaxChunk {
			t.Fatalf("cached segment of %d bytes", c.end-prev)
		}
		prev = c.end
	}
}

// zlib packets are one raw chunk each (no deflate, no CDC); small packets
// are never cached.
func TestMCSplitterKinds(t *testing.T) {
	z := mcZlibPacket(randData(20, 600))
	small := mcPacket([]byte{0x20, 1, 2, 3})
	data := append(append(append([]byte(nil), small...), z...), small...)
	sp := newMCSplitter(DefaultChunkAvg, DefaultMinChunk)
	cuts := sp.scan(data, 0, nil)
	want := []cut{
		{int64(len(small)), 0},
		{int64(len(small) + len(z)), segCache | segRaw},
		{int64(len(data)), 0},
	}
	if len(cuts) != len(want) {
		t.Fatalf("cuts %+v, want %+v", cuts, want)
	}
	for i := range want {
		if cuts[i] != want[i] {
			t.Fatalf("cuts %+v, want %+v", cuts, want)
		}
	}
}

// Data that is not Minecraft framing switches the splitter to CDC.
func TestMCSplitterFallsBack(t *testing.T) {
	sp := newMCSplitter(DefaultChunkAvg, DefaultMinChunk)
	data := randData(9, 1<<20)
	var off int64
	rng := rand.New(rand.NewSource(10))
	for len(data) > 0 {
		n := min2(1+rng.Intn(3000), len(data))
		sp.scan(data[:n], off, nil)
		sp.tail(false)
		off += int64(n)
		data = data[n:]
	}
	if sp.fb == nil && !sp.giveUp {
		t.Fatal("random data still treated as Minecraft framing")
	}
	if hold, _ := sp.tail(false); hold {
		t.Fatal("fallback splitter holds data")
	}
}

// A packet repeated later in the stream (another connection, as a chunk
// revisit) crosses the tunnel as a reference; the bytes arrive intact even
// when written in random pieces.
func TestMCRepeatedPacketsAsReferences(t *testing.T) {
	dial, _ := echoServer(t)
	o := defaultOpts(dial)
	o.gwCfg.CompressLevel = DefaultCompress
	o.orCfg.CompressLevel = DefaultCompress
	h := newHarness(t, o)
	bigs := [][]byte{mcPacket(randData(11, 5000)), mcPacket(randData(12, 9000)), mcZlibPacket(bytes.Repeat([]byte("section"), 3000))}
	data := mcStream(13, 300, bigs)
	for i := 0; i < 2; i++ {
		c := h.dial()
		got := roundTripPackets(t, c, data, rand.New(rand.NewSource(int64(14+i))))
		c.Close()
		if !bytes.Equal(got, data) {
			t.Fatalf("connection %d: stream changed in transit", i)
		}
	}
	gw, _ := h.gateway.Tunnel()
	st := gw.Stats()
	t.Logf("gateway: %s", st.Describe())
	bigBytes := 0
	for _, b := range bigs {
		bigBytes += len(b)
	}
	if st.RefBytes < uint64(len(data)) {
		t.Fatalf("references cover %d bytes, want at least one connection's worth (%d)", st.RefBytes, len(data))
	}
	if st.CacheInserts > 20 {
		t.Fatalf("%d cache inserts: small packets should not be cached", st.CacheInserts)
	}
	if st.LitGrouped == 0 || st.ZWire >= st.ZRaw {
		t.Fatalf("small packets were not compressed in groups: %s", st.Describe())
	}
}

// NoCache (benchmarks) sends the same bytes without any cache insert or
// reference, still framed and compressed.
func TestNoCacheSendsNoReferences(t *testing.T) {
	dial, _ := echoServer(t)
	o := defaultOpts(dial)
	o.gwCfg = Config{CompressLevel: DefaultCompress, NoCache: true}
	o.orCfg = Config{CompressLevel: DefaultCompress, NoCache: true}
	h := newHarness(t, o)
	bigs := [][]byte{mcPacket(randData(41, 5000)), mcZlibPacket(bytes.Repeat([]byte("section"), 3000))}
	data := mcStream(42, 200, bigs)
	for i := 0; i < 2; i++ {
		c := h.dial()
		got := roundTripPackets(t, c, data, rand.New(rand.NewSource(int64(43+i))))
		c.Close()
		if !bytes.Equal(got, data) {
			t.Fatalf("connection %d: stream changed in transit", i)
		}
	}
	gw, _ := h.gateway.Tunnel()
	st := gw.Stats()
	if st.RefBytes != 0 || st.CacheInserts != 0 {
		t.Fatalf("no-cache tunnel used the cache: %s", st.Describe())
	}
	if st.ZWire == 0 || st.ZWire >= st.ZRaw {
		t.Fatalf("no-cache tunnel did not compress: %s", st.Describe())
	}
}

// Every frame inside a group is checked like a frame on the wire, and a
// group may not contain another group.
func TestBadGroupFailsTunnel(t *testing.T) {
	for _, inner := range [][]byte{
		{kGroup<<4 | 0, 1, 1, 0}, // nested group
		{kLit<<4 | 0, 1, 5, 'a'}, // truncated literal
		{0xf0},                   // unknown kind
	} {
		dial, _ := echoServer(t)
		h := newHarness(t, defaultOpts(dial))
		conn, err := net.Dial("tcp", h.originLn.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		br, bw := bufio.NewReader(conn), bufio.NewWriter(conn)
		if _, _, _, err := clientHandshake(conn, br, bw, defaultOpts(nil).want, nil, nil); err != nil {
			t.Fatal(err)
		}
		d, _ := newDeflater(DefaultCompress)
		comp, _ := d.compress(append([]byte{kOpen << 4, 1}, inner...))
		fw := frameWriter{w: bw}
		fw.group(2+len(inner), comp)
		bw.Flush()
		waitFor(t, "origin to reject the group", func() bool {
			o := h.origin()
			return o != nil && o.isClosed()
		})
		if err := h.origin().Err(); !errors.Is(err, errProtocol) {
			t.Fatalf("inner %x: expected protocol error, got %v", inner, err)
		}
		conn.Close()
	}
}

// roundTripPackets sends a Minecraft-framed stream the way a server does:
// each write carries one or more whole packets (a random number of them), so
// reads on the sending end start on packet boundaries. roundTrip's arbitrary
// write sizes can make the splitter's alignment probe (correctly) give up on
// framing and fall back to CDC, which is what made the cache-efficiency
// assertions below flaky; framing under arbitrary reads is covered by
// TestMCSplitterIndependentOfReads and TestMCSplitterFallsBack.
func roundTripPackets(t *testing.T, c net.Conn, data []byte, rng *rand.Rand) []byte {
	t.Helper()
	var ends []int
	for o := 0; o < len(data); {
		l, n := uvarint32(data[o:])
		if n <= 0 {
			t.Fatalf("not a packet stream at %d", o)
		}
		o += n + int(l)
		ends = append(ends, o)
	}
	errc := make(chan error, 1)
	go func() {
		start := 0
		for i := 0; i < len(ends); {
			i += 1 + rng.Intn(8)
			end := ends[min(i, len(ends))-1]
			if _, err := c.Write(data[start:end]); err != nil {
				errc <- err
				return
			}
			start = end
		}
		errc <- c.(*net.TCPConn).CloseWrite()
	}()
	c.SetReadDeadline(time.Now().Add(30 * time.Second))
	got, err := io.ReadAll(c)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if err := <-errc; err != nil {
		t.Fatalf("write: %v", err)
	}
	return got
}
