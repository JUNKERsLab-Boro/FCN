package main

// replay sends a recorded server->client Minecraft stream (testbed run.mjs
// --dump) through real tunnels on loopback and reports what crossed the
// tunnel. It needs no Minecraft server, so v3 and v4 can be compared on
// exactly the same bytes, repeatably.
//
// The dump is the concatenation of every connection's server->client bytes.
// Each connection starts with Set Compression (03 03 xx xx) when the server
// compresses; replay splits there and sends each session over its own
// connection, one after another, as the benchmark did. With -uncompressed
// each session is rewritten into the format the server would have sent with
// network-compression-threshold=-1 (same packets, no zlib), which shows what
// FCN does when it, not Minecraft, compresses the uplink.

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"crypto/aes"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"runtime/pprof"
	"sort"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	"fcn/internal/v3"
	"fcn/internal/v4"
)

type replayResult struct {
	mode     string
	probe    []time.Duration // interactive RTTs measured during the replay
	payload  int
	wire     uint64
	refBytes uint64
	litRaw   uint64
	litZRaw  uint64
	litZWire uint64
	inserts  uint64
	elapsed  time.Duration
	cpu      time.Duration
	allocs   uint64
	allocB   uint64
	ok       bool
}

func replay(args []string) error {
	fs := flag.NewFlagSet("replay", flag.ExitOnError)
	dump := fs.String("dump", "testbed/results/dump-s2c-t256.bin", "recorded server->client stream")
	modes := fs.String("mode", "raw,v3,v4", "comma-separated: raw (direct, harness cost only), v3, v4, v4cdc")
	repeat := fs.Int("repeat", 1, "replay the sessions this many times in a row (the cache persists)")
	uncompressed := fs.Bool("uncompressed", false, "rewrite the sessions as if Minecraft compression were off")
	encrypt := fs.Bool("encrypt", false, "encrypt every session with its own random key, AES-128-CFB8 as online-mode Minecraft does")
	chunk := fs.Int("chunk", 4096, "average chunk size")
	writeSize := fs.Int("write", 0, "target write size (0 = one write per packet batch of up to 8 KiB)")
	level := fs.Int("level", v4.DefaultCompress, "deflate level (v4)")
	memProfile := fs.String("memprofile", "", "write an allocation profile to this file")
	rate := fs.Float64("rate", 0, "limit the origin->gateway tunnel to this many bytes/s (125000 = 1 Mbps); also measures interactive RTT")
	cpuProfile := fs.String("cpuprofile", "", "write a CPU profile of the replay runs to this file")
	fs.Parse(args)
	if *memProfile != "" {
		runtime.MemProfileRate = 1
	}
	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			return err
		}
		defer f.Close()
		pprof.StartCPUProfile(f)
		defer pprof.StopCPUProfile()
	}

	raw, err := os.ReadFile(*dump)
	if err != nil {
		return err
	}
	sessions, err := splitSessions(raw)
	if err != nil {
		return err
	}
	if *uncompressed {
		for i, s := range sessions {
			if sessions[i], err = decompressSession(s); err != nil {
				return fmt.Errorf("session %d: %w", i, err)
			}
		}
	}
	base := sessions
	for i := 1; i < *repeat; i++ {
		sessions = append(sessions, base...)
	}
	if *encrypt {
		if *writeSize == 0 {
			*writeSize = fixedWrites
		}
		// Each login negotiates a new shared secret, so a repeated session
		// is encrypted with a different key, as on a real reconnect.
		for i, s := range sessions {
			if sessions[i], err = encryptCFB8(s); err != nil {
				return err
			}
		}
	}
	total := 0
	for _, s := range sessions {
		total += len(s)
	}
	fmt.Printf("dump %s: %d sessions, %d bytes%s%s\n", *dump, len(sessions), total,
		map[bool]string{true: " (rewritten without Minecraft compression)", false: ""}[*uncompressed],
		map[bool]string{true: " (encrypted, AES-128-CFB8 per session)", false: ""}[*encrypt])

	replayRate = *rate
	var results []replayResult
	for _, m := range bytes.Split([]byte(*modes), []byte(",")) {
		r, err := replayOnce(string(m), sessions, *chunk, *writeSize, *level)
		if err != nil {
			return fmt.Errorf("%s: %w", m, err)
		}
		results = append(results, r)
	}
	if *memProfile != "" {
		f, err := os.Create(*memProfile)
		if err != nil {
			return err
		}
		pprof.Lookup("allocs").WriteTo(f, 0)
		f.Close()
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "mode\tpayload B\ttunnel B\treduction\tref B\tlit raw B\tdeflate in→out B\tcache inserts\tCPU ms\tallocs\talloc MB\tintact\t")
	for _, r := range results {
		fmt.Fprintf(tw, "%s\t%d\t%d\t%.1f%%\t%d\t%d\t%d→%d\t%d\t%d\t%d\t%.1f\t%v\t\n",
			r.mode, r.payload, r.wire, 100*(1-float64(r.wire)/float64(r.payload)), r.refBytes, r.litRaw,
			r.litZRaw, r.litZWire, r.inserts, r.cpu.Milliseconds(), r.allocs, float64(r.allocB)/(1<<20), r.ok)
	}
	tw.Flush()
	fmt.Println("CPU and allocations cover both tunnel ends plus the loopback test client and server.")
	if *rate > 0 {
		fmt.Printf("\norigin->gateway limited to %.0f bytes/s; an echo probe sent 30 bytes every 100 ms during the replay:\n", *rate)
		for _, r := range results {
			if r.mode == "raw" {
				continue
			}
			sort.Slice(r.probe, func(i, j int) bool { return r.probe[i] < r.probe[j] })
			q := func(f float64) time.Duration {
				if len(r.probe) == 0 {
					return 0
				}
				return r.probe[int(f*float64(len(r.probe)-1))].Round(time.Millisecond)
			}
			fmt.Printf("  %-5s replay took %v; probe RTT median %v, p90 %v, p99 %v, max %v (%d probes)\n",
				r.mode, r.elapsed.Round(time.Second), q(0.5), q(0.9), q(0.99), q(1), len(r.probe))
		}
	}
	return nil
}

var setCompression = []byte{3, 3}

// splitSessions cuts the dump at each Set Compression packet.
func splitSessions(b []byte) ([][]byte, error) {
	var out [][]byte
	start := 0
	for o := 0; o < len(b); {
		if o > start && bytes.HasPrefix(b[o:], setCompression) && o+4 <= len(b) {
			out = append(out, b[start:o])
			start = o
		}
		l, n := mcVarint(b[o:])
		if n == 0 || o+n+l > len(b) {
			return nil, fmt.Errorf("dump is not Minecraft framing at offset %d", o)
		}
		o += n + l
	}
	return append(out, b[start:]), nil
}

func mcVarint(b []byte) (int, int) {
	v := 0
	for i := 0; i < 5 && i < len(b); i++ {
		v |= int(b[i]&0x7f) << (7 * i)
		if b[i]&0x80 == 0 {
			return v, i + 1
		}
	}
	return 0, 0
}

func appendVarint(b []byte, v int) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

// decompressSession rewrites a compressed-format session into the
// uncompressed format: Set Compression is dropped and every packet becomes
// VarInt(len) + id + data.
func decompressSession(b []byte) ([]byte, error) {
	var out []byte
	compressed := false
	for o := 0; o < len(b); {
		l, n := mcVarint(b[o:])
		p := b[o+n : o+n+l]
		o += n + l
		if !compressed {
			if bytes.HasPrefix(b[o-n-l:], setCompression) && l == 3 {
				compressed = true
				continue
			}
			out = append(appendVarint(out, len(p)), p...)
			continue
		}
		dl, m := mcVarint(p)
		body := p[m:]
		if dl > 0 {
			r, err := zlib.NewReader(bytes.NewReader(body))
			if err != nil {
				return nil, err
			}
			body, err = io.ReadAll(r)
			if err != nil {
				return nil, err
			}
		}
		out = append(appendVarint(out, len(body)), body...)
	}
	return out, nil
}

// writePackets writes s in pieces that end at packet boundaries (up to
// limit bytes each, or single packets when larger), as a server flushing
// its packet queue does.
// fixedWrites: 8 KiB writes regardless of content (encrypted sessions have
// no readable framing).
const fixedWrites = -2

func writePackets(c net.Conn, s []byte, limit int) error {
	if limit == fixedWrites {
		for o := 0; o < len(s); o += 8 << 10 {
			if _, err := c.Write(s[o:min(o+8<<10, len(s))]); err != nil {
				return err
			}
		}
		return nil
	}
	if limit < 0 {
		_, err := c.Write(s)
		return err
	}
	if limit == 0 {
		limit = 8 << 10
	}
	start := 0
	for o := 0; o < len(s); {
		l, n := mcVarint(s[o:])
		if n == 0 || l < 0 {
			// not Minecraft framing (encrypted): fixed-size writes
			for ; start < len(s); start += limit {
				if _, err := c.Write(s[start:min(start+limit, len(s))]); err != nil {
					return err
				}
			}
			return nil
		}
		next := o + n + l
		if next-start > limit && o > start {
			if _, err := c.Write(s[start:o]); err != nil {
				return err
			}
			start = o
		}
		o = next
	}
	_, err := c.Write(s[start:])
	return err
}

type tunnelEnds interface {
	gatewayAddr() string
	originStats() (wire, ref, litRaw, litZRaw, litZWire, inserts uint64)
	close()
}

func replayOnce(mode string, sessions [][]byte, chunk, writeSize, level int) (replayResult, error) {
	// Target: serves session i to the i-th connection.
	tl, err := listen()
	if err != nil {
		return replayResult{}, err
	}
	defer tl.Close()
	next := make(chan []byte, len(sessions))
	for _, s := range sessions {
		next <- s
	}
	go func() {
		for {
			c, err := tl.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				var cmd [1]byte
				if _, err := io.ReadFull(c, cmd[:]); err != nil {
					return
				}
				if cmd[0] == 'E' { // interactive probe: echo
					io.Copy(c, c)
					return
				}
				writePackets(c, <-next, writeSize)
				c.(*net.TCPConn).CloseWrite()
				io.Copy(io.Discard, c)
			}()
		}
	}()
	dial := func() (net.Conn, error) { return net.Dial("tcp", tl.Addr().String()) }

	var ends tunnelEnds
	switch mode {
	case "raw":
		ends = rawEnds(tl.Addr().String())
	case "v3":
		ends, err = startV3Replay(dial, chunk)
	case "v4", "v4cdc":
		ends, err = startV4Replay(dial, chunk, level, mode == "v4cdc")
	default:
		return replayResult{}, fmt.Errorf("unknown mode %q", mode)
	}
	if err != nil {
		return replayResult{}, err
	}
	defer ends.close()

	runtime.GC()
	var ms0, ms1 runtime.MemStats
	runtime.ReadMemStats(&ms0)
	cpu0 := cpuTime()
	start := time.Now()
	r := replayResult{mode: mode, ok: true}
	stopProbe := make(chan struct{})
	probeDone := make(chan []time.Duration, 1)
	if replayRate > 0 && mode != "raw" {
		go func() { probeDone <- probe(ends.gatewayAddr(), stopProbe) }()
	} else {
		probeDone <- nil
	}
	for _, s := range sessions {
		c, err := net.Dial("tcp", ends.gatewayAddr())
		if err != nil {
			return r, err
		}
		c.Write([]byte{'S'})
		h := sha256.New()
		c.SetReadDeadline(time.Now().Add(2 * time.Minute))
		n, err := io.Copy(h, c)
		c.Close()
		if err != nil {
			return r, err
		}
		r.payload += int(n)
		if !bytes.Equal(h.Sum(nil), sha256Of(s)) {
			r.ok = false
		}
	}
	r.elapsed = time.Since(start)
	close(stopProbe)
	r.probe = <-probeDone
	// Let the origin finish its accounting for the last stream.
	time.Sleep(100 * time.Millisecond)
	r.cpu = cpuTime() - cpu0
	runtime.ReadMemStats(&ms1)
	r.allocs = ms1.Mallocs - ms0.Mallocs
	r.allocB = ms1.TotalAlloc - ms0.TotalAlloc
	r.wire, r.refBytes, r.litRaw, r.litZRaw, r.litZWire, r.inserts = ends.originStats()
	if mode == "raw" {
		r.wire = uint64(r.payload)
	}
	if !r.ok {
		return r, errors.New("stream content changed in transit")
	}
	return r, nil
}

// replayRate, if > 0, limits the origin's tunnel writes (bytes/s).
var replayRate float64

// probe measures echo round trips of small messages until stop is closed.
func probe(addr string, stop chan struct{}) []time.Duration {
	c, err := net.Dial("tcp", addr)
	if err != nil {
		return nil
	}
	defer c.Close()
	c.(*net.TCPConn).SetNoDelay(true)
	c.Write([]byte{'E'})
	msg := make([]byte, 30)
	msg[0] = 29 // a Minecraft-framed packet
	buf := make([]byte, len(msg))
	var rtt []time.Duration
	for i := 0; ; i++ {
		select {
		case <-stop:
			return rtt
		case <-time.After(100 * time.Millisecond):
		}
		msg[1] = byte(i)
		start := time.Now()
		c.Write(msg)
		c.SetReadDeadline(time.Now().Add(30 * time.Second))
		if _, err := io.ReadFull(c, buf); err != nil {
			return rtt
		}
		rtt = append(rtt, time.Since(start))
	}
}

// throttled limits writes to rate bytes per second, like a slow uplink
// whose sender blocks once the link is busy.
type throttled struct {
	net.Conn
	rate float64
	mu   sync.Mutex
	next time.Time
}

func (c *throttled) Write(p []byte) (int, error) {
	total := 0
	for len(p) > 0 {
		n := min(len(p), 1024)
		c.mu.Lock()
		now := time.Now()
		if c.next.Before(now) {
			c.next = now
		}
		c.next = c.next.Add(time.Duration(float64(n) / c.rate * float64(time.Second)))
		wait := time.Until(c.next)
		c.mu.Unlock()
		time.Sleep(wait)
		w, err := c.Conn.Write(p[:n])
		total += w
		if err != nil {
			return total, err
		}
		p = p[n:]
	}
	return total, nil
}

func throttle(c net.Conn) net.Conn {
	if replayRate > 0 {
		return &throttled{Conn: c, rate: replayRate}
	}
	return c
}

func sha256Of(b []byte) []byte { h := sha256.Sum256(b); return h[:] }

func cpuTime() time.Duration {
	var ru syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// ---- raw: the client talks to the target directly ----

type rawEnds string

func (r rawEnds) gatewayAddr() string { return string(r) }
func (r rawEnds) originStats() (uint64, uint64, uint64, uint64, uint64, uint64) {
	return 0, 0, 0, 0, 0, 0
}
func (r rawEnds) close() {}

// ---- v3 ----

type v3Ends struct {
	gw     *v3.Gateway
	gwLn   net.Listener
	orLn   net.Listener
	origin chan *v3.Tunnel
	or     *v3.Tunnel
}

func startV3Replay(dial func() (net.Conn, error), chunk int) (*v3Ends, error) {
	e := &v3Ends{origin: make(chan *v3.Tunnel, 1)}
	var err error
	if e.orLn, err = listen(); err != nil {
		return nil, err
	}
	cfg := v3.Config{ChunkAvg: chunk, CompressLevel: v3.DefaultCompress}
	go func() {
		c, err := e.orLn.Accept()
		if err != nil {
			return
		}
		br := bufio.NewReaderSize(c, 64<<10)
		magic := make([]byte, 4)
		if _, err := io.ReadFull(br, magic); err != nil {
			return
		}
		t, err := v3.AcceptTunnel(throttle(c), br, cfg, v3.LimitsFromConfig(64<<20, 0, 0), nil, dial)
		if err == nil {
			e.origin <- t
		}
	}()
	if e.gwLn, err = listen(); err != nil {
		return nil, err
	}
	e.gw = &v3.Gateway{OriginAddr: e.orLn.Addr().String(), Config: cfg, Want: v3.WantFromConfig(64<<20, 0, 0)}
	go e.gw.Serve(e.gwLn)
	return e, nil
}

func (e *v3Ends) gatewayAddr() string { return e.gwLn.Addr().String() }
func (e *v3Ends) originStats() (uint64, uint64, uint64, uint64, uint64, uint64) {
	if e.or == nil {
		e.or = <-e.origin
	}
	s := e.or.Stats()
	return s.WireOut, s.RefBytes, s.LitRaw, s.LitZRaw, s.LitZWire, s.CacheInserts
}
func (e *v3Ends) close() { e.gwLn.Close(); e.orLn.Close(); e.gw.Close() }

// ---- v4 ----

type v4Ends struct {
	gw     *v4.Gateway
	gwLn   net.Listener
	orLn   net.Listener
	origin chan *v4.Tunnel
	or     *v4.Tunnel
}

func startV4Replay(dial func() (net.Conn, error), chunk, level int, cdc bool) (*v4Ends, error) {
	e := &v4Ends{origin: make(chan *v4.Tunnel, 1)}
	var err error
	if e.orLn, err = listen(); err != nil {
		return nil, err
	}
	cfg := v4.Config{ChunkAvg: chunk, CompressLevel: level}
	if cdc {
		cfg.Framing = v4.FramingCDC
	}
	go func() {
		c, err := e.orLn.Accept()
		if err != nil {
			return
		}
		br := bufio.NewReaderSize(c, 64<<10)
		magic := make([]byte, 4)
		if _, err := io.ReadFull(br, magic); err != nil {
			return
		}
		t, err := v4.AcceptTunnel(throttle(c), br, cfg, v4.LimitsFromConfig(64<<20, 0, 0), nil, dial)
		if err == nil {
			e.origin <- t
		}
	}()
	if e.gwLn, err = listen(); err != nil {
		return nil, err
	}
	e.gw = &v4.Gateway{OriginAddr: e.orLn.Addr().String(), Config: cfg, Want: v4.WantFromConfig(64<<20, 0, 0)}
	go e.gw.Serve(e.gwLn)
	return e, nil
}

func (e *v4Ends) gatewayAddr() string { return e.gwLn.Addr().String() }
func (e *v4Ends) originStats() (uint64, uint64, uint64, uint64, uint64, uint64) {
	if e.or == nil {
		e.or = <-e.origin
	}
	s := e.or.Stats()
	return s.WireOut, s.RefBytes, s.LitRaw, s.ZRaw, s.ZWire, s.CacheInserts
}
func (e *v4Ends) close() { e.gwLn.Close(); e.orLn.Close(); e.gw.Close() }

// encryptCFB8 returns p encrypted with AES-128 in CFB8 mode, key and IV
// equal to a fresh random 16-byte secret (Minecraft uses the shared secret
// as both).
func encryptCFB8(p []byte) ([]byte, error) {
	key := make([]byte, 16)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	reg := make([]byte, 16)
	copy(reg, key)
	ks := make([]byte, 16)
	out := make([]byte, len(p))
	for i, b := range p {
		block.Encrypt(ks, reg)
		c := b ^ ks[0]
		out[i] = c
		copy(reg, reg[1:])
		reg[15] = c
	}
	return out, nil
}
