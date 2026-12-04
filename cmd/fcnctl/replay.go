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
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"runtime/pprof"
	"syscall"
	"text/tabwriter"
	"time"

	"fcn/internal/v3"
	"fcn/internal/v4"
)

type replayResult struct {
	mode     string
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
	chunk := fs.Int("chunk", 4096, "average chunk size")
	writeSize := fs.Int("write", 0, "target write size (0 = one write per packet batch of up to 8 KiB)")
	level := fs.Int("level", v4.DefaultCompress, "deflate level (v4)")
	memProfile := fs.String("memprofile", "", "write an allocation profile to this file")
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
	total := 0
	for _, s := range sessions {
		total += len(s)
	}
	fmt.Printf("dump %s: %d sessions, %d bytes%s\n", *dump, len(sessions), total,
		map[bool]string{true: " (rewritten without Minecraft compression)", false: ""}[*uncompressed])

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
func writePackets(c net.Conn, s []byte, limit int) error {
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
			s := <-next
			go func() {
				defer c.Close()
				writePackets(c, s, writeSize)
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
	for _, s := range sessions {
		c, err := net.Dial("tcp", ends.gatewayAddr())
		if err != nil {
			return r, err
		}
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
		t, err := v3.AcceptTunnel(c, br, cfg, v3.LimitsFromConfig(64<<20, 0, 0), nil, dial)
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
		t, err := v4.AcceptTunnel(c, br, cfg, v4.LimitsFromConfig(64<<20, 0, 0), nil, dial)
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
