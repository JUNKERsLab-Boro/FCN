package fcn

import (
	"bytes"
	"io"
	"math/rand"
	"net"
	"sort"
	"testing"
	"time"
)

// A CDC average of 2 MiB used to produce 8 MiB chunks, which the receiver
// rejected as malformed (review R-01). The maximum is now capped at MaxPayload.
func TestCDCLargeAverageNoLongerFails(t *testing.T) {
	if testing.Short() {
		t.Skip("large payload")
	}
	data := make([]byte, 9<<20) // zeros: no content boundary, so the hard maximum decides
	cfg := Config{ChunkSize: 2 << 20, Chunking: ChunkingCDC, CacheBytes: 64 << 20}
	got, _, _ := transfer(t, data, cfg, cfg, 64<<10)
	if !bytes.Equal(got, data) {
		t.Fatalf("mismatch: got %d bytes want %d", len(got), len(data))
	}
}

func TestChunkerMaxCappedAtMaxPayload(t *testing.T) {
	c := newChunker(ChunkingCDC, 2<<20)
	if c.max > MaxPayload {
		t.Fatalf("max = %d exceeds MaxPayload %d", c.max, MaxPayload)
	}
	buf := make([]byte, 9<<20)
	if n := c.cut(buf); n <= 0 || n > MaxPayload {
		t.Fatalf("cut = %d, want within (0, MaxPayload]", n)
	}
}

// Small pieces must go out as RAW frames (uncached), not as tiny chunks.
func TestSmallPiecesUseRawFrames(t *testing.T) {
	data := make([]byte, 0, 4000)
	for i := 0; i < 80; i++ {
		data = append(data, bytes.Repeat([]byte{byte(i)}, 50)...)
	}
	cfg := Config{ChunkSize: 16 << 10, Chunking: ChunkingFixed, CacheBytes: 16 << 20}
	got, repA, _ := transfer(t, data, cfg, cfg, 50)
	if !bytes.Equal(got, data) {
		t.Fatalf("mismatch")
	}
	if repA.RawFrames == 0 {
		t.Fatalf("expected RAW frames for small writes, got none (chunks=%d hits=%d misses=%d)",
			repA.Chunks, repA.CacheHits, repA.CacheMisses)
	}
}

// A single small message must not wait for a full chunk.
func TestInteractiveMessageLatencyBounded(t *testing.T) {
	appAsrv, appAcli := tcpPair(t)
	appBsrv, appBcli := tcpPair(t)
	tunA, tunB := tcpPair(t)
	cfg := Config{ChunkSize: 16 << 10, Chunking: ChunkingFixed, CacheBytes: 16 << 20}

	done := make(chan error, 2)
	go func() { _, err := RunSession(appAsrv, tunA, cfg); done <- err }()
	go func() { _, err := RunSession(appBsrv, tunB, cfg); done <- err }()

	// Let the session settle, then time 5 small messages end to end and use
	// the median. A single sample was flaky under -race and parallel load.
	time.Sleep(20 * time.Millisecond)
	msg := bytes.Repeat([]byte("m"), 100)
	buf := make([]byte, len(msg))
	var lat []time.Duration
	for i := 0; i < 5; i++ {
		start := time.Now()
		if _, err := appAcli.Write(msg); err != nil {
			t.Fatal(err)
		}
		appBcli.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, err := io.ReadFull(appBcli, buf); err != nil {
			t.Fatal(err)
		}
		lat = append(lat, time.Since(start))
		if !bytes.Equal(buf, msg) {
			t.Fatalf("message mismatch")
		}
		time.Sleep(10 * time.Millisecond)
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	median := lat[len(lat)/2]
	// Loopback RTT is well under 1 ms; the flush wait (<= MaxWait) dominates.
	if median > 100*time.Millisecond {
		t.Fatalf("interactive message median %v, want under 100ms", median)
	}
	appAcli.(*net.TCPConn).CloseWrite()
	appBcli.(*net.TCPConn).CloseWrite()
	<-done
	<-done
}

// Ordering must hold when RAW pieces and cached chunks are interleaved.
func TestMixedRawAndChunkOrderPreserved(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	var data []byte
	for len(data) < 1<<20 {
		if rng.Intn(3) == 0 {
			n := 1 + rng.Intn(100) // small, interactive-like
			b := make([]byte, n)
			rng.Read(b)
			data = append(data, b...)
		} else {
			b := make([]byte, 8<<10+rng.Intn(16<<10)) // large, cacheable
			rng.Read(b)
			data = append(data, b...)
		}
	}
	cfg := Config{ChunkSize: 16 << 10, Chunking: ChunkingCDC, CacheBytes: 16 << 20}
	got, repA, _ := transfer(t, data, cfg, cfg, 1000)
	if !bytes.Equal(got, data) {
		t.Fatalf("mixed stream corrupted: got %d want %d bytes", len(got), len(data))
	}
	// Whether any RAW frame appears depends on timing: RAW frames come from
	// the idle/max-wait flush, which a fast loopback writer may never trigger.
	// Requiring one made this test flaky (about 1 run in 7 under parallel
	// packages). TestSmallPiecesUseRawFrames covers the RAW path with pauses;
	// here only order and content matter.
	if repA.Chunks == 0 {
		t.Fatalf("expected chunk frames, got none (raw=%d)", repA.RawFrames)
	}
}

// An oversized frame is admitted when the data queue is empty, so the byte
// bound cannot deadlock a single large chunk.
func TestOutboxAdmitsOversizedFrameWhenEmpty(t *testing.T) {
	ob := newOutbox(4, 100)
	if err := ob.pushData(frame{typ: typeData, payload: make([]byte, 1000)}); err != nil {
		t.Fatal(err)
	}
	if ob.dataBytes != 1000 {
		t.Fatalf("dataBytes = %d, want 1000", ob.dataBytes)
	}
}
