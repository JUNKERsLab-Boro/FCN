package fcn

import (
	"bytes"
	"crypto/rand"
	"io"
	"net"
	"testing"
	"time"
)

func tcpPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ch := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		ch <- c
	}()
	c1, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	c2 := <-ch
	t.Cleanup(func() { c1.Close(); c2.Close() })
	return c1, c2
}

// transfer pushes data through two FCN endpoints wired back to back and
// returns what arrived at the far end.
func transfer(t *testing.T, data []byte, cfgA, cfgB Config, writeSize int) ([]byte, Report, Report) {
	t.Helper()
	appAsrv, appAcli := tcpPair(t) // appAcli writes, appAsrv is endpoint A's app side
	appBsrv, appBcli := tcpPair(t) // appBsrv is endpoint B's app side, appBcli reads
	tunA, tunB := tcpPair(t)

	type result struct {
		rep Report
		err error
	}
	ra := make(chan result, 1)
	rb := make(chan result, 1)
	go func() {
		rep, err := RunSession(appAsrv, tunA, cfgA)
		ra <- result{rep, err}
	}()
	go func() {
		rep, err := RunSession(appBsrv, tunB, cfgB)
		rb <- result{rep, err}
	}()

	go func() {
		for off := 0; off < len(data); off += writeSize {
			end := min(off+writeSize, len(data))
			if _, err := appAcli.Write(data[off:end]); err != nil {
				return
			}
			if writeSize < 64 {
				time.Sleep(time.Millisecond)
			}
		}
		appAcli.(*net.TCPConn).CloseWrite()
	}()

	got, err := io.ReadAll(appBcli)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	// The reading side must also half-close, otherwise endpoint B's outgoing
	// direction never sees EOF and the session cannot finish.
	appBcli.(*net.TCPConn).CloseWrite()
	resA := <-ra
	resB := <-rb
	if resA.err != nil {
		t.Fatalf("endpoint A: %v", resA.err)
	}
	if resB.err != nil {
		t.Fatalf("endpoint B: %v", resB.err)
	}
	return got, resA.rep, resB.rep
}

func TestRoundTripRandom(t *testing.T) {
	data := make([]byte, 1<<20)
	rand.Read(data)
	cfg := Config{ChunkSize: 4096, CacheBytes: 16 << 20}
	got, repA, _ := transfer(t, data, cfg, cfg, 32<<10)
	if !bytes.Equal(got, data) {
		t.Fatalf("data mismatch: got %d bytes want %d", len(got), len(data))
	}
	if repA.CacheHits != 0 {
		t.Fatalf("random data should not hit cache, got %d hits", repA.CacheHits)
	}
}

func TestRepeatedDataHitsCache(t *testing.T) {
	block := make([]byte, 64<<10)
	rand.Read(block)
	data := bytes.Repeat(block, 10)
	cfg := Config{ChunkSize: 4096, CacheBytes: 16 << 20}
	got, repA, repB := transfer(t, data, cfg, cfg, 32<<10)
	if !bytes.Equal(got, data) {
		t.Fatal("data mismatch")
	}
	if repA.CacheHits < repA.Chunks*8/10 {
		t.Fatalf("expected most chunks to hit cache, hits=%d chunks=%d", repA.CacheHits, repA.Chunks)
	}
	if repB.NacksSent != 0 {
		t.Fatalf("matching caches should not NACK, got %d", repB.NacksSent)
	}
}

// The receiver cache is far smaller than the sender's, so most references miss.
// Every miss must be recovered via NACK and the data must still arrive intact.
func TestCacheMismatchRecoversWithNack(t *testing.T) {
	block := make([]byte, 64<<10)
	rand.Read(block)
	data := bytes.Repeat(block, 5)
	sendCfg := Config{ChunkSize: 4096, CacheBytes: 16 << 20}
	recvCfg := Config{ChunkSize: 4096, CacheBytes: 8 << 10} // holds two chunks
	got, repA, repB := transfer(t, data, sendCfg, recvCfg, 32<<10)
	if !bytes.Equal(got, data) {
		t.Fatal("data mismatch after NACK recovery")
	}
	if repB.NacksSent == 0 {
		t.Fatal("expected NACKs when receiver cache is too small")
	}
	if repA.Retransmits == 0 {
		t.Fatal("expected retransmissions answering NACKs")
	}
}

func TestSmallWritesAndFlush(t *testing.T) {
	data := make([]byte, 20000)
	rand.Read(data)
	cfg := Config{ChunkSize: 4096, CacheBytes: 1 << 20}
	got, _, _ := transfer(t, data, cfg, cfg, 7)
	if !bytes.Equal(got, data) {
		t.Fatal("data mismatch with small writes")
	}
}

func TestEmptyStream(t *testing.T) {
	cfg := Config{ChunkSize: 4096, CacheBytes: 1 << 20}
	got, repA, _ := transfer(t, nil, cfg, cfg, 1)
	if len(got) != 0 {
		t.Fatalf("expected empty stream, got %d bytes", len(got))
	}
	if repA.Chunks != 0 {
		t.Fatalf("expected no chunks, got %d", repA.Chunks)
	}
}

func TestBadChunkSizeRejected(t *testing.T) {
	a, _ := net.Pipe()
	if _, err := RunSession(a, a, Config{ChunkSize: 0, CacheBytes: 1}); err == nil {
		t.Fatal("expected error for zero chunk size")
	}
}

func TestCDCRoundTrip(t *testing.T) {
	data := make([]byte, 1<<20)
	rand.Read(data)
	cfg := Config{ChunkSize: 4096, Chunking: ChunkingCDC, CacheBytes: 16 << 20}
	// Tiny writes sleep 1ms each, so keep the payload small for them.
	for _, w := range []int{1, 7, 32 << 10} {
		n := 20 << 10
		if w > 64 {
			n = len(data)
		}
		got, _, _ := transfer(t, data[:n], cfg, cfg, w)
		if !bytes.Equal(got, data[:n]) {
			t.Fatalf("cdc data mismatch with write size %d", w)
		}
	}
}

// A 3-byte insertion at the front shifts every fixed-grid chunk, so fixed
// chunking finds almost no matches. CDC resynchronises after the insertion.
func TestCDCResyncsAfterInsertion(t *testing.T) {
	base := make([]byte, 512<<10)
	rand.Read(base)
	shifted := append([]byte("ABC"), base...)
	data := append(append([]byte(nil), base...), shifted...)

	hits := func(kind Chunking) uint64 {
		cfg := Config{ChunkSize: 4096, Chunking: kind, CacheBytes: 16 << 20}
		got, repA, _ := transfer(t, data, cfg, cfg, 32<<10)
		if !bytes.Equal(got, data) {
			t.Fatalf("%s: data mismatch", kind)
		}
		return repA.CacheHits
	}
	fixed := hits(ChunkingFixed)
	cdc := hits(ChunkingCDC)
	t.Logf("hits: fixed=%d cdc=%d", fixed, cdc)
	if cdc <= fixed*2 {
		t.Fatalf("expected CDC to resync: fixed=%d cdc=%d", fixed, cdc)
	}
}

func TestCDCRejectsNonPowerOfTwo(t *testing.T) {
	a, _ := net.Pipe()
	if _, err := RunSession(a, a, Config{ChunkSize: 3000, Chunking: ChunkingCDC, CacheBytes: 1}); err == nil {
		t.Fatal("expected error for non power-of-two CDC average")
	}
}
