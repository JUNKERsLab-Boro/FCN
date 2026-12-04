package fcn

import (
	"bufio"
	"bytes"
	"io"
	"math/rand"
	"net"
	"testing"

	"fcn/internal/cache"
	"fcn/internal/chunk"
)

// pairB returns a connected loopback TCP pair for benchmarks.
func pairB(b *testing.B) (net.Conn, net.Conn) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer ln.Close()
	ch := make(chan net.Conn, 1)
	go func() { c, _ := ln.Accept(); ch <- c }()
	c1, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		b.Fatal(err)
	}
	c2 := <-ch
	return c1, c2
}

func benchData(n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(1)).Read(b)
	return b
}

func BenchmarkSHA256_16K(b *testing.B) {
	data := benchData(16 << 10)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = chunk.Sum(data)
	}
}

func BenchmarkCDCCut_1MiB_Avg2K(b *testing.B) {
	benchCDC(b, 2048)
}

func BenchmarkCDCCut_1MiB_Avg16K(b *testing.B) {
	benchCDC(b, 16<<10)
}

func benchCDC(b *testing.B, avg int) {
	data := benchData(1 << 20)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		ck := newChunker(ChunkingCDC, avg)
		buf := data
		for {
			n := ck.cut(buf)
			if n < 0 {
				break
			}
			buf = buf[n:]
			ck.reset()
		}
	}
}

func BenchmarkCacheGetPut(b *testing.B) {
	c := cache.New(64 << 20)
	keys := make([]chunk.Hash, 4096)
	vals := make([][]byte, len(keys))
	for i := range keys {
		vals[i] = benchData(2048)
		keys[i] = chunk.Sum(vals[i])
		c.Put(keys[i], vals[i])
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		j := i & (len(keys) - 1)
		if _, ok := c.Get(keys[j]); !ok {
			c.Put(keys[j], vals[j])
		}
	}
}

func BenchmarkFrameEncodeDecode_Raw100(b *testing.B) {
	benchFrame(b, frame{typ: typeRaw, seq: 300, payload: benchData(100)})
}

func BenchmarkFrameEncodeDecode_Data16K(b *testing.B) {
	p := benchData(16 << 10)
	benchFrame(b, frame{typ: typeData, seq: 300, hash: chunk.Sum(p), payload: p})
}

func benchFrame(b *testing.B, f frame) {
	var buf bytes.Buffer
	w := bufio.NewWriterSize(&buf, 64<<10)
	b.SetBytes(int64(len(f.payload)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		buf.Reset()
		if err := writeFrame(w, f); err != nil {
			b.Fatal(err)
		}
		if err := w.Flush(); err != nil {
			b.Fatal(err)
		}
		if _, err := readFrame(bufio.NewReader(&buf)); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkSessionBulk runs one full session over loopback TCP, sending
// 1 MiB repeated 20 times (the same shape as fcnctl bench).
func BenchmarkSessionBulk_CDC2K(b *testing.B) {
	benchSession(b, Config{ChunkSize: 2048, Chunking: ChunkingCDC, CacheBytes: 64 << 20},
		bytes.Repeat(benchData(1<<20), 20), 32<<10)
}

// BenchmarkSessionSmall sends 100-byte messages one at a time, the
// interactive pattern that matters for Minecraft.
func BenchmarkSessionSmall(b *testing.B) {
	// 2000 messages per session: one session is one op, which keeps the
	// number of TCP connections (and TIME_WAIT sockets) bounded.
	msgs := make([]byte, 0, 100*2000)
	for i := 0; i < 2000; i++ {
		msgs = append(msgs, benchData(100)...)
	}
	benchSession(b, Config{ChunkSize: 16 << 10, Chunking: ChunkingFixed, CacheBytes: 16 << 20}, msgs, 100)
}

func benchSession(b *testing.B, cfg Config, data []byte, writeSize int) {
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		runOneTransfer(b, data, cfg, writeSize)
	}
}

func runOneTransfer(b *testing.B, data []byte, cfg Config, writeSize int) {
	appAsrv, appAcli := pairB(b)
	appBsrv, appBcli := pairB(b)
	tunA, tunB := pairB(b)
	defer func() {
		for _, c := range []net.Conn{appAsrv, appAcli, appBsrv, appBcli, tunA, tunB} {
			c.Close()
		}
	}()
	go RunSession(appAsrv, tunA, cfg)
	go RunSession(appBsrv, tunB, cfg)
	go func() {
		for off := 0; off < len(data); off += writeSize {
			end := min(off+writeSize, len(data))
			appAcli.Write(data[off:end])
		}
		appAcli.(interface{ CloseWrite() error }).CloseWrite()
	}()
	got, err := io.ReadAll(appBcli)
	if err != nil {
		b.Fatal(err)
	}
	appBcli.(interface{ CloseWrite() error }).CloseWrite()
	if !bytes.Equal(got, data) {
		b.Fatal("mismatch")
	}
}
