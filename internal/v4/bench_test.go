package v4

import (
	"bytes"
	"io"
	"testing"
	"time"
)

// BenchmarkTunnelBulk sends 1 MiB repeated 20 times through one stream to an
// echo server (both directions cross the tunnel).
func BenchmarkTunnelBulk(b *testing.B) {
	dial, _ := echoServer(b)
	h := newHarness(b, defaultOpts(dial))
	data := bytes.Repeat(randData(1, 1<<20), 20)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := h.dial()
		go func() {
			c.Write(data)
			closeWrite(c)
		}()
		got, err := io.ReadAll(c)
		if err != nil || len(got) != len(data) {
			b.Fatalf("echo: %d bytes, %v", len(got), err)
		}
		c.Close()
	}
}

// BenchmarkTunnelSmall measures one 40-byte echo round trip.
func BenchmarkTunnelSmall(b *testing.B) {
	dial, _ := echoServer(b)
	h := newHarness(b, defaultOpts(dial))
	c := h.dial()
	defer c.Close()
	msg := randData(2, 40)
	buf := make([]byte, len(msg))
	c.SetDeadline(time.Now().Add(time.Hour))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg[0] = byte(i)
		c.Write(msg)
		if _, err := io.ReadFull(c, buf); err != nil {
			b.Fatal(err)
		}
	}
}
