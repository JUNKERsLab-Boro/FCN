package v4

import (
	"io"
	"testing"
)

// BenchmarkTunnelMCStream echoes a Minecraft-like stream (small compressible
// packets among big ones, some repeated): grouped literals and references,
// the path changed by F4R7 (group literals are copied before queueing).
func BenchmarkTunnelMCStream(b *testing.B) {
	dial, _ := echoServer(b)
	h := newHarness(b, defaultOpts(dial))
	bigs := [][]byte{mcPacket(append([]byte{0x27}, randData(11, 8000)...)), mcPacket(append([]byte{0x27}, randData(12, 6000)...)), mcPacket(append([]byte{0x27}, randData(13, 12000)...))}
	data := mcStream(5, 20000, bigs)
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
