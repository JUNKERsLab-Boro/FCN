package relay

// F4R7 reproduction and regression tests (origin dispatcher).

import (
	"io"
	"net"
	"testing"
	"time"

	"fcn/internal/v4"
)

// 3. A peer that sent the v2 magic and then nothing more was held forever:
// the read deadline was cleared before the rest of the v2 handshake.
func TestV2HandshakeStallTimesOut(t *testing.T) {
	echo := startEcho(t)
	oln := listenLocal(t)
	go (&Origin{TargetAddr: echo, CacheBytes: 8 << 20, HandshakeTimeout: 500 * time.Millisecond}).Serve(oln)
	c, err := net.Dial("tcp", oln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.Write([]byte(handshakeMagic)) // magic only, then silence
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	start := time.Now()
	_, err = c.Read(make([]byte, 1))
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("origin still holds a v2 connection that stalled after its magic")
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("origin dropped the stalled connection only after %v", d)
	}
}

// 12. Connections that never finish a handshake are limited; a legitimate
// v4 gateway still gets through once they time out.
func TestOriginLimitsPendingHandshakes(t *testing.T) {
	echo := startEcho(t)
	oln := listenLocal(t)
	go (&Origin{TargetAddr: echo, CacheBytes: 8 << 20, MaxPending: 8, HandshakeTimeout: time.Second}).Serve(oln)
	var silent []net.Conn
	for i := 0; i < 20; i++ {
		c, err := net.Dial("tcp", oln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		silent = append(silent, c)
	}
	// The connections beyond the limit are closed at once.
	closedNow := 0
	for _, c := range silent {
		c.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		if _, err := c.Read(make([]byte, 1)); err == io.EOF {
			closedNow++
		}
	}
	if closedNow < 12 {
		t.Fatalf("%d of 20 silent connections closed at once, want at least 12 (limit 8)", closedNow)
	}
	// After the pending ones time out, a gateway connects normally.
	time.Sleep(1500 * time.Millisecond)
	want := v4.WantFromConfig(8<<20, 0, 0)
	tun, err := v4.DialTunnel(oln.Addr().String(), v4.Config{}, want, nil)
	if err != nil {
		t.Fatalf("gateway refused after the silent connections expired: %v", err)
	}
	tun.Close()
}
