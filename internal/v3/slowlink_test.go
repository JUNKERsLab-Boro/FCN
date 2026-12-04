package v3

import (
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// throttled limits writes to rate bytes per second, like a slow uplink whose
// sender blocks once the link is busy.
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

// slowLinkRTT runs a bulk download and an interactive echo stream over a
// tunnel whose origin->gateway direction is limited to 125 KB/s (1 Mbps),
// and returns the interactive round-trip times.
func slowLinkRTT(t *testing.T, batch int) []time.Duration {
	ln := listen(t)
	defer ln.Close()
	bulk := randData(21, 3<<20) // random: no cache hits, no compression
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
				if cmd[0] == 'B' {
					c.Write(bulk)
					return
				}
				io.Copy(c, c)
			}()
		}
	}()
	addr := ln.Addr().String()
	o := defaultOpts(func() (net.Conn, error) { return net.Dial("tcp", addr) })
	o.orCfg.BatchBytes = batch
	o.wrapOrigin = func(c net.Conn) net.Conn { return &throttled{Conn: c, rate: 125000} }
	h := newHarness(t, o)

	dl := h.dial()
	defer dl.Close()
	dl.Write([]byte("B"))
	go io.Copy(io.Discard, dl)
	time.Sleep(500 * time.Millisecond) // let the bulk transfer fill the link

	c := h.dial()
	defer c.Close()
	c.Write([]byte("E"))
	msg := make([]byte, 30)
	buf := make([]byte, 30)
	var rtt []time.Duration
	for i := 0; i < 15; i++ {
		msg[0] = byte(i)
		start := time.Now()
		c.Write(msg)
		c.SetReadDeadline(time.Now().Add(20 * time.Second))
		if _, err := io.ReadFull(c, buf); err != nil {
			t.Fatalf("interactive stream: %v", err)
		}
		rtt = append(rtt, time.Since(start))
		time.Sleep(100 * time.Millisecond)
	}
	return rtt
}

// On a 1 Mbps link busy with a bulk download, interactive round trips are
// bounded by the writer's batch, not by the bulk transfer's size.
func TestSlowLinkInteractiveLatency(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	for _, batch := range []int{32 << 10, 8 << 10, 4 << 10} {
		rtt := slowLinkRTT(t, batch)
		med := median(rtt)
		var worst time.Duration
		for _, d := range rtt {
			worst = max(worst, d)
		}
		t.Logf("batch %2d KiB: interactive RTT during 1 Mbps bulk download: median %v, worst %v", batch>>10, med.Round(time.Millisecond), worst.Round(time.Millisecond))
		if med > 2*time.Second {
			t.Fatalf("batch %d: median RTT %v; interactive traffic is stuck behind bulk", batch, med)
		}
	}
}

func TestNotSentLowatApplied(t *testing.T) {
	if tcpNotSentLowat == 0 {
		t.Skip("TCP_NOTSENT_LOWAT not supported on this OS")
	}
	ln := listen(t)
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err == nil {
			defer c.Close()
			io.Copy(io.Discard, c)
		}
	}()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	tuneTunnel(c)
	v, err := notSentLowatOf(c)
	if err != nil || v != notSentLowat {
		t.Fatalf("TCP_NOTSENT_LOWAT = %d, %v; want %d", v, err, notSentLowat)
	}
}
