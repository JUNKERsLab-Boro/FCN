package relay

import (
	"bytes"
	"crypto/rand"
	"io"
	"net"
	"testing"
	"time"

	"fcn/internal/fcn"
	"fcn/internal/v3"
	"fcn/internal/v4"
)

// startEcho starts a TCP server that echoes everything it receives.
func startEcho(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				io.Copy(c, c)
				c.(*net.TCPConn).CloseWrite()
			}(c)
		}
	}()
	return ln.Addr().String()
}

func listenLocal(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	return ln
}

func roundTrip(t *testing.T, mode byte) {
	echo := startEcho(t)
	originLn := listenLocal(t)
	gwLn := listenLocal(t)

	reports := make(chan Report, 4)
	origin := &Origin{TargetAddr: echo, CacheBytes: 16 << 20, OnReport: func(r Report) { reports <- r }}
	go origin.Serve(originLn)
	gw := &Gateway{
		OriginAddr: originLn.Addr().String(),
		Mode:       mode,
		FCN:        fcn.Config{ChunkSize: 4096, CacheBytes: 16 << 20},
		OnReport:   func(r Report) { reports <- r },
	}
	go gw.Serve(gwLn)

	block := make([]byte, 128<<10)
	rand.Read(block)
	data := bytes.Repeat(block, 3)

	conn, err := net.Dial("tcp", gwLn.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	go func() {
		conn.Write(data)
		conn.(*net.TCPConn).CloseWrite()
	}()
	got, err := io.ReadAll(conn)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("echo mismatch in %s mode: got %d bytes, want %d", ModeName(mode), len(got), len(data))
	}
	for i := 0; i < 2; i++ {
		r := <-reports
		if r.Err != nil {
			t.Fatalf("%s session error: %v", r.Side, r.Err)
		}
	}
}

func TestRelayRawRoundTrip(t *testing.T) { roundTrip(t, ModeRaw) }
func TestRelayFCNRoundTrip(t *testing.T) { roundTrip(t, ModeFCN) }

func TestBadHandshakeRejected(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	bad := make([]byte, handshakeLen)
	copy(bad, "XXXX")
	go a.Write(bad)
	if _, _, err := readHandshake(b); err == nil {
		t.Fatal("expected bad magic to be rejected")
	}
}

// The origin serves v3 tunnels on the same port as v2.
func TestOriginServesV3(t *testing.T) {
	echo := startEcho(t)
	oln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer oln.Close()
	go (&Origin{TargetAddr: echo, CacheBytes: 8 << 20}).Serve(oln)

	gln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer gln.Close()
	gw := &v3.Gateway{OriginAddr: oln.Addr().String(), Want: v3.WantFromConfig(8<<20, 0, 0)}
	defer gw.Close()
	go gw.Serve(gln)

	c, err := net.Dial("tcp", gln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	msg := bytes.Repeat([]byte("v3 through relay origin "), 1000)
	go func() {
		c.Write(msg)
		c.(*net.TCPConn).CloseWrite()
	}()
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	got, err := io.ReadAll(c)
	if err != nil || !bytes.Equal(got, msg) {
		t.Fatalf("echo mismatch: %d bytes, %v", len(got), err)
	}
}

// With v2 disabled, a v2 gateway is turned away.
func TestOriginDisableV2(t *testing.T) {
	echo := startEcho(t)
	oln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer oln.Close()
	go (&Origin{TargetAddr: echo, CacheBytes: 8 << 20, DisableV2: true}).Serve(oln)
	tun, err := net.Dial("tcp", oln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer tun.Close()
	writeHandshake(tun, ModeRaw, fcn.Config{ChunkSize: 1024})
	tun.Write([]byte("hello"))
	tun.SetReadDeadline(time.Now().Add(5 * time.Second))
	if n, _ := tun.Read(make([]byte, 16)); n != 0 {
		t.Fatal("v2 tunnel was served with v2 disabled")
	}
}

// One origin serves v4 and v3 gateways side by side on the same port.
func TestOriginServesV4AndV3(t *testing.T) {
	echo := startEcho(t)
	oln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer oln.Close()
	go (&Origin{TargetAddr: echo, CacheBytes: 8 << 20}).Serve(oln)

	g4ln, _ := net.Listen("tcp", "127.0.0.1:0")
	defer g4ln.Close()
	g4 := &v4.Gateway{OriginAddr: oln.Addr().String(), Want: v4.WantFromConfig(8<<20, 0, 0),
		Config: v4.Config{CompressLevel: v4.DefaultCompress}}
	defer g4.Close()
	go g4.Serve(g4ln)
	g3ln, _ := net.Listen("tcp", "127.0.0.1:0")
	defer g3ln.Close()
	g3 := &v3.Gateway{OriginAddr: oln.Addr().String(), Want: v3.WantFromConfig(8<<20, 0, 0)}
	defer g3.Close()
	go g3.Serve(g3ln)

	for _, addr := range []string{g4ln.Addr().String(), g3ln.Addr().String()} {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		msg := bytes.Repeat([]byte("through relay origin "), 2000)
		go func() {
			c.Write(msg)
			c.(*net.TCPConn).CloseWrite()
		}()
		c.SetReadDeadline(time.Now().Add(10 * time.Second))
		got, err := io.ReadAll(c)
		c.Close()
		if err != nil || !bytes.Equal(got, msg) {
			t.Fatalf("%s: echo mismatch: %d bytes, %v", addr, len(got), err)
		}
	}
	if tun := g4.Current(); tun == nil {
		t.Fatal("v4 gateway has no tunnel")
	}
}

// With v3 disabled, a v3 gateway is turned away and v4 still works.
func TestOriginDisableV3(t *testing.T) {
	echo := startEcho(t)
	oln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer oln.Close()
	go (&Origin{TargetAddr: echo, CacheBytes: 8 << 20, DisableV3: true}).Serve(oln)
	_, err = v3.DialTunnel(oln.Addr().String(), v3.Config{}, v3.WantFromConfig(8<<20, 0, 0), nil)
	if err == nil {
		t.Fatal("v3 tunnel accepted with v3 disabled")
	}
	t4, err := v4.DialTunnel(oln.Addr().String(), v4.Config{}, v4.WantFromConfig(8<<20, 0, 0), nil)
	if err != nil {
		t.Fatalf("v4 refused: %v", err)
	}
	t4.Close()
}
