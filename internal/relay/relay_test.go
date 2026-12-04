package relay

import (
	"bytes"
	"crypto/rand"
	"io"
	"net"
	"testing"

	"fcn/internal/fcn"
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
