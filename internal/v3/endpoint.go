package v3

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"
)

// DialTunnel connects to an origin and runs the v3 handshake (gateway side).
func DialTunnel(addr string, cfg Config, want Params, authKey []byte) (*Tunnel, error) {
	cfg.setDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	conn, err := net.DialTimeout("tcp", addr, cfg.DialTimeout)
	if err != nil {
		return nil, err
	}
	setKeepAlive(conn)
	br := bufio.NewReaderSize(conn, 64<<10)
	bw := bufio.NewWriterSize(conn, 4<<10)
	p, err := clientHandshake(conn, br, bw, want, authKey)
	if err != nil {
		conn.Close()
		return nil, err
	}
	t, err := newTunnel(roleGateway, conn, br, bw, cfg, p)
	if err != nil {
		conn.Close()
		return nil, err
	}
	t.start()
	return t, nil
}

// AcceptTunnel runs the v3 handshake on conn (origin side) after the caller
// has consumed the 4-byte magic from br, then serves the tunnel until it
// ends. dial connects to the target for each new stream.
func AcceptTunnel(conn net.Conn, br *bufio.Reader, cfg Config, limits Params, authKey []byte, dial func() (net.Conn, error)) (*Tunnel, error) {
	cfg.setDefaults()
	if err := cfg.Validate(); err != nil {
		conn.Close()
		return nil, err
	}
	setKeepAlive(conn)
	bw := bufio.NewWriterSize(conn, 4<<10)
	p, err := serverHandshake(conn, br, bw, limits, authKey)
	if err != nil {
		conn.Close()
		return nil, err
	}
	t, err := newTunnel(roleOrigin, conn, br, bw, cfg, p)
	if err != nil {
		conn.Close()
		return nil, err
	}
	t.dial = dial
	t.start()
	return t, nil
}

func setKeepAlive(c net.Conn) {
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetKeepAlive(true)
		tc.SetKeepAlivePeriod(30 * time.Second)
		tc.SetNoDelay(true)
	}
}

// Gateway accepts client connections and carries them over one shared
// tunnel to the origin, re-dialing the tunnel when it fails.
type Gateway struct {
	OriginAddr string
	Config     Config
	Want       Params
	AuthKey    []byte
	Logger     *slog.Logger

	mu       sync.Mutex
	cur      *Tunnel
	lastFail time.Time
}

// retryDelay limits how often a failing origin is re-dialed.
const retryDelay = time.Second

// Tunnel returns the live tunnel, dialing a new one if needed.
func (g *Gateway) Tunnel() (*Tunnel, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cur != nil && !g.cur.isClosed() {
		return g.cur, nil
	}
	if g.cur != nil {
		g.logf(slog.LevelWarn, "fcn3 tunnel lost, re-dialing", "err", g.cur.Err())
		g.cur = nil
	}
	if time.Since(g.lastFail) < retryDelay {
		return nil, errors.New("fcn3: origin unavailable (retrying)")
	}
	cfg := g.Config
	cfg.Logger = g.Logger
	t, err := DialTunnel(g.OriginAddr, cfg, g.Want, g.AuthKey)
	if err != nil {
		g.lastFail = time.Now()
		return nil, err
	}
	p := t.Params()
	g.logf(slog.LevelInfo, "fcn3 tunnel up", "origin", g.OriginAddr, "cache_up", p.CacheUp,
		"cache_down", p.CacheDown, "max_streams", p.MaxStreams)
	g.cur = t
	return t, nil
}

// Serve accepts clients on ln until it is closed.
func (g *Gateway) Serve(ln net.Listener) error {
	for {
		c, err := ln.Accept()
		if err != nil {
			return err
		}
		go g.handle(c)
	}
}

func (g *Gateway) handle(c net.Conn) {
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	t, err := g.Tunnel()
	if err != nil {
		g.logf(slog.LevelWarn, "fcn3 client refused", "client", c.RemoteAddr().String(), "err", err)
		c.Close()
		return
	}
	if err := t.OpenStream(c); err != nil {
		g.logf(slog.LevelWarn, "fcn3 client refused", "client", c.RemoteAddr().String(), "err", err)
		c.Close()
	}
}

// Close stops the current tunnel.
func (g *Gateway) Close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cur != nil {
		g.cur.Close()
	}
}

func (g *Gateway) logf(level slog.Level, msg string, args ...any) {
	if g.Logger != nil {
		g.Logger.Log(context.Background(), level, msg, args...)
	}
}

// prefixConn replays bytes already buffered by a bufio.Reader, so a
// connection whose magic was peeked can be handed to another protocol.
type prefixConn struct {
	net.Conn
	r io.Reader
}

func (p *prefixConn) Read(b []byte) (int, error) { return p.r.Read(b) }

func (p *prefixConn) CloseWrite() error {
	if cw, ok := p.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

// Replay returns conn with the bytes buffered in br put back in front.
func Replay(conn net.Conn, br *bufio.Reader) net.Conn {
	return &prefixConn{Conn: conn, r: br}
}

// LimitsFromConfig builds origin limits.
func LimitsFromConfig(cacheBytes int64, window, maxStreams int) Params {
	if window == 0 {
		window = DefaultWindow
	}
	if maxStreams == 0 {
		maxStreams = DefaultMaxStreams
	}
	return Params{CacheUp: cacheBytes, CacheDown: cacheBytes, OriginWindow: window, MaxStreams: maxStreams}
}

// WantFromConfig builds the gateway's proposal.
func WantFromConfig(cacheBytes int64, window, maxStreams int) Params {
	if window == 0 {
		window = DefaultWindow
	}
	if maxStreams == 0 {
		maxStreams = DefaultMaxStreams
	}
	return Params{CacheUp: cacheBytes, CacheDown: cacheBytes, GatewayWindow: window, MaxStreams: maxStreams}
}

// Describe summarizes stats for logs.
func (s Stats) Describe() string {
	return fmt.Sprintf("streams=%d app_in=%d app_out=%d wire_out=%d wire_in=%d lit=%d litz=%d->%d refs=%d(%dB) frames=%d",
		s.Streams, s.AppIn, s.AppOut, s.WireOut, s.WireIn, s.LitRaw, s.LitZRaw, s.LitZWire, s.RefChunks, s.RefBytes, s.Frames)
}
