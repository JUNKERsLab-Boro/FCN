package v4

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

// DialTunnel connects to an origin and runs the v4 handshake (gateway side).
func DialTunnel(addr string, cfg Config, want Params, authKey []byte) (*Tunnel, error) {
	cfg.setDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	conn, err := net.DialTimeout("tcp", addr, cfg.DialTimeout)
	if err != nil {
		return nil, err
	}
	tuneTunnel(conn)
	br := bufio.NewReaderSize(conn, 64<<10)
	bw := bufio.NewWriterSize(conn, 4<<10)
	var kept *cacheState
	if cfg.Cache != nil {
		kept = cfg.Cache.take()
	}
	p, st, epoch, err := clientHandshake(conn, br, bw, want, authKey, kept)
	if err != nil {
		conn.Close()
		if kept != nil {
			cfg.Cache.putBack(kept) // not used: keep it for the next attempt
		}
		return nil, err
	}
	t, err := newTunnel(roleGateway, conn, br, bw, cfg, p, st, epoch)
	if err != nil {
		conn.Close()
		if kept != nil {
			cfg.Cache.putBack(kept)
		}
		return nil, err
	}
	t.start()
	return t, nil
}

// AcceptTunnel runs the v4 handshake on conn (origin side) after the caller
// has consumed the 4-byte magic from br, then serves the tunnel until it
// ends. dial connects to the target for each new stream.
func AcceptTunnel(conn net.Conn, br *bufio.Reader, cfg Config, limits Params, authKey []byte, dial func() (net.Conn, error)) (*Tunnel, error) {
	cfg.setDefaults()
	if err := cfg.Validate(); err != nil {
		conn.Close()
		return nil, err
	}
	tuneTunnel(conn)
	bw := bufio.NewWriterSize(conn, 4<<10)
	p, st, epoch, err := serverHandshake(conn, br, bw, limits, authKey, cfg.Cache)
	if err != nil {
		conn.Close()
		return nil, err
	}
	t, err := newTunnel(roleOrigin, conn, br, bw, cfg, p, st, epoch)
	if err != nil {
		conn.Close()
		return nil, err
	}
	if cfg.Cache != nil {
		cfg.Cache.register(t)
	}
	t.dial = dial
	t.start()
	return t, nil
}

// Gateway accepts client connections and carries them over one shared
// tunnel to the origin, re-dialing the tunnel when it fails.
type Gateway struct {
	OriginAddr string
	Config     Config
	Want       Params
	AuthKey    []byte
	Logger     *slog.Logger

	// NoResume disables keeping the caches across tunnels.
	NoResume bool

	mu       sync.Mutex
	cur      *Tunnel
	lastFail time.Time
	lastErr  error
	dialing  chan struct{} // closed when the dial in progress ends; nil if none
	closed   bool
	store    CacheStore
}

// retryDelay limits how often a failing origin is re-dialed.
const retryDelay = time.Second

var errGatewayClosed = errors.New("fcn4: gateway closed")

// Tunnel returns the live tunnel, dialing a new one if needed. The dial and
// handshake run without the gateway lock: callers that arrive meanwhile wait
// for that one dial (and share its result), while Current and Close never
// wait for a slow or unreachable origin.
func (g *Gateway) Tunnel() (*Tunnel, error) {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil, errGatewayClosed
	}
	if g.cur != nil && !g.cur.isClosed() {
		t := g.cur
		g.mu.Unlock()
		return t, nil
	}
	if ch := g.dialing; ch != nil {
		g.mu.Unlock()
		<-ch
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.cur != nil && !g.cur.isClosed() {
			return g.cur, nil
		}
		if g.closed {
			return nil, errGatewayClosed
		}
		return nil, fmt.Errorf("fcn4: origin unavailable: %w", g.lastErr)
	}
	old := g.cur
	g.cur = nil
	if time.Since(g.lastFail) < retryDelay {
		g.mu.Unlock()
		return nil, errors.New("fcn4: origin unavailable (retrying)")
	}
	ch := make(chan struct{})
	g.dialing = ch
	g.mu.Unlock()

	if old != nil {
		g.logf(slog.LevelWarn, "fcn4 tunnel lost, re-dialing", "err", old.Err())
		// Wait (briefly) for the old tunnel to hand over its caches.
		select {
		case <-old.retained:
		case <-time.After(replaceWait):
		}
	}
	cfg := g.Config
	cfg.Logger = g.Logger
	if !g.NoResume && cfg.Cache == nil {
		cfg.Cache = &g.store
	}
	t, err := DialTunnel(g.OriginAddr, cfg, g.Want, g.AuthKey)

	g.mu.Lock()
	defer g.mu.Unlock()
	g.dialing = nil
	defer close(ch)
	if err != nil {
		g.lastFail, g.lastErr = time.Now(), err
		return nil, err
	}
	if g.closed {
		go t.Close() // dialed while the gateway was closing
		return nil, errGatewayClosed
	}
	p := t.Params()
	g.logf(slog.LevelInfo, "fcn4 tunnel up", "origin", g.OriginAddr, "cache_up", p.CacheUp,
		"cache_down", p.CacheDown, "max_streams", p.MaxStreams, "cache_resumed", t.Resumed())
	g.cur = t
	return t, nil
}

// Current returns the live tunnel, or nil. Unlike Tunnel it never dials.
func (g *Gateway) Current() *Tunnel {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cur != nil && !g.cur.isClosed() {
		return g.cur
	}
	return nil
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
		g.logf(slog.LevelWarn, "fcn4 client refused", "client", c.RemoteAddr().String(), "err", err)
		c.Close()
		return
	}
	if err := t.OpenStream(c); err != nil {
		g.logf(slog.LevelWarn, "fcn4 client refused", "client", c.RemoteAddr().String(), "err", err)
		c.Close()
	}
}

// Close stops the current tunnel; the gateway dials no new one. A dial in
// progress is closed when it completes.
func (g *Gateway) Close() {
	g.mu.Lock()
	g.closed = true
	t := g.cur
	g.mu.Unlock()
	if t != nil {
		t.Close()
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
	return fmt.Sprintf("streams=%d app_in=%d app_out=%d wire_out=%d wire_in=%d lit_raw=%d lit_grouped=%d groups=%d->%d refs=%d(%dB) frames=%d writes=%d",
		s.Streams, s.AppIn, s.AppOut, s.WireOut, s.WireIn, s.LitRaw, s.LitGrouped, s.ZRaw, s.ZWire, s.RefChunks, s.RefBytes, s.Frames, s.Writes)
}
