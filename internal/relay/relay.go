// Package relay runs the legacy (v2) gateway and the origin (home side) of a
// tunnel. In v2 each accepted client connection gets its own tunnel
// connection carrying raw bytes or FCN v2 frames. The origin also accepts
// FCN v3 and v4 tunnels (packages v3, v4) on the same port and tells them apart by the
// first four bytes.
package relay

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"fcn/internal/fcn"
	"fcn/internal/v3"
	"fcn/internal/v4"
)

const (
	handshakeMagic = "FCN2"
	handshakeLen   = len(handshakeMagic) + 1 + 4 + 1

	ModeRaw byte = 0
	ModeFCN byte = 1
)

// ParseMode converts "raw" or "fcn" to its handshake value.
func ParseMode(s string) (byte, error) {
	switch s {
	case "raw":
		return ModeRaw, nil
	case "fcn":
		return ModeFCN, nil
	}
	return 0, fmt.Errorf("unknown mode %q (want raw or fcn)", s)
}

// ModeName returns the config name of a handshake mode value.
func ModeName(m byte) string {
	if m == ModeFCN {
		return "fcn"
	}
	return "raw"
}

// countConn counts the bytes written to the tunnel, which is the traffic that
// crosses the VPN link.
type countConn struct {
	net.Conn
	written atomic.Uint64
}

func (c *countConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.written.Add(uint64(n))
	return n, err
}

func (c *countConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

// Report is emitted once per finished session on each side.
type Report struct {
	Side          string        // "gateway" or "origin"
	Mode          string        // "raw" or "fcn"
	Session       fcn.Report    // FCN counters (zero in raw mode, except PayloadSent)
	TunnelWritten uint64        // bytes this side wrote to the tunnel, including framing
	Duration      time.Duration // session lifetime
	Err           error
}

// handshake layout: "FCN2" | mode | chunk size (u32) | chunking
func writeHandshake(w io.Writer, mode byte, cfg fcn.Config) error {
	var b [handshakeLen]byte
	copy(b[:], handshakeMagic)
	b[4] = mode
	binary.BigEndian.PutUint32(b[5:], uint32(cfg.ChunkSize))
	b[9] = byte(cfg.Chunking)
	_, err := w.Write(b[:])
	return err
}

func readHandshake(r io.Reader) (mode byte, cfg fcn.Config, err error) {
	var b [handshakeLen]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return 0, cfg, err
	}
	if string(b[:4]) != handshakeMagic {
		return 0, cfg, errors.New("relay: bad handshake magic")
	}
	mode = b[4]
	if mode != ModeRaw && mode != ModeFCN {
		return 0, cfg, fmt.Errorf("relay: unknown mode %d", mode)
	}
	cfg.ChunkSize = int(binary.BigEndian.Uint32(b[5:]))
	cfg.Chunking = fcn.Chunking(b[9])
	if cfg.Chunking != fcn.ChunkingFixed && cfg.Chunking != fcn.ChunkingCDC {
		return 0, cfg, fmt.Errorf("relay: unknown chunking %d", cfg.Chunking)
	}
	if mode == ModeFCN && (cfg.ChunkSize <= 0 || cfg.ChunkSize > fcn.MaxPayload) {
		return 0, cfg, fmt.Errorf("relay: chunk size %d out of range", cfg.ChunkSize)
	}
	return mode, cfg, nil
}

// runRaw copies bytes in both directions without any framing.
func runRaw(app net.Conn, tun net.Conn) (fcn.Report, error) {
	var (
		wg     sync.WaitGroup
		sent   int64
		recv   int64
		e1, e2 error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		sent, e1 = io.Copy(tun, app)
		closeWrite(tun)
	}()
	go func() {
		defer wg.Done()
		recv, e2 = io.Copy(app, tun)
		closeWrite(app)
	}()
	wg.Wait()
	return fcn.Report{PayloadSent: uint64(sent), PayloadRecv: uint64(recv)}, errors.Join(e1, e2)
}

func closeWrite(c net.Conn) {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		cw.CloseWrite()
	}
}

func runSession(app net.Conn, tun *countConn, mode byte, cfg fcn.Config) (fcn.Report, error) {
	if mode == ModeFCN {
		return fcn.RunSession(app, tun, cfg)
	}
	return runRaw(app, tun)
}

// Gateway accepts client connections and forwards each one to the origin.
type Gateway struct {
	OriginAddr string
	Mode       byte
	FCN        fcn.Config
	Logger     *slog.Logger
	OnReport   func(Report)
}

// Serve accepts connections on ln until it is closed.
func (g *Gateway) Serve(ln net.Listener) error {
	for {
		c, err := ln.Accept()
		if err != nil {
			return err
		}
		go g.handle(c)
	}
}

func (g *Gateway) handle(app net.Conn) {
	defer app.Close()
	raw, err := net.DialTimeout("tcp", g.OriginAddr, 10*time.Second)
	if err != nil {
		g.log("dial origin failed", "err", err)
		return
	}
	tun := &countConn{Conn: raw}
	defer tun.Close()
	if err := writeHandshake(tun, g.Mode, g.FCN); err != nil {
		g.log("handshake failed", "err", err)
		return
	}
	start := time.Now()
	rep, err := runSession(app, tun, g.Mode, g.FCN)
	g.emit(Report{
		Side: "gateway", Mode: ModeName(g.Mode), Session: rep,
		TunnelWritten: tun.written.Load(), Duration: time.Since(start), Err: err,
	})
}

func (g *Gateway) emit(r Report) {
	if g.Logger != nil {
		g.Logger.Info("session", "side", r.Side, "mode", r.Mode, "payload_sent", r.Session.PayloadSent,
			"tunnel_written", r.TunnelWritten, "chunks", r.Session.Chunks, "hits", r.Session.CacheHits,
			"misses", r.Session.CacheMisses, "nacks", r.Session.NacksSent, "duration", r.Duration, "err", r.Err)
	}
	if g.OnReport != nil {
		g.OnReport(r)
	}
}

func (g *Gateway) log(msg string, args ...any) {
	if g.Logger != nil {
		g.Logger.Warn(msg, args...)
	}
}

// Origin accepts tunnel connections from the gateway and dials the target.
// It serves v2 (one tunnel connection per client) and v3 (one multiplexed
// tunnel) on the same listener.
type Origin struct {
	TargetAddr string
	CacheBytes int64
	Logger     *slog.Logger
	OnReport   func(Report)

	V3         v3.Config // v3 sender settings of this end
	V3Limits   v3.Params // v3 maxima; zero means defaults from CacheBytes
	AuthKey    []byte    // v3 and v4: required gateway key, empty = no authentication
	DisableV2  bool      // reject legacy v2 tunnels
	DisableV3  bool      // reject v3 tunnels
	OnV3Tunnel func(*v3.Tunnel)

	V4         v4.Config // v4 sender settings of this end
	V4Limits   v4.Params // v4 maxima; zero means defaults from CacheBytes
	V4NoResume bool      // do not keep v4 caches for the next tunnel
	OnV4Tunnel func(*v4.Tunnel)

	// MaxPending bounds connections that have not finished their handshake
	// (default 64). Extra connections are closed at once, so peers that
	// connect and stay silent cannot pile up goroutines and sockets.
	MaxPending int
	// HandshakeTimeout bounds every tunnel handshake on the origin, from
	// the first byte to the end of the protocol's own handshake (default
	// 10 s).
	HandshakeTimeout time.Duration

	v4Cache v4.CacheStore // kept v4 mirrors (one origin, one store)
	pending atomic.Int64
}

const (
	defaultMaxPending       = 64
	defaultHandshakeTimeout = 10 * time.Second
)

// Serve accepts tunnel connections on ln until it is closed.
func (o *Origin) Serve(ln net.Listener) error {
	for {
		c, err := ln.Accept()
		if err != nil {
			return err
		}
		go o.handle(c)
	}
}

func (o *Origin) handle(raw net.Conn) {
	limit := int64(o.MaxPending)
	if limit <= 0 {
		limit = defaultMaxPending
	}
	if o.pending.Add(1) > limit {
		o.pending.Add(-1)
		o.log("rejected tunnel: too many pending handshakes", "peer", raw.RemoteAddr().String(), "limit", limit)
		raw.Close()
		return
	}
	released := false
	release := func() {
		if !released {
			released = true
			o.pending.Add(-1)
		}
	}
	defer release()
	br := bufio.NewReaderSize(raw, 64<<10)
	hsTimeout := o.HandshakeTimeout
	if hsTimeout <= 0 {
		hsTimeout = defaultHandshakeTimeout
	}
	raw.SetReadDeadline(time.Now().Add(hsTimeout))
	magic, err := br.Peek(len(handshakeMagic))
	if err != nil {
		o.log("tunnel closed before handshake", "err", err)
		raw.Close()
		return
	}
	switch string(magic) {
	case v4.Magic:
		raw.SetReadDeadline(time.Time{}) // v4 sets its own handshake deadline
		br.Discard(len(v4.Magic))
		o.serveV4(raw, br, release)
		return
	case v3.Magic:
		if o.DisableV3 {
			o.log("rejected v3 tunnel (v3 disabled)", "peer", raw.RemoteAddr().String())
			raw.Close()
			return
		}
		raw.SetReadDeadline(time.Time{}) // v3 sets its own handshake deadline
		br.Discard(len(v3.Magic))
		o.serveV3(raw, br, release)
		return
	case handshakeMagic:
		if o.DisableV2 {
			o.log("rejected v2 tunnel (v2 disabled)", "peer", raw.RemoteAddr().String())
			raw.Close()
			return
		}
	default:
		o.log("rejected tunnel with unknown magic", "magic", fmt.Sprintf("%q", magic), "peer", raw.RemoteAddr().String())
		raw.Close()
		return
	}
	tun := &countConn{Conn: v3.Replay(raw, br)}
	defer tun.Close()
	// The read deadline set above still runs: a v2 peer that sends its
	// magic and then nothing more is dropped instead of held forever.
	mode, hs, err := readHandshake(tun)
	raw.SetReadDeadline(time.Time{})
	release()
	if err != nil {
		o.log("handshake failed", "err", err)
		return
	}
	target, err := net.DialTimeout("tcp", o.TargetAddr, 10*time.Second)
	if err != nil {
		o.log("dial target failed", "err", err)
		return
	}
	defer target.Close()
	start := time.Now()
	rep, err := runSession(target, tun, mode, fcn.Config{ChunkSize: hs.ChunkSize, Chunking: hs.Chunking, CacheBytes: o.CacheBytes})
	o.emit(Report{
		Side: "origin", Mode: ModeName(mode), Session: rep,
		TunnelWritten: tun.written.Load(), Duration: time.Since(start), Err: err,
	})
}

func (o *Origin) serveV3(raw net.Conn, br *bufio.Reader, handshakeDone func()) {
	limits := o.V3Limits
	if limits.MaxStreams == 0 {
		limits = v3.LimitsFromConfig(o.CacheBytes, limits.OriginWindow, 0)
	}
	cfg := o.V3
	cfg.Logger = o.Logger
	dial := func() (net.Conn, error) {
		c, err := net.DialTimeout("tcp", o.TargetAddr, 10*time.Second)
		if err == nil {
			if tc, ok := c.(*net.TCPConn); ok {
				tc.SetNoDelay(true)
			}
		}
		return c, err
	}
	t, err := v3.AcceptTunnel(raw, br, cfg, limits, o.AuthKey, dial)
	handshakeDone()
	if err != nil {
		o.log("v3 handshake failed", "peer", raw.RemoteAddr().String(), "err", err)
		return
	}
	p := t.Params()
	if o.Logger != nil {
		o.Logger.Info("fcn3 tunnel up", "peer", raw.RemoteAddr().String(), "cache_up", p.CacheUp,
			"cache_down", p.CacheDown, "max_streams", p.MaxStreams)
	}
	if o.OnV3Tunnel != nil {
		o.OnV3Tunnel(t)
	}
	<-t.Done()
	if o.Logger != nil {
		o.Logger.Info("fcn3 tunnel down", "err", t.Err(), "stats", t.Stats().Describe())
	}
}

func (o *Origin) dialTarget() (net.Conn, error) {
	c, err := net.DialTimeout("tcp", o.TargetAddr, 10*time.Second)
	if err == nil {
		if tc, ok := c.(*net.TCPConn); ok {
			tc.SetNoDelay(true)
		}
	}
	return c, err
}

func (o *Origin) serveV4(raw net.Conn, br *bufio.Reader, handshakeDone func()) {
	limits := o.V4Limits
	if limits.MaxStreams == 0 {
		limits = v4.LimitsFromConfig(o.CacheBytes, limits.OriginWindow, 0)
	}
	cfg := o.V4
	cfg.Logger = o.Logger
	if !o.V4NoResume {
		cfg.Cache = &o.v4Cache
	}
	t, err := v4.AcceptTunnel(raw, br, cfg, limits, o.AuthKey, o.dialTarget)
	handshakeDone()
	if err != nil {
		o.log("v4 handshake failed", "peer", raw.RemoteAddr().String(), "err", err)
		return
	}
	p := t.Params()
	if o.Logger != nil {
		o.Logger.Info("fcn4 tunnel up", "peer", raw.RemoteAddr().String(), "cache_up", p.CacheUp,
			"cache_down", p.CacheDown, "max_streams", p.MaxStreams, "cache_resumed", t.Resumed())
	}
	if o.OnV4Tunnel != nil {
		o.OnV4Tunnel(t)
	}
	<-t.Done()
	if o.Logger != nil {
		o.Logger.Info("fcn4 tunnel down", "err", t.Err(), "stats", t.Stats().Describe())
	}
}

func (o *Origin) emit(r Report) {
	if o.Logger != nil {
		o.Logger.Info("session", "side", r.Side, "mode", r.Mode, "payload_recv", r.Session.PayloadRecv,
			"tunnel_written", r.TunnelWritten, "chunks", r.Session.Chunks, "hits", r.Session.CacheHits,
			"misses", r.Session.CacheMisses, "nacks", r.Session.NacksSent, "duration", r.Duration, "err", r.Err)
	}
	if o.OnReport != nil {
		o.OnReport(r)
	}
}

func (o *Origin) log(msg string, args ...any) {
	if o.Logger != nil {
		o.Logger.Warn(msg, args...)
	}
}
