package v3

import (
	"bufio"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"time"
)

// Magic is the first four bytes a v3 gateway sends. A v2 origin rejects it
// (its magic is "FCN2"), and a v3 origin recognises v2 gateways by theirs.
const Magic = "FCN3"

const (
	version          = 3
	nonceLen         = 16
	handshakeTimeout = 10 * time.Second
	maxParams        = 32
	maxErrMsg        = 256
)

// Parameter keys. Unknown keys are ignored, so new optional parameters can
// be added without breaking older peers.
const (
	pCacheUp    = 1 // bytes of the gateway->origin mirror
	pCacheDown  = 2 // bytes of the origin->gateway mirror
	pWindow     = 3 // sender's receive window per stream (the credit it grants)
	pMaxStreams = 4
)

// Handshake status codes.
const (
	statusOK          = 0
	statusVersion     = 1
	statusBadParams   = 2
	statusAuthMissing = 3
)

// Params are the negotiated tunnel parameters. Both ends of a direction must
// use the same mirror size, so the origin answers with the final values.
type Params struct {
	CacheUp       int64 // gateway->origin mirror bytes
	CacheDown     int64 // origin->gateway mirror bytes
	GatewayWindow int   // credit the origin gets per stream
	OriginWindow  int   // credit the gateway gets per stream
	MaxStreams    int
}

// ErrVersion is returned when the peer does not speak v3.
var ErrVersion = errors.New("fcn3: peer does not speak protocol v3")

func writeParams(w *bufio.Writer, kv map[uint64]uint64) {
	var b []byte
	b = binary.AppendUvarint(b, uint64(len(kv)))
	for _, k := range []uint64{pCacheUp, pCacheDown, pWindow, pMaxStreams} {
		if v, ok := kv[k]; ok {
			b = binary.AppendUvarint(b, k)
			b = binary.AppendUvarint(b, v)
		}
	}
	w.Write(b)
}

func readParams(r *bufio.Reader) (map[uint64]uint64, error) {
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	if n > maxParams {
		return nil, fmt.Errorf("fcn3: %d handshake parameters", n)
	}
	kv := make(map[uint64]uint64, n)
	for i := uint64(0); i < n; i++ {
		k, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		v, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		kv[k] = v
	}
	return kv, nil
}

func authProof(key []byte, gw, or []byte) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte("fcn3-gateway-proof"))
	m.Write(gw)
	m.Write(or)
	return m.Sum(nil)
}

// clientHandshake runs on the gateway. want holds the gateway's proposal.
func clientHandshake(conn net.Conn, br *bufio.Reader, bw *bufio.Writer, want Params, key []byte) (Params, error) {
	conn.SetDeadline(time.Now().Add(handshakeTimeout))
	defer conn.SetDeadline(time.Time{})

	var nonceG [nonceLen]byte
	rand.Read(nonceG[:])
	bw.WriteString(Magic)
	bw.WriteByte(version)
	bw.Write(nonceG[:])
	writeParams(bw, map[uint64]uint64{
		pCacheUp:    uint64(want.CacheUp),
		pCacheDown:  uint64(want.CacheDown),
		pWindow:     uint64(want.GatewayWindow),
		pMaxStreams: uint64(want.MaxStreams),
	})
	if err := bw.Flush(); err != nil {
		return Params{}, err
	}

	var head [len(Magic) + 1 + nonceLen + 1]byte
	if _, err := io.ReadFull(br, head[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET) {
			return Params{}, fmt.Errorf("%w (origin closed during handshake; is it running FCN v2?)", ErrVersion)
		}
		return Params{}, err
	}
	if string(head[:4]) != Magic {
		return Params{}, fmt.Errorf("%w (bad reply magic %q)", ErrVersion, head[:4])
	}
	status := head[4]
	nonceO := head[5 : 5+nonceLen]
	authRequired := head[5+nonceLen] == 1
	if status != statusOK {
		n, _ := binary.ReadUvarint(br)
		if n > maxErrMsg { // compare as uint64: int(n) may be negative
			n = maxErrMsg
		}
		msg := make([]byte, n)
		io.ReadFull(br, msg)
		if status == statusVersion {
			return Params{}, fmt.Errorf("%w: %s", ErrVersion, msg)
		}
		return Params{}, fmt.Errorf("fcn3: origin refused tunnel (status %d): %s", status, msg)
	}
	kv, err := readParams(br)
	if err != nil {
		return Params{}, err
	}
	got := Params{
		CacheUp:       int64(kv[pCacheUp]),
		CacheDown:     int64(kv[pCacheDown]),
		GatewayWindow: want.GatewayWindow,
		OriginWindow:  int(kv[pWindow]),
		MaxStreams:    int(kv[pMaxStreams]),
	}
	if err := got.check(); err != nil {
		return Params{}, fmt.Errorf("fcn3: origin sent bad parameters: %w", err)
	}
	if got.CacheUp > want.CacheUp || got.CacheDown > want.CacheDown || got.MaxStreams > want.MaxStreams {
		return Params{}, errors.New("fcn3: origin raised negotiated limits")
	}
	if authRequired {
		if len(key) == 0 {
			return Params{}, errors.New("fcn3: origin requires auth_key, gateway has none")
		}
		bw.Write(authProof(key, nonceG[:], nonceO))
		if err := bw.Flush(); err != nil {
			return Params{}, err
		}
	}
	return got, nil
}

// serverHandshake runs on the origin after it has read the 4-byte magic.
// limits holds the origin's own maxima.
func serverHandshake(conn net.Conn, br *bufio.Reader, bw *bufio.Writer, limits Params, key []byte) (Params, error) {
	conn.SetDeadline(time.Now().Add(handshakeTimeout))
	defer conn.SetDeadline(time.Time{})

	var nonceO [nonceLen]byte
	rand.Read(nonceO[:])
	fail := func(status byte, msg string) error {
		bw.WriteString(Magic)
		bw.WriteByte(status)
		bw.Write(nonceO[:])
		bw.WriteByte(0)
		b := binary.AppendUvarint(nil, uint64(len(msg)))
		bw.Write(b)
		bw.WriteString(msg)
		bw.Flush()
		return errors.New("fcn3: refused gateway: " + msg)
	}

	ver, err := br.ReadByte()
	if err != nil {
		return Params{}, err
	}
	if ver != version {
		return Params{}, fail(statusVersion, fmt.Sprintf("origin speaks v%d, gateway sent v%d", version, ver))
	}
	var nonceG [nonceLen]byte
	if _, err := io.ReadFull(br, nonceG[:]); err != nil {
		return Params{}, err
	}
	kv, err := readParams(br)
	if err != nil {
		return Params{}, err
	}
	got := Params{
		CacheUp:       min64(int64(kv[pCacheUp]), limits.CacheUp),
		CacheDown:     min64(int64(kv[pCacheDown]), limits.CacheDown),
		GatewayWindow: int(kv[pWindow]),
		OriginWindow:  limits.OriginWindow,
		MaxStreams:    min2(int(kv[pMaxStreams]), limits.MaxStreams),
	}
	if err := got.check(); err != nil {
		return Params{}, fail(statusBadParams, err.Error())
	}
	bw.WriteString(Magic)
	bw.WriteByte(statusOK)
	bw.Write(nonceO[:])
	if len(key) > 0 {
		bw.WriteByte(1)
	} else {
		bw.WriteByte(0)
	}
	writeParams(bw, map[uint64]uint64{
		pCacheUp:    uint64(got.CacheUp),
		pCacheDown:  uint64(got.CacheDown),
		pWindow:     uint64(got.OriginWindow),
		pMaxStreams: uint64(got.MaxStreams),
	})
	if err := bw.Flush(); err != nil {
		return Params{}, err
	}
	if len(key) > 0 {
		proof := make([]byte, sha256.Size)
		if _, err := io.ReadFull(br, proof); err != nil {
			return Params{}, fmt.Errorf("fcn3: reading auth proof: %w", err)
		}
		if !hmac.Equal(proof, authProof(key, nonceG[:], nonceO[:])) {
			return Params{}, errors.New("fcn3: gateway failed authentication")
		}
	}
	return got, nil
}

func (p Params) check() error {
	if p.CacheUp < 0 || p.CacheDown < 0 || p.CacheUp > 1<<40 || p.CacheDown > 1<<40 {
		return fmt.Errorf("cache sizes %d/%d", p.CacheUp, p.CacheDown)
	}
	for _, w := range []int{p.GatewayWindow, p.OriginWindow} {
		if w < minWindow || w > maxWindow {
			return fmt.Errorf("stream window %d outside %d..%d", w, minWindow, maxWindow)
		}
	}
	if p.MaxStreams < 1 || p.MaxStreams > 1<<16 {
		return fmt.Errorf("max streams %d", p.MaxStreams)
	}
	return nil
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
