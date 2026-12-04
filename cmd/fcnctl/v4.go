package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"time"

	"fcn/internal/fcn"
	"fcn/internal/relay"
	"fcn/internal/v4"
)

type v4Pair struct {
	gwAddr  string
	gw      *v4.Gateway
	origins chan *v4.Tunnel
	closers []func()
}

// startV4 runs a v4 gateway and a relay origin (which serves v2, v3 and v4)
// on loopback in front of target.
func startV4(target string, o benchOpts) (*v4Pair, error) {
	p := &v4Pair{origins: make(chan *v4.Tunnel, 1)}
	originLn, err := listen()
	if err != nil {
		return nil, err
	}
	avg := o.chunkSize
	if avg == 0 || avg > 16384 {
		avg = v4.DefaultChunkAvg
	}
	cfg := v4.Config{ChunkAvg: avg, CompressLevel: o.compress}
	origin := &relay.Origin{TargetAddr: target, CacheBytes: o.cacheBytes, V4: cfg,
		V4Limits:   v4.LimitsFromConfig(o.cacheBytes, 0, 0),
		OnV4Tunnel: func(t *v4.Tunnel) { p.origins <- t }}
	go origin.Serve(originLn)
	gwLn, err := listen()
	if err != nil {
		originLn.Close()
		return nil, err
	}
	p.gw = &v4.Gateway{OriginAddr: originLn.Addr().String(), Config: cfg, Want: v4.WantFromConfig(o.cacheBytes, 0, 0)}
	go p.gw.Serve(gwLn)
	p.gwAddr = gwLn.Addr().String()
	p.closers = []func(){func() { gwLn.Close() }, func() { originLn.Close() }, p.gw.Close}
	return p, nil
}

func (p *v4Pair) close() {
	for _, c := range p.closers {
		c()
	}
}

func runV4Once(stream []byte, o benchOpts) (result, error) {
	expected := sha256.Sum256(stream)
	sink, err := listen()
	if err != nil {
		return result{}, err
	}
	defer sink.Close()
	go serveSink(sink)
	if o.compress == 9 {
		o.compress = v4.DefaultCompress // -compress defaults to v3's level
	}
	p, err := startV4(sink.Addr().String(), o)
	if err != nil {
		return result{}, err
	}
	defer p.close()

	conn, err := net.Dial("tcp", p.gwAddr)
	if err != nil {
		return result{}, err
	}
	defer conn.Close()
	start := time.Now()
	if _, err := io.Copy(conn, bytes.NewReader(stream)); err != nil {
		return result{}, err
	}
	conn.(*net.TCPConn).CloseWrite()
	var got [sha256.Size]byte
	if _, err := io.ReadFull(conn, got[:]); err != nil {
		return result{}, fmt.Errorf("read digest: %w", err)
	}
	elapsed := time.Since(start)
	gwT, err := p.gw.Tunnel()
	if err != nil {
		return result{}, err
	}
	var orT *v4.Tunnel
	select {
	case orT = <-p.origins:
	case <-time.After(10 * time.Second):
		return result{}, fmt.Errorf("origin tunnel not reported")
	}
	gs, ors := gwT.Stats(), orT.Stats()
	return result{
		mode:        "v4",
		payload:     len(stream),
		wire:        gs.WireOut + ors.WireOut,
		elapsed:     elapsed,
		session:     fcn.Report{Chunks: gs.RefChunks, CacheHits: gs.RefChunks},
		integrityOK: got == expected,
		v4:          &gs,
	}, nil
}
