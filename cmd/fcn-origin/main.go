// Command fcn-origin runs at home. It accepts tunnel connections from
// fcn-gateway and relays them to the local Minecraft server. It serves FCN v4
// and v3 tunnels and legacy v2 tunnels on the same port.
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync/atomic"

	"fcn/internal/config"
	"fcn/internal/relay"
	"fcn/internal/statsdump"
	"fcn/internal/v3"
	"fcn/internal/v4"
)

func main() {
	path := flag.String("c", "config.yaml", "path to config.yaml")
	flag.Parse()
	if err := run(*path); err != nil {
		fmt.Fprintln(os.Stderr, "fcn-origin:", err)
		os.Exit(1)
	}
}

func run(path string) error {
	f, err := config.Load(path)
	if err != nil {
		return err
	}
	o := f.Origin
	if err := o.Validate(); err != nil {
		return err
	}
	key, err := o.AuthKey()
	if err != nil {
		return err
	}
	cache := o.CacheBytes // v3 limit; 0 means the v3 default
	if cache == 0 {
		cache = 64 << 20
	}
	cfg := v3.Config{ChunkAvg: o.ChunkSize, CompressLevel: o.Compress()}
	if err := cfg.Validate(); err != nil {
		return err
	}
	cfg4 := v4.Config{ChunkAvg: o.ChunkSize, CompressLevel: o.CompressV4(), MinChunk: o.MinChunk, NoCache: o.NoCache}
	if o.Framing == "cdc" {
		cfg4.Framing = v4.FramingCDC
	}
	if err := cfg4.Validate(); err != nil {
		return err
	}
	ln, err := net.Listen("tcp", o.Listen)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	logger.Info("fcn-origin listening", "listen", ln.Addr().String(), "target", o.TargetAddr,
		"v2", !o.DisableV2, "v3", !o.DisableV3, "auth", key != nil, "cache_resume", o.Resume())
	org := &relay.Origin{
		TargetAddr: o.TargetAddr,
		CacheBytes: o.CacheBytes, // v2 sessions keep their meaning (0 stays 0)
		Logger:     logger,
		V3:         cfg,
		V3Limits:   v3.LimitsFromConfig(cache, o.StreamWindow, o.MaxStreams),
		AuthKey:    key,
		DisableV2:  o.DisableV2,
		DisableV3:  o.DisableV3,
		V4:         cfg4,
		V4Limits:   v4.LimitsFromConfig(cache, o.StreamWindow, o.MaxStreams),
		V4NoResume: !o.Resume(),
	}
	// Benchmarks read the counters of the latest tunnel on SIGUSR1.
	var last atomic.Value // func() any
	org.OnV3Tunnel = func(t *v3.Tunnel) { last.Store(func() any { return t.Stats() }) }
	org.OnV4Tunnel = func(t *v4.Tunnel) { last.Store(func() any { return t.Stats() }) }
	statsdump.Install(logger, func() any {
		if f, ok := last.Load().(func() any); ok {
			return f()
		}
		return nil
	})
	return org.Serve(ln)
}
