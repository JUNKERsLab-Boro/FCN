// Command fcn-gateway runs on the VPS. It accepts Minecraft client connections
// and relays them to fcn-origin over the WireGuard tunnel.
//
// Modes v4 (recommended) and v3 carry every client over one multiplexed
// tunnel. Modes fcn and raw are the legacy v2 relays (one tunnel connection
// per client).
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"time"

	"fcn/internal/config"
	"fcn/internal/fcn"
	"fcn/internal/relay"
	"fcn/internal/statsdump"
	"fcn/internal/v3"
	"fcn/internal/v4"
)

func main() {
	path := flag.String("c", "config.yaml", "path to config.yaml")
	flag.Parse()
	if err := run(*path); err != nil {
		fmt.Fprintln(os.Stderr, "fcn-gateway:", err)
		os.Exit(1)
	}
}

func run(path string) error {
	f, err := config.Load(path)
	if err != nil {
		return err
	}
	g := f.Gateway
	if err := g.Validate(); err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ln, err := net.Listen("tcp", g.Listen)
	if err != nil {
		return err
	}
	logger.Info("fcn-gateway listening", "listen", ln.Addr().String(), "origin", g.OriginAddr, "mode", g.Mode)
	switch g.Mode {
	case "v4":
		return runV4(g, ln, logger)
	case "v3":
		return runV3(g, ln, logger)
	}
	mode, err := relay.ParseMode(g.Mode)
	if err != nil {
		return err
	}
	chunking, err := fcn.ParseChunking(g.Chunking)
	if err != nil {
		return err
	}
	gw := &relay.Gateway{
		OriginAddr: g.OriginAddr,
		Mode:       mode,
		FCN:        fcn.Config{ChunkSize: g.ChunkSize, Chunking: chunking, CacheBytes: g.CacheBytes, Window: g.Window},
		Logger:     logger,
	}
	return gw.Serve(ln)
}

func runV3(g config.Gateway, ln net.Listener, logger *slog.Logger) error {
	key, err := g.AuthKey()
	if err != nil {
		return err
	}
	cache := g.CacheBytes
	if cache == 0 {
		cache = 64 << 20
	}
	gw := &v3.Gateway{
		OriginAddr: g.OriginAddr,
		Config:     v3.Config{ChunkAvg: g.ChunkSize, CompressLevel: g.Compress()},
		Want:       v3.WantFromConfig(cache, g.StreamWindow, g.MaxStreams),
		AuthKey:    key,
		Logger:     logger,
	}
	if err := gw.Config.Validate(); err != nil {
		return err
	}
	statsdump.Install(logger, func() any {
		if t, err := gw.Tunnel(); err == nil {
			return t.Stats()
		}
		return nil
	})
	go func() {
		for range time.Tick(time.Minute) {
			if t, err := gw.Tunnel(); err == nil {
				logger.Info("fcn3 stats", "live_streams", t.NumStreams(), "stats", t.Stats().Describe())
			}
		}
	}()
	return gw.Serve(ln)
}

func v4Config(v config.V3, chunk int) v4.Config {
	c := v4.Config{ChunkAvg: chunk, CompressLevel: v.CompressV4(), MinChunk: v.MinChunk, NoCache: v.NoCache}
	if v.Framing == "cdc" {
		c.Framing = v4.FramingCDC
	}
	return c
}

func runV4(g config.Gateway, ln net.Listener, logger *slog.Logger) error {
	key, err := g.AuthKey()
	if err != nil {
		return err
	}
	cache := g.CacheBytes
	if cache == 0 {
		cache = 64 << 20
	}
	gw := &v4.Gateway{
		OriginAddr: g.OriginAddr,
		Config:     v4Config(g.V3, g.ChunkSize),
		Want:       v4.WantFromConfig(cache, g.StreamWindow, g.MaxStreams),
		AuthKey:    key,
		Logger:     logger,
		NoResume:   !g.Resume(),
	}
	if err := gw.Config.Validate(); err != nil {
		return err
	}
	statsdump.Install(logger, func() any {
		if t := gw.Current(); t != nil {
			return t.Stats()
		}
		return nil
	})
	go func() {
		for range time.Tick(time.Minute) {
			if t := gw.Current(); t != nil {
				logger.Info("fcn4 stats", "live_streams", t.NumStreams(), "stats", t.Stats().Describe())
			}
		}
	}()
	return gw.Serve(ln)
}
