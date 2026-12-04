// Command fcn-gateway runs on the VPS. It accepts Minecraft client connections
// and relays them to fcn-origin over the WireGuard tunnel.
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"

	"fcn/internal/config"
	"fcn/internal/fcn"
	"fcn/internal/relay"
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
	mode, err := relay.ParseMode(g.Mode)
	if err != nil {
		return err
	}
	chunking, err := fcn.ParseChunking(g.Chunking)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", g.Listen)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	logger.Info("fcn-gateway listening", "listen", ln.Addr().String(), "origin", g.OriginAddr, "mode", g.Mode)
	gw := &relay.Gateway{
		OriginAddr: g.OriginAddr,
		Mode:       mode,
		FCN:        fcn.Config{ChunkSize: g.ChunkSize, Chunking: chunking, CacheBytes: g.CacheBytes, Window: g.Window},
		Logger:     logger,
	}
	return gw.Serve(ln)
}
