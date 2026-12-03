// Command fcn-origin runs at home. It accepts tunnel connections from
// fcn-gateway and relays them to the local Minecraft server.
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"

	"fcn/internal/config"
	"fcn/internal/relay"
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
	ln, err := net.Listen("tcp", o.Listen)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	logger.Info("fcn-origin listening", "listen", ln.Addr().String(), "target", o.TargetAddr)
	org := &relay.Origin{
		TargetAddr: o.TargetAddr,
		CacheBytes: o.CacheBytes,
		Logger:     logger,
	}
	return org.Serve(ln)
}
