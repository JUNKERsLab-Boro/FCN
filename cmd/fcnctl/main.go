// Command fcnctl measures FCN against raw relaying.
//
// bench runs a gateway, an origin and a sink on loopback. It sends a block of
// data repeated -repeat times through the gateway, and reports the bytes that
// crossed the tunnel (the stand-in for the VPN link), the cache hit rate,
// the reduction, and the elapsed time. The sink returns SHA-256 of what it
// received, and the client checks it against the expected digest.
package main

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"text/tabwriter"
	"time"

	"fcn/internal/fcn"
	"fcn/internal/relay"
)

type benchOpts struct {
	size       int
	repeat     int
	chunkSize  int
	chunking   fcn.Chunking
	cacheBytes int64
	window     int
}

type result struct {
	mode        string
	payload     int
	wire        uint64
	elapsed     time.Duration
	session     fcn.Report
	integrityOK bool
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "bench":
		if err := bench(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "fcnctl bench:", err)
			os.Exit(1)
		}
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage: fcnctl <command>

commands:
  bench   compare raw relaying with FCN on repeated data (loopback)`)
}

func bench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	size := fs.Int("size", 1<<20, "bytes in the repeated block")
	repeat := fs.Int("repeat", 20, "number of times the block is sent (1 = no repetition)")
	chunk := fs.Int("chunk", 16<<10, "chunk size in bytes")
	cacheMiB := fs.Int64("cache-mib", 64, "cache capacity per direction in MiB")
	window := fs.Int("window", 1024, "max unacknowledged references")
	mode := fs.String("mode", "both", "raw | fcn | both")
	chunking := fs.String("chunking", "fixed", "fixed | cdc (cdc: -chunk is the average size)")
	mutate := fs.Int("mutate", 0, "if >0, flip one byte in every N bytes of each repetition (simulates partially changed data)")
	fs.Parse(args)

	if *size <= 0 || *repeat <= 0 {
		return fmt.Errorf("-size and -repeat must be positive")
	}
	ck, err := fcn.ParseChunking(*chunking)
	if err != nil {
		return err
	}
	opts := benchOpts{size: *size, repeat: *repeat, chunkSize: *chunk, chunking: ck, cacheBytes: *cacheMiB << 20, window: *window}
	block := make([]byte, opts.size)
	if _, err := rand.Read(block); err != nil {
		return err
	}
	stream := make([]byte, 0, opts.size*opts.repeat)
	for i := 0; i < opts.repeat; i++ {
		rep := append([]byte(nil), block...)
		if *mutate > 0 {
			// Vary each repetition so only the unchanged chunks can match.
			for off := i % *mutate; off < len(rep); off += *mutate {
				rep[off] ^= byte(i + 1)
			}
		}
		stream = append(stream, rep...)
	}

	var modes []string
	switch *mode {
	case "both":
		modes = []string{"raw", "fcn"}
	case "raw", "fcn":
		modes = []string{*mode}
	default:
		return fmt.Errorf("-mode must be raw, fcn or both")
	}

	var results []result
	for _, m := range modes {
		r, err := runOnce(m, stream, opts)
		if err != nil {
			return fmt.Errorf("%s: %w", m, err)
		}
		results = append(results, r)
	}

	printResults(results, opts)
	for _, r := range results {
		if !r.integrityOK {
			return fmt.Errorf("integrity check failed in %s mode", r.mode)
		}
	}
	return nil
}

func runOnce(modeName string, stream []byte, o benchOpts) (result, error) {
	mode, err := relay.ParseMode(modeName)
	if err != nil {
		return result{}, err
	}
	expected := sha256.Sum256(stream)

	sink, err := listen()
	if err != nil {
		return result{}, err
	}
	defer sink.Close()
	go serveSink(sink)

	originLn, err := listen()
	if err != nil {
		return result{}, err
	}
	defer originLn.Close()
	reports := make(chan relay.Report, 4)
	origin := &relay.Origin{TargetAddr: sink.Addr().String(), CacheBytes: o.cacheBytes,
		OnReport: func(r relay.Report) { reports <- r }}
	go origin.Serve(originLn)

	gwLn, err := listen()
	if err != nil {
		return result{}, err
	}
	defer gwLn.Close()
	gw := &relay.Gateway{OriginAddr: originLn.Addr().String(), Mode: mode,
		FCN:      fcn.Config{ChunkSize: o.chunkSize, Chunking: o.chunking, CacheBytes: o.cacheBytes, Window: o.window},
		OnReport: func(r relay.Report) { reports <- r }}
	go gw.Serve(gwLn)

	conn, err := net.Dial("tcp", gwLn.Addr().String())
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

	var gatewayRep, originRep *relay.Report
	timeout := time.After(30 * time.Second)
	for gatewayRep == nil || originRep == nil {
		select {
		case r := <-reports:
			if r.Err != nil {
				return result{}, fmt.Errorf("%s session error: %w", r.Side, r.Err)
			}
			if r.Side == "gateway" {
				gatewayRep = &r
			} else {
				originRep = &r
			}
		case <-timeout:
			return result{}, fmt.Errorf("timed out waiting for session reports")
		}
	}

	return result{
		mode:        modeName,
		payload:     len(stream),
		wire:        gatewayRep.TunnelWritten + originRep.TunnelWritten,
		elapsed:     elapsed,
		session:     gatewayRep.Session,
		integrityOK: got == expected,
	}, nil
}

func listen() (net.Listener, error) {
	return net.Listen("tcp", "127.0.0.1:0")
}

// serveSink hashes everything it receives and returns the digest.
func serveSink(ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go func(c net.Conn) {
			defer c.Close()
			h := sha256.New()
			io.Copy(h, c)
			c.Write(h.Sum(nil))
		}(c)
	}
}

func printResults(results []result, o benchOpts) {
	fmt.Printf("payload: %d bytes (block %d bytes x %d), chunk %d bytes, cache %d MiB/direction\n\n",
		results[0].payload, o.size, o.repeat, o.chunkSize, o.cacheBytes>>20)

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(w, "mode\ttunnel bytes\treduction\tchunks\thits\thit rate\tnacks\telapsed\tintegrity\t")
	var rawWire uint64
	for _, r := range results {
		if r.mode == "raw" {
			rawWire = r.wire
		}
	}
	for _, r := range results {
		red := "-"
		if rawWire > 0 {
			red = fmt.Sprintf("%.1f%%", 100*(1-float64(r.wire)/float64(rawWire)))
		}
		hitRate := "-"
		if r.session.Chunks > 0 {
			hitRate = fmt.Sprintf("%.1f%%", 100*float64(r.session.CacheHits)/float64(r.session.Chunks))
		}
		integ := "OK"
		if !r.integrityOK {
			integ = "FAILED"
		}
		fmt.Fprintf(w, "%s\t%d\t%s\t%d\t%d\t%s\t%d\t%v\t%s\t\n",
			r.mode, r.wire, red, r.session.Chunks, r.session.CacheHits, hitRate,
			r.session.NacksSent, r.elapsed.Round(time.Millisecond), integ)
	}
	w.Flush()
	fmt.Println("\nnote: tunnel bytes count both directions over the tunnel connections (framing and control included).")
	fmt.Println("note: reduction is relative to raw mode on the same data; the loopback tunnel stands in for the WireGuard link.")
}
