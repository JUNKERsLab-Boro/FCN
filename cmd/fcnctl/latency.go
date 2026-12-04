package main

import (
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"sort"
	"text/tabwriter"
	"time"

	"fcn/internal/fcn"
	"fcn/internal/relay"
	"fcn/internal/v4"
)

// latency sends small messages one at a time through each mode to an echo
// server and reports round-trip times and the tunnel bytes per message.
// Messages look like game packets: a fixed layout with a few changing bytes.
func latency(args []string) error {
	fs := flag.NewFlagSet("latency", flag.ExitOnError)
	count := fs.Int("n", 500, "messages")
	size := fs.Int("size", 40, "bytes per message")
	interval := fs.Duration("interval", 5*time.Millisecond, "pause between messages")
	mode := fs.String("mode", "all", "raw | fcn | v3 | v4 | all")
	fs.Parse(args)
	modes := []string{*mode}
	if *mode == "all" {
		modes = []string{"raw", "fcn", "v3", "v4"}
	}

	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintf(tw, "mode\tmedian\tp90\tp99\tmax\ttunnel bytes\tbytes/msg (both ways)\t\n")
	for _, m := range modes {
		r, err := latencyOnce(m, *count, *size, *interval)
		if err != nil {
			return fmt.Errorf("%s: %w", m, err)
		}
		fmt.Fprintf(tw, "%s\t%v\t%v\t%v\t%v\t%d\t%.1f\t\n", m, r.p(50), r.p(90), r.p(99), r.p(100),
			r.wire, float64(r.wire)/float64(*count))
	}
	tw.Flush()
	fmt.Printf("\nmessage payload: %d bytes each way, %d messages, %v apart (loopback)\n", *size, *count, *interval)
	return nil
}

type latResult struct {
	rtt  []time.Duration
	wire uint64
}

func (r latResult) p(q int) time.Duration {
	i := (len(r.rtt) - 1) * q / 100
	return r.rtt[i].Round(time.Microsecond)
}

func startEcho() (net.Listener, error) {
	ln, err := listen()
	if err != nil {
		return nil, err
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				io.Copy(c, c)
			}()
		}
	}()
	return ln, nil
}

func latencyOnce(mode string, count, size int, interval time.Duration) (latResult, error) {
	echo, err := startEcho()
	if err != nil {
		return latResult{}, err
	}
	defer echo.Close()

	var gwAddr string
	var wire func() uint64
	reports := make(chan relay.Report, 4)
	switch mode {
	case "v3":
		p, err := startV3(echo.Addr().String(), benchOpts{cacheBytes: 64 << 20, compress: 9})
		if err != nil {
			return latResult{}, err
		}
		defer p.close()
		gwAddr = p.gwAddr
		var orWire func() uint64
		wire = func() uint64 {
			gw, _ := p.gw.Tunnel()
			if orWire == nil {
				t := <-p.origins
				orWire = func() uint64 { return t.Stats().WireOut }
			}
			return gw.Stats().WireOut + orWire()
		}
	case "v4":
		p, err := startV4(echo.Addr().String(), benchOpts{cacheBytes: 64 << 20, compress: v4.DefaultCompress})
		if err != nil {
			return latResult{}, err
		}
		defer p.close()
		gwAddr = p.gwAddr
		var orWire func() uint64
		wire = func() uint64 {
			gw, _ := p.gw.Tunnel()
			if orWire == nil {
				t := <-p.origins
				orWire = func() uint64 { return t.Stats().WireOut }
			}
			return gw.Stats().WireOut + orWire()
		}
	case "raw", "fcn":
		m, _ := relay.ParseMode(mode)
		originLn, err := listen()
		if err != nil {
			return latResult{}, err
		}
		defer originLn.Close()
		go (&relay.Origin{TargetAddr: echo.Addr().String(), CacheBytes: 64 << 20,
			OnReport: func(r relay.Report) { reports <- r }}).Serve(originLn)
		gwLn, err := listen()
		if err != nil {
			return latResult{}, err
		}
		defer gwLn.Close()
		go (&relay.Gateway{OriginAddr: originLn.Addr().String(), Mode: m,
			FCN:      fcn.Config{ChunkSize: 16 << 10, Chunking: fcn.ChunkingFixed, CacheBytes: 64 << 20},
			OnReport: func(r relay.Report) { reports <- r }}).Serve(gwLn)
		gwAddr = gwLn.Addr().String()
		wire = func() uint64 {
			var sum uint64
			for i := 0; i < 2; i++ {
				select {
				case r := <-reports:
					sum += r.TunnelWritten
				case <-time.After(10 * time.Second):
				}
			}
			return sum
		}
	default:
		return latResult{}, fmt.Errorf("unknown mode")
	}

	conn, err := net.Dial("tcp", gwAddr)
	if err != nil {
		return latResult{}, err
	}
	conn.(*net.TCPConn).SetNoDelay(true)
	rng := rand.New(rand.NewSource(1))
	msg := make([]byte, size)
	rng.Read(msg)
	if size-1 < 0x80 {
		msg[0] = byte(size - 1) // framed like a Minecraft packet: VarInt length + body
	}
	buf := make([]byte, size)
	var r latResult
	for i := 0; i < count; i++ {
		// A few bytes change per message, like coordinates in a movement packet.
		for j := 0; j < 4 && j < size; j++ {
			msg[size-1-j] = byte(rng.Intn(256))
		}
		start := time.Now()
		if _, err := conn.Write(msg); err != nil {
			return r, err
		}
		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, err := io.ReadFull(conn, buf); err != nil {
			return r, err
		}
		r.rtt = append(r.rtt, time.Since(start))
		time.Sleep(interval)
	}
	if mode == "v3" || mode == "v4" {
		r.wire = wire()
		conn.Close()
	} else {
		conn.Close()
		r.wire = wire()
	}
	sort.Slice(r.rtt, func(i, j int) bool { return r.rtt[i] < r.rtt[j] })
	return r, nil
}
