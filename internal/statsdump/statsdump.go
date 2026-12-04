// Package statsdump logs a process's tunnel counters and Go runtime
// counters when it receives SIGUSR1. Benchmarks use it to read cumulative
// counters at the start and end of each measured step.
package statsdump

import (
	"encoding/json"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"syscall"
)

// Runtime is the subset of runtime.MemStats a benchmark needs.
type Runtime struct {
	NumGC      uint32
	TotalAlloc uint64 // cumulative bytes allocated
	Mallocs    uint64 // cumulative allocations
	HeapInuse  uint64
	Sys        uint64
	PauseNs    uint64 // cumulative GC pause
}

func readRuntime() Runtime {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return Runtime{NumGC: m.NumGC, TotalAlloc: m.TotalAlloc, Mallocs: m.Mallocs,
		HeapInuse: m.HeapInuse, Sys: m.Sys, PauseNs: m.PauseTotalNs}
}

// Install starts a goroutine that, on each SIGUSR1, logs one line
// msg="stats dump" with tunnel=<JSON of tunnel()> and runtime=<JSON>.
// tunnel may return nil when there is no tunnel yet.
func Install(logger *slog.Logger, tunnel func() any) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGUSR1)
	go func() {
		for range ch {
			tj, _ := json.Marshal(tunnel())
			rj, _ := json.Marshal(readRuntime())
			logger.Info("stats dump", "tunnel", string(tj), "runtime", string(rj))
		}
	}()
}
