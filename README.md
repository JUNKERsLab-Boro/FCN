# FCN — Fast Cache Network

FCN relays TCP between a gateway on a VPS and an origin at home, over a
WireGuard tunnel. It is built for a slow home uplink (about 1 Mbps) carrying
Minecraft traffic, but nothing in it is Minecraft-specific.

- `fcn-gateway` (VPS): accepts client TCP connections and carries them to the origin.
- `fcn-origin` (home): accepts tunnels from the gateway and connects each stream to the local service.
- `fcnctl`: loopback benchmarks (`bench`, `latency`) comparing raw relaying, FCN v2 and FCN v3.

WireGuard itself is not implemented or configured here. The tunnel is any TCP
path between the two processes.

## Protocol v3 (current)

All client connections share **one multiplexed tunnel**. Per direction:

- **Content-defined chunks decided by the sender only.** Boundaries depend on
  the stream content alone, never on read sizes or flush timing; a flag on the
  frame tells the receiver where a chunk ends.
- **Mirrored cache.** Both ends apply the same cache updates in frame order, so
  a repeated chunk is sent as a 1-3 byte id distance plus a CRC check. No
  NACK, no ACK, no retransmission buffers. Shared by all connections.
- **Streaming deflate for literal bytes**, with history shared across
  connections, so small game packets shrink too. Incompressible data is
  detected and sent raw.
- **No added latency for interactive traffic**: a partial chunk is sent at once
  when the socket has nothing more queued.
- Per-stream flow control, bounded buffers, keepalive, timeouts, optional
  HMAC authentication, version detection.

Specification: [PROTOCOL_V3.md](PROTOCOL_V3.md). Design and v2 comparison:
[ARCHITECTURE_V3.md](ARCHITECTURE_V3.md).

The v2 relay (one tunnel connection per client, SHA-256 chunk references) is
kept for staged migration: the origin accepts v2 and v3 gateways on the same
port, and `gateway.mode: fcn` still selects v2.

## Build and test

```sh
scripts/check-disk.sh                                  # free space and what it allows
scripts/safe-test.sh -- go build -o bin/ ./...
scripts/safe-test.sh -- go test -race ./...
```

On this development Mac, builds, tests and benchmarks run through
`scripts/safe-test.sh`, which refuses to start and stops a running command
when free disk space gets low (10 GiB for full tests, see
[DEV_SAFETY.md](DEV_SAFETY.md)).

## Run

Edit `config.yaml` (placeholder addresses), then:

```sh
bin/fcn-origin  -c config.yaml   # at home
bin/fcn-gateway -c config.yaml   # on the VPS
```

Main settings (see the comments in [config.yaml](config.yaml)):

| key | where | meaning |
|---|---|---|
| `mode` | gateway | required: `v3` (recommended), `fcn` (legacy v2), `raw` (legacy v2 without cache) |
| `chunk_size` | both | v3: average chunk size of this end's sending direction (power of two, 256..16384, default 4096) |
| `cache_bytes` | both | v3: mirror size per direction; the origin's value is the maximum the gateway may use |
| `compress_level` | both | deflate level for literals sent by this end (0 = off, default 9) |
| `stream_window` | both | bytes a stream may have in flight toward this end (default 256 KiB) |
| `max_streams` | both | concurrent connections per tunnel (default 256) |
| `auth_key_file` | both | optional shared secret file (at least 16 characters); both ends must match |
| `disable_v2` | origin | reject legacy v2 gateways |

Each finished connection logs one `msg=session` line; the gateway logs tunnel
counters every minute (`msg="fcn3 stats"`).

### Migrating from v2

1. Upgrade the origin first. It keeps serving v2 gateways.
2. Upgrade the gateway and set `mode: v3`.
3. Optionally set `disable_v2: true` on the origin.

A v3 gateway talking to a v2 origin fails with a clear "peer does not speak
protocol v3" error instead of misreading frames.

## Benchmarks

```sh
bin/fcnctl bench -mode all -size 1048576 -repeat 20 -chunk 4096 -chunking cdc -mutate 65536
bin/fcnctl latency -n 500
```

Real Minecraft traffic: `testbed/` (Paper 1.21.11 + mineflayer bots; see
[MINECRAFT_BENCHMARK.md](MINECRAFT_BENCHMARK.md)). `node testbed/bench/run.mjs --mode v3 --chunk 4096`
runs the scenarios through v3; `node testbed/bench/summarize-v3.mjs` compares
with earlier runs.

## Documents

- [PROTOCOL_V3.md](PROTOCOL_V3.md), [ARCHITECTURE_V3.md](ARCHITECTURE_V3.md) — v3
- [MINECRAFT_BENCHMARK.md](MINECRAFT_BENCHMARK.md), [TECHNICAL_ANALYSIS.md](TECHNICAL_ANALYSIS.md),
  [CODE_REVIEW.md](CODE_REVIEW.md), [OPTIMIZATION_RESEARCH.md](OPTIMIZATION_RESEARCH.md),
  [NETWORK_IMPACT.md](NETWORK_IMPACT.md), [PERFORMANCE_OPTIMIZATION.md](PERFORMANCE_OPTIMIZATION.md) — v2 analysis

## License

MIT. See [LICENSE](LICENSE).
