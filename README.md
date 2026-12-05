# FCN — Fast Cache Network

FCN relays TCP between a gateway on a VPS and an origin at home, over a
WireGuard tunnel. It is built for a slow home uplink (about 1 Mbps) carrying
Minecraft traffic, and works for any TCP service.

- `fcn-gateway` (VPS): accepts client TCP connections and carries them to the origin.
- `fcn-origin` (home): accepts tunnels from the gateway and connects each stream to the local service.
- `fcnctl`: loopback measurements: `bench`, `latency` (raw, v2, v3, v4) and
  `replay` (a recorded Minecraft stream through v3 and v4, no game needed).

## Publication and verification status (2026-12-05)

This is an experimental implementation, not a production validation. The
v4 implementation and B8X4 results are published on `v4-protocol`; merging
into `main` requires the repository owner's approval.

Deployment design (not yet measured over a real WAN):

```text
Player <-> Minecraft encryption <-> Velocity (VPS, authentication)
       <-> plaintext backend on loopback <-> FCN gateway
       <-> FCN v4 inside WireGuard <-> FCN origin
       <-> plaintext backend on loopback <-> Paper
```

FCN does not provide transport encryption. Keep its tunnel inside WireGuard,
restrict backend listeners, use modern forwarding and configure FCN tunnel
authentication. Never expose an offline-mode Paper backend directly.

Test blocker (diagnosed and fixed in `6109382`): `TestMCRepeatedPacketsAsReferences`
failed in about 1 of 40-60 runs (`34 cache inserts: small packets should not
be cached`). Its client wrote the Minecraft-framed stream in arbitrary
1-20000 byte pieces; when enough early reads ended inside a packet, the
splitter's alignment probe gave up on framing and fell back to CDC, as it is
designed to for unframed or encrypted streams, and CDC cached small packets.
The delivered stream was always intact. The test now writes whole packets,
as Paper and Velocity do; 200 runs of each affected test, `go test -count=3
./...` and `go test -race ./...` pass. Real deployments whose sender splits
packets arbitrarily would see the same fallback (correct data, less caching).

Evidence and remaining work:

- [B8X4 report](BENCHMARK_B8X4.md): 25 main and 63 rate-limited local
  Minecraft runs; these used offline bots without Velocity. Large savings
  concern repeated data and warm caches, not first visits or encrypted traffic.
- [V6K2 recorded checks](testbed/results/b8x4/velauth/auth.json): bots joined
  through Velocity with modern forwarding, directly and through FCN v4;
  bypass connections, an incorrect forwarding secret and an unauthenticated
  client were rejected. Successful joins used an offline-mode test proxy.
- [N7V4/A9R5 light runs](DEPLOYMENT_A9R5.md) (one run per condition, offline
  test proxy): through Velocity + FCN v4, revisit 86 kB (96.2% cache hits)
  and reconnect 9.9 kB vs 2.3 MB raw; first joins unchanged (2.29 MB).
  Velocity added about 0.5-1 ms per round trip on loopback and used about
  190-200 MiB RSS and 0.25 CPU-s per MB. A capture showed online-mode
  Velocity switching to encryption (Encryption Request/Response; later bytes
  unreadable). Two players logging in three times each through FCN v4 were
  each seen by Paper with their own UUID; no upstream cache inserts. At
  1 Mbps the queue and the ~10 s chat delay during chunk loading are the
  same with and without Velocity.
- **Not verified:** successful Microsoft-account authentication, encrypted
  authenticated gameplay through the full chain, the repeated Velocity
  performance campaign with 2-8 players (waiting for 15 GiB free disk), real
  VPS/WireGuard WAN operation and Bedrock integration. Cache isolation is
  shown by design (references only for byte-identical data, CRC-checked) and
  by the identity check above, not by an exhaustive test. Replay savings are
  not measurements of the full deployment.
- Test prerequisites include Go as specified in `go.mod`; the recorded
  Velocity 4.3.1 #45 test used Java 27 (the jar requires Java 25+), while
  Paper used Java 21. The benchmark runner currently contains Homebrew
  executable paths and needs adaptation on other systems.

## Protocol v4 (current)

v4 keeps v3's multiplexed tunnel, mirrored cache and flow control, and changes
what the sender caches and how it compresses:

- **Minecraft-aware segments.** The sender cuts each stream at Minecraft packet
  boundaries. A packet that repeats an earlier one (chunk data on revisit,
  reconnect, another player in the same area) is one cached chunk and crosses
  as a reference of a few bytes. In the recorded benchmark stream, 73% of the
  server->client bytes are such exact repeats; v3's content-defined chunks,
  which straddle packet boundaries, caught only a sixth of them.
- **Only what pays is cached.** Small packets are sent as uncached literals
  (no hashing, no cache memory); Minecraft's zlib packets skip deflate.
- **Grouped compression.** Small literals, references and control frames
  are compressed together, one deflate flush per batch instead of one per
  literal.
- **Cache kept across reconnects.** When the tunnel drops, both ends keep
  their caches and continue with them if they prove identical state
  (operation count and digest per direction); otherwise both start empty.
- Other or encrypted streams (online-mode Minecraft encrypts) fall back to
  v3's content-defined chunking automatically. FCN never decrypts, decompresses
  or changes the relayed bytes.

Replay of the recorded server->client stream (13.0 MB, 12 connections),
`fcnctl replay`, median of 5 runs:

| | tunnel bytes | vs raw | tunnel CPU | allocated |
|---|---|---|---|---|
| raw | 13,045,893 | — | — | — |
| v3 | 11,359,015 | −12.9% | ~88 ms | 35.5 MB |
| v4 | **3,331,404** | **−74.5%** | ~82 ms | 16.9 MB |

With the uplink limited to 1 Mbps, the same stream takes 30 s with v4 and
1 min 41 s with v3; interactive round trips during it stay the same (median
about 21 ms, p99 under 50 ms for both).

Specification: [PROTOCOL_V4.md](PROTOCOL_V4.md). Design, measurements and
decisions: [ARCHITECTURE_V4.md](ARCHITECTURE_V4.md).

WireGuard itself is not implemented or configured here. The tunnel is any TCP
path between the two processes.

## Protocol v3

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

v3 and the v2 relay (one tunnel connection per client, SHA-256 chunk
references) are kept for staged migration: the origin accepts v2, v3 and v4
gateways on the same port, and `gateway.mode` selects the protocol.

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
| `mode` | gateway | required: `v4` (recommended), `v3`, `fcn` (legacy v2), `raw` (legacy v2 without cache) |
| `chunk_size` | both | v3/v4: average CDC chunk size of this end's sending direction (power of two, 256..16384, default 4096) |
| `cache_bytes` | both | v3/v4: mirror size per direction; the origin's value is the maximum the gateway may use |
| `compress_level` | both | deflate level for what this end sends (0 = off; default 7 for v4, 9 for v3) |
| `framing` | both | v4: `auto` (Minecraft packets, CDC fallback; default) or `cdc` |
| `min_chunk` | both | v4: packets at least this long are cached (default 128) |
| `cache_resume` | both | v4: keep caches across reconnects (default true; RAM only) |
| `stream_window` | both | bytes a stream may have in flight toward this end (default 256 KiB) |
| `max_streams` | both | concurrent connections per tunnel (default 256) |
| `auth_key_file` | both | optional shared secret file (at least 16 characters); both ends must match |
| `disable_v2`, `disable_v3` | origin | reject older gateways |

Each finished connection logs one `msg=session` line; the gateway logs tunnel
counters every minute (`msg="fcn4 stats"`, `msg="fcn3 stats"` for v3).

### Migrating from v3 or v2

1. Upgrade the origin first. It keeps serving v3 and v2 gateways.
2. Upgrade the gateway and set `mode: v4`. A v3 config works unchanged with
   `mode: v3`; to roll back, set `mode: v3` again.
3. Optionally set `disable_v3: true` / `disable_v2: true` on the origin.

A v4 gateway talking to an older origin fails with a clear "peer does not
speak protocol v4" error instead of misreading frames.

### Getting the most out of v4 with Minecraft

- FCN can only deduplicate what it can read. With `online-mode=true`, the
  client-server connection is encrypted end to end and every byte looks
  random: no relay can reduce it (measured: −0.1%), and v4 falls back to
  plain relaying with CDC. The reduction applies when a proxy on the VPS
  does the authentication and encryption; see
  [Deploying with online-mode](#deploying-with-online-mode-velocity-on-the-vps).
- Keep Minecraft's own compression (`network-compression-threshold`) on.
  With it off, a first join on a real server sent 2.39 MB through v4 instead
  of 2.30 MB, with more CPU on both sides (an earlier replay figure of
  3.27 MB vs 13.05 MB came from repeated sessions in the recording, i.e. from
  the cache, not from compression).

## Deploying with online-mode (Velocity on the VPS)

Recommended layout, verified in an isolated test on one machine (no VPS,
no WireGuard yet):

```
player ──(Minecraft auth + AES encryption, WAN)──> Velocity (VPS, public port)
Velocity ──(plain Minecraft protocol + modern forwarding, 127.0.0.1)──> fcn-gateway (VPS)
fcn-gateway ══(FCN v4 tunnel inside WireGuard, WAN)══> fcn-origin (home, WireGuard address only)
fcn-origin ──(127.0.0.1)──> Paper (home, online-mode=false, proxies.velocity.enabled=true)
```

Velocity authenticates players with Mojang/Microsoft and encrypts the WAN
leg to them; FCN only ever sees the plaintext leg between Velocity and
Paper, which crosses the WAN inside WireGuard.

| check (Velocity 4.3.1 build 45, Paper 1.21.11) | status |
|---|---|
| download from PaperMC, SHA-256 matches the API | verified |
| 1.21.11 in Velocity's protocol list; bots join through it | verified |
| Velocity needs Java 25 or newer (Paper stays on Java 21) | verified |
| online-mode Velocity sends Encryption Request; later bytes to the client are not readable in a capture | verified |
| client without a Mojang session refused by online-mode Velocity | verified |
| successful login with a real Microsoft account | **not tested** (no test accounts) |
| direct connection to Paper, or to fcn-gateway bypassing Velocity: refused | verified |
| proxy with a wrong forwarding secret: refused | verified |
| two players, three logins each through FCN: Paper sees each player's own UUID | verified |
| FCN v4 savings through Velocity: revisit −96%, reconnect −99.6% (1 run each) | measured |
| Velocity's added round trip on loopback: about +1 ms (chat p50 2 → 3 ms) | measured |
| Velocity on the VPS: ~190–200 MiB RSS (heap max 512 MiB), ~0.25 CPU-s per MB relayed | measured locally |
| Geyser/Floodgate moved to Velocity | **not tested** |
| real VPS, WireGuard, WAN latency and loss | **not tested** |

Measured numbers and the comparison with other layouts:
[DEPLOYMENT_A9R5.md](DEPLOYMENT_A9R5.md), [BENCHMARK_B8X4.md](BENCHMARK_B8X4.md).

## Benchmarks

```sh
bin/fcnctl bench -mode all -size 1048576 -repeat 20 -chunk 4096 -chunking cdc -mutate 65536
bin/fcnctl latency -n 500
bin/fcnctl replay -mode raw,v3,v4                  # recorded Minecraft stream
bin/fcnctl replay -mode v3,v4 -uncompressed        # as if Minecraft compression were off
bin/fcnctl replay -mode v3,v4 -rate 125000         # 1 Mbps uplink + interactive probe
```

`replay` reads `testbed/results/dump-s2c-t256.bin`, which
`node testbed/bench/run.mjs --dump <file>` records (it is not in git: it is a
traffic capture of the test world).

Real Minecraft traffic: `testbed/` (Paper 1.21.11 + mineflayer bots; see
[MINECRAFT_BENCHMARK.md](MINECRAFT_BENCHMARK.md)). `node testbed/bench/run.mjs --mode v4 --chunk 4096`
runs the scenarios through v4 (or `--mode v3`); `node testbed/bench/summarize-v3.mjs` compares
with earlier runs. It needs several GiB of free disk.

## Documents

- [PROTOCOL_V4.md](PROTOCOL_V4.md), [ARCHITECTURE_V4.md](ARCHITECTURE_V4.md) — v4
- [PROTOCOL_V3.md](PROTOCOL_V3.md), [ARCHITECTURE_V3.md](ARCHITECTURE_V3.md) — v3
- [MINECRAFT_BENCHMARK.md](MINECRAFT_BENCHMARK.md), [TECHNICAL_ANALYSIS.md](TECHNICAL_ANALYSIS.md),
  [CODE_REVIEW.md](CODE_REVIEW.md), [OPTIMIZATION_RESEARCH.md](OPTIMIZATION_RESEARCH.md),
  [NETWORK_IMPACT.md](NETWORK_IMPACT.md), [PERFORMANCE_OPTIMIZATION.md](PERFORMANCE_OPTIMIZATION.md) — v2 analysis

## License

MIT. See [LICENSE](LICENSE).
