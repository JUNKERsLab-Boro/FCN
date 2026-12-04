# FCN — Fast Cache Network

FCN relays TCP between a gateway on a VPS and an origin at home, over a
WireGuard tunnel. Both ends keep a chunk cache, so repeated data crosses the
tunnel as short cache references instead of full bytes.

- `fcn-gateway` (VPS): accepts client TCP connections and forwards them to the origin.
- `fcn-origin` (home): receives tunnel connections and relays them to the local service.
- `fcnctl bench`: reproducible loopback benchmark (`raw`, `fcn` with fixed or CDC chunking).

WireGuard itself is not implemented or configured here. The tunnel is any TCP
path between the two processes, so it works over WireGuard addresses.

## Status

- v0.1: TCP relay, raw and FCN modes, fixed-size chunks, NACK recovery on cache miss.
- CDC (content-defined chunking, gear hash) is available as `chunking: cdc`.
- Not yet measured with real Minecraft traffic. See [BENCHMARK.md](BENCHMARK.md) and
  [KNOWN_LIMITATIONS.md](KNOWN_LIMITATIONS.md).

## Build and test

```sh
go build -o bin/ ./...
go test -race ./...
```

## Run

Edit `config.yaml` (placeholder addresses), then:

```sh
bin/fcn-origin  -c config.yaml   # at home
bin/fcn-gateway -c config.yaml   # on the VPS
```

- `gateway.mode: raw` is a plain relay (baseline). `fcn` enables the cache.
- `gateway.chunking: fixed` (default) cuts every `chunk_size` bytes.
  `cdc` cuts at content-defined boundaries; `chunk_size` is then the average
  and must be a power of two.
- The gateway picks the mode and chunking. The origin follows the handshake.

## Benchmark

```sh
scripts/bench.sh 3        # writes bench-results/*.txt
scripts/summarize.sh      # median tunnel bytes per scenario
bin/fcnctl bench -size 1048576 -repeat 20 -mutate 65536 -chunking cdc
```

## Protocol summary

Each direction is an ordered frame stream. Chunks are identified by SHA-256.

- `DATA`: literal chunk, hash verified by the receiver.
- `REF`: chunk the receiver should have cached. A cache miss triggers `NACK`,
  and the sender retransmits the literal. Data is never corrupted, only resent.
- `FIN`, `ACK`: end of stream and cumulative acknowledgement. ACK also releases
  sender-side reference buffers.

Each frame has a 45-byte header, so unique data costs about 0.3% extra.

## License

MIT. See [LICENSE](LICENSE).
