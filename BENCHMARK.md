# FCN v0.1 benchmark

**Data is synthetic** (random blocks, optionally modified). Results are from
loopback TCP through the in-process gateway and origin, so they are not measurements
of a WireGuard link or of Minecraft traffic.

Reproduce:

```sh
scripts/bench.sh 3
scripts/summarize.sh
```

Tunnel bytes are the bytes written by the gateway and the origin to the tunnel
TCP connections. This includes framing, control frames, and the 32-byte digest reply.
Each scenario was run 3 times. The byte counts were identical across runs, so
median = min = max.

## Results (payload = 20 MiB, chunk 16 KiB, cache 64 MiB per direction)

| Scenario | Mode | Tunnel bytes (median) | Reduction vs raw | Cache hit rate | NACKs |
|---|---|---|---|---|---|
| Identical block repeated 20× (1 MiB block) | raw | 20,971,561 | — | — | — |
| Identical block repeated 20× | fcn | 1,108,242 | **94.7%** | 95.0% | 0 |
| Unique random data (20 MiB, no repeats) | raw | 20,971,561 | — | — | — |
| Unique random data | fcn | 21,031,186 | **−0.3%** (overhead) | 0% | 0 |
| 1 MiB block repeated 20×, one byte flipped every 64 KiB per repetition | raw | 20,971,561 | — | — | — |
| Same, partially changed | fcn | 6,088,978 | **71.0%** | 71.2% | 0 |

Interpretation:
- Cache helps when the same chunks recur. The reduction tracks the fraction
  of chunks that are unchanged.
- Unique data pays about 0.3% framing overhead (45-byte header per 16 KiB chunk).
  Nothing in the test set made FCN increase traffic by more than that.
- A single-byte change in a chunk invalidates that whole chunk. With 64 KiB
  mutation spacing and 16 KiB chunks, 16 of 64 chunks (25%) change per repetition.
  The first repetition has no earlier copy, so it cannot hit. Hits = 19 repetitions
  × 48 unchanged chunks = 912 of 1280, which is exactly the 71.2% observed.

## Not measured
- Throughput, latency, CPU, memory, concurrency: not measured in a valid way (see
  [KNOWN_LIMITATIONS.md](KNOWN_LIMITATIONS.md)).
- WireGuard link with delay, bandwidth limits, or loss: not measured.
- Minecraft Java traffic: not measured. Compressed and encrypted traffic is not
  expected to benefit (see limitations).
