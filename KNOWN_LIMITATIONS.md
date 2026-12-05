# Current verification limits (v4, 2026-12-05)

See [README verification status](README.md#publication-and-verification-status-2026-12-05)
and [B8X4](BENCHMARK_B8X4.md) for current evidence. Local real-Minecraft
benchmarks, resource measurements, multi-client tests and Velocity forwarding
checks now exist, plus light (single-run) measurements through Velocity in
[DEPLOYMENT_A9R5.md](DEPLOYMENT_A9R5.md). They do not establish production
safety or full encrypted, authenticated WAN performance. Player-specific cache
isolation rests on the design (references only for byte-identical, CRC-checked
data) and a two-player identity check, not on an exhaustive test.
FCN has optional handshake authentication but no transport encryption; use
WireGuard and restrict listeners. Caches contain plaintext traffic in RAM.

The following is a historical v0.1/v2 snapshot, not a description of v4.
v4 uses shared mirrored caches, multiplexing and cache resume, so the old
per-session cache, NACK and fixed-chunk limitations below must not be applied
to v4. Process restarts still lose the RAM cache.

---

# Known limitations (FCN v0.1)

## Not measured / not verified
- **Real WireGuard environment**: not tested. All measurements use loopback TCP
  as a stand-in for the VPN link. Real latency, loss, and bandwidth were not simulated.
- **Real Minecraft traffic**: not measured. The benchmark uses synthetic byte streams.
  Minecraft Java traffic is zlib-compressed and, in online mode, encrypted, so
  the synthetic results cannot be extrapolated to the game without a capture.
- **Throughput, latency, CPU, memory**: elapsed times in the benchmark are
  ~10-30 ms for 20 MiB on loopback, which is too short to be meaningful. No
  CPU or RSS measurement was done.
- **Concurrency**: no multi-client or long-running test was run. The bench uses one session.
- **Fault tests**: disconnect, reconnect, and process restart are not tested beyond what
  the unit tests cover. Session state is not recovered after a tunnel drop, and the
  client connection is closed.
- **Disk-limited environment**: during this work free space dropped below 5 GB
  at times, so heavy load tests were skipped.

## Design limitations
- **Fixed-size chunks** (default): a shifted or inserted byte misaligns the chunk grid
  and breaks later matches. CDC (`chunking: cdc`) resynchronises after an insertion;
  measured on a 3-byte front insertion: 0 hits fixed vs 102 CDC (unit test). Real-traffic
  effect is not measured yet.
- **Partial-chunk flush**: after 2 ms of input idleness, a short chunk is sent
  and the grid shifts. This keeps interactive latency low but reduces matches.
- **Cache is in memory only**: nothing survives a process restart.
- **Receiver buffering under NACK**: while a missing reference is being
  recovered, the receiver buffers subsequent frames without a bound (bounded
  only indirectly by the sender's reference window and the RTT).
- **Sender reference window**: at most `window` unacknowledged references (default
  1024). Their data is held until ACK, which can add up to window × chunk size of memory.
- **Cache direction**: caches are per direction, and each endpoint holds two.
  Entries are not shared across sessions or clients.
- **Compressed or encrypted payloads**: they look like random data to the
  chunker, so FCN gives no reduction. Compressing before FCN would remove
  the redundancy the cache relies on. Gains in that case come only from repetition
  at the application level.

## Protocol gaps
- TCP only. UDP relay, OpenVPN, and a Minecraft protocol adapter are not implemented.
- No authentication or encryption on the FCN handshake. Run inside WireGuard.
- No version negotiation beyond the `FCN1` magic and mode byte.
- Mode and chunk size are set by the gateway. A mismatch with an old origin is not detected.
