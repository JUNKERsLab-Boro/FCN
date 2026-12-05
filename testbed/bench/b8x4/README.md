# B8X4: real-Minecraft benchmark of FCN v4

Paper 1.21.11 (Java 21) test server, mineflayer bots, FCN gateway/origin and
a rate-limiting proxy, each as its own process. Compares RAW (no FCN), v3, v4,
v4 without compression and v4 without cache on the same world and the same
bot actions. Results and analysis: [BENCHMARK_B8X4.md](../../../BENCHMARK_B8X4.md).

## Processes and ports (all 127.0.0.1)

| process | port | notes |
|---|---|---|
| Paper (`testbed/b8x4-server`) | 25610 | own world `b8x4-world` (seed 20261205), no plugins, offline mode, `nice -n 10`, `taskpolicy -d utility`, `-Xmx2G`, `-XX:ActiveProcessorCount=4` |
| fcn-gateway | 25587 | `nice -n 10`, `GOMAXPROCS=2`, `GOMEMLIMIT=512MiB` |
| fcn-origin | 17710 | same |
| shaper (`shaper.mjs`) | 17720 (gateway->origin) or 25620 (RAW: bot->Paper) | the limited "home uplink"; counts bytes both ways |
| bots (`bots.mjs`) | — | all bots in one node process, `--max-old-space-size=1536` |

The production server's ports (26010, 26011, 25565, 19132) are not used.
Every PID is recorded in `campaign.json`; only those processes are stopped.

## Running

Always through the disk guard (`--class mc`: needs 10 GiB to start, stops
below 10 GiB). The runner itself refuses to start below 15 GiB free.

```sh
go build -o bin/ ./cmd/...        # via scripts/safe-test.sh
scripts/safe-test.sh --class mc -- node testbed/bench/b8x4/run.mjs --plan pregen --id pregen   # once: world + spots
scripts/safe-test.sh --class mc -- node testbed/bench/b8x4/run.mjs --plan smoke --id smoke
scripts/safe-test.sh --class mc -- node testbed/bench/b8x4/run.mjs --plan main --reps 5 --id main
scripts/safe-test.sh --class mc -- node testbed/bench/b8x4/run.mjs --plan rates --reps 3 --id rates
node testbed/bench/b8x4/summarize.mjs testbed/results/b8x4/main
node testbed/bench/b8x4/summarize.mjs testbed/results/b8x4/rates
```

- `probe`: D1 with 250 ms samples of every hop's kernel socket queue
  (netstat), the shaper queue, FCN bytes in flight, chunk and chat times;
  `--send-rate N` sets the test server's `player-max-chunk-send-rate` for the
  run and restores it afterwards. `probe-analyze.mjs` and `charts.mjs` turn it
  into per-second rates, queue charts and the RTT/queue relation.

- `sendrate` (R8V3, light: 1 bot, starts at 10 GiB free): through Velocity
  (modes `vraw,vv4`), at 1 Mbps, for each `--send-rates default,10,5,2`
  Paper is restarted with that `player-max-chunk-send-rate`; one bot joins
  at view distance 8 (cold FCN cache) while chat and `/give` round trips are
  timed every second until loading is over. `sendrate-analyze.mjs <dir>`
  writes `sendrate-summary.md`.
- `fcnsbase` (R8V3, light): the FCN v4 side of the FCN-S comparison
  (`COMPARISON_FCNS.md`): first join, re-login, new area and revisit, then
  re-login after restarting the gateway (VPS side) and after restarting both
  FCN processes. `summarize.mjs` reads it.

Options: `--modes raw,v3,v4,v4-nocomp,v4-nocache`, `--rates <bytes/s,...>`
(default 12500000,1250000,625000,125000,64000 = 100/10/5/1 Mbps, 512 kbps),
`--max-bots 8`.

## Plans

- `pregen`: generates the world around five spots (spawn, area1, area2,
  areaB, areaC; 1600 blocks apart) at view distance 12 and records a landing
  point on solid ground for each (`testbed/b8x4-server/b8x4-spots.json`).
- `main`: per round, Paper is restarted, a discarded RAW pass warms it, then
  every mode runs once, in an order rotated each round. A run is
  - A/E: first join (vd 8), new area, revisit, reconnect, view distance
    4 -> 8 -> 12 in a new area, a second bot joining the same area;
  - B: 1, 2, 4, 8 bots joining, moving to one area, walking 10 s, chatting
    (stops growing on login failures, TPS < 18 or an error);
  - C: 4 bots for 15 s: block place/break (12), `/give` inventory changes (20),
    chat (15), walking, next to 30 chickens.
- `rates`: per rate, Paper restarted and warmed; 3 rounds of each mode.
  Rates of 1,000,000 B/s (8 Mbps) and above (100 and 10 Mbps) run RAW, v3
  and v4 only; slower ones (5 Mbps = 625,000 B/s, 1 Mbps, 512 kbps) run all
  five modes. This cut-off only selects modes; it does not judge transfers. A run is D1 join with chat probes during the load, D2
  reconnect, D3 block/inventory/chat actions.

Each step records: link bytes per direction (shaper), FCN sender counters and
Go runtime counters (SIGUSR1 dump), CPU seconds and peak RSS per process,
Paper TPS/MSPT, memory pressure, swap, CPU idle, bot disconnects/kicks/errors,
chunk counts and times, and action latencies.

## Safety stops (run.mjs)

Free disk < 10 GiB (all work < 3 GiB), free disk down by > 3 GiB, test world
> 2 GiB, memory pressure warning for 3 samples or critical, swap +1 GiB, CPU
idle < 10 % for 5 samples, load average > 14, Paper TPS < 15 three times in
a row, half of a step's bots disconnecting. A stop ends the campaign; it is
not restarted automatically.
