# B8X4 summary

runs: 14. Values: median over repetitions (p95 in parentheses where shown). Bytes are measured on the limited link (RAW: bot<->Paper, FCN: gateway<->origin), both directions.

## probe @ 1 Mbps

| step | mode | n | link bytes (p95) | down / up | vs RAW | vs v3 | link/app | hit | chunks | last chunk ms (p95) | chat p50/p95/p99 ms | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|

## vl-1mbps @ 1 Mbps

| step | mode | n | link bytes (p95) | down / up | vs RAW | vs v3 | link/app | hit | chunks | last chunk ms (p95) | chat p50/p95/p99 ms | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|

## vl-full @ unlimited

| step | mode | n | link bytes (p95) | down / up | vs RAW | vs v3 | link/app | hit | chunks | last chunk ms (p95) | chat p50/p95/p99 ms | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| L_idle_round_trips | raw | 1 | 15.8 kB (15.8 kB) | 12.7 kB / 3.1 kB | — | — | 1.000 | — | — | — (—) | 2/5/11 |  |
| L_idle_round_trips | v4 | 1 | 5.4 kB (5.4 kB) | 4.0 kB / 1.4 kB | 65.6% | — | 0.314 | 43.2% | — | — (—) | 3/4/6 |  |
| A1_first_join_vd8 | raw | 1 | 2.30 MB (2.30 MB) | 2.30 MB / 667 B | — | — | 1.000 | — | 401 | 6789 (6789) | — |  |
| A1_first_join_vd8 | v4 | 1 | 2.30 MB (2.30 MB) | 2.30 MB / 784 B | -0.0% | — | 1.000 | 0.0% | 401 | 6757 (6757) | — |  |
| A2_new_area_vd8 | raw | 1 | 2.83 MB (2.83 MB) | 2.83 MB / 552 B | — | — | 1.000 | — | 401 | 5593 (5593) | — |  |
| A2_new_area_vd8 | v4 | 1 | 2.82 MB (2.82 MB) | 2.82 MB / 628 B | 0.3% | — | 0.997 | 0.0% | 401 | 5527 (5527) | — |  |
| A3_revisit_vd8 | raw | 1 | 2.26 MB (2.26 MB) | 2.26 MB / 524 B | — | — | 1.000 | — | 401 | 5581 (5581) | — |  |
| A3_revisit_vd8 | v4 | 1 | 54.2 kB (54.2 kB) | 53.7 kB / 540 B | 97.6% | — | 0.024 | 97.6% | 401 | 5574 (5574) | — |  |
| A4_reconnect_vd8 | raw | 1 | 2.30 MB (2.30 MB) | 2.30 MB / 666 B | — | — | 1.000 | — | 401 | 6602 (6602) | — |  |
| A4_reconnect_vd8 | v4 | 1 | 5.1 kB (5.1 kB) | 4.5 kB / 667 B | 99.8% | — | 0.002 | 99.9% | 401 | 6630 (6630) | — |  |

## Whole runs (sum of all steps)

| plan @ rate | mode | n | median | p95 |
|---|---|---|---|---|
| probe @ 1 Mbps | vraw | 1 | 2.31 MB | 2.31 MB |
| probe @ 1 Mbps | vv3 | 1 | 2.31 MB | 2.31 MB |
| probe @ 1 Mbps | vv4 | 1 | 2.31 MB | 2.31 MB |
| probe @ 1 Mbps | vv4z | 1 | 2.39 MB | 2.39 MB |
| vl-1mbps @ 1 Mbps | vraw | 1 | 4.62 MB | 4.62 MB |
| vl-1mbps @ 1 Mbps | vv3 | 1 | 4.36 MB | 4.36 MB |
| vl-1mbps @ 1 Mbps | vv4 | 1 | 2.32 MB | 2.32 MB |
| vl-1mbps @ 1 Mbps | vv4z | 1 | 2.42 MB | 2.42 MB |
| vl-full @ unlimited | raw | 1 | 9.71 MB | 9.71 MB |
| vl-full @ unlimited | v4 | 1 | 5.19 MB | 5.19 MB |
| vl-full @ unlimited | vraw | 1 | 9.72 MB | 9.72 MB |
| vl-full @ unlimited | vv3 | 1 | 10.95 MB | 10.95 MB |
| vl-full @ unlimited | vv4 | 1 | 5.24 MB | 5.24 MB |
| vl-full @ unlimited | vv4z | 1 | 5.41 MB | 5.41 MB |
