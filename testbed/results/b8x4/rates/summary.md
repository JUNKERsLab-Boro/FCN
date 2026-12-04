# B8X4 summary

runs: 63. Values: median over repetitions (p95 in parentheses where shown). Bytes are measured on the limited link (RAW: bot<->Paper, FCN: gateway<->origin), both directions.

## rates @ 100 Mbps

| step | mode | n | link bytes (p95) | down / up | vs RAW | vs v3 | link/app | hit | chunks | last chunk ms (p95) | chat p50/p95/p99 ms | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| D1_join_load_vd8 | raw | 3 | 2.29 MB (2.30 MB) | 2.29 MB / 1.2 kB | — | — | 1.000 | — | 401 | 6891 (6909) | 2/12/18 |  |
| D1_join_load_vd8 | v3 | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 914 B | -0.1% | — | 1.001 | 0.0% | 401 | 6948 (7011) | 2/3/4 |  |
| D1_join_load_vd8 | v4 | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 1.0 kB | 0.0% | 0.1% | 1.000 | 0.0% | 401 | 6914 (6964) | 3/6/7 |  |
| D2_reconnect_vd8 | raw | 3 | 2.29 MB (2.30 MB) | 2.29 MB / 658 B | — | — | 1.000 | — | 401 | 6531 (6532) | — |  |
| D2_reconnect_vd8 | v3 | 3 | 2.03 MB (2.04 MB) | 2.03 MB / 503 B | 11.3% | — | 0.887 | 11.4% | 401 | 6618 (6662) | — |  |
| D2_reconnect_vd8 | v4 | 3 | 18.3 kB (22.7 kB) | 17.6 kB / 669 B | 99.2% | 99.1% | 0.008 | 99.4% | 401 | 6653 (6663) | — |  |
| D3_interactive | raw | 3 | 8.0 kB (8.1 kB) | 6.3 kB / 1.7 kB | — | — | 1.000 | — | — | — (—) | 2/3/3 |  |
| D3_interactive | v3 | 3 | 3.4 kB (3.5 kB) | 2.4 kB / 977 B | 57.4% | — | 0.385 | 0.0% | — | — (—) | 2/3/7 |  |
| D3_interactive | v4 | 3 | 3.1 kB (3.1 kB) | 2.2 kB / 909 B | 61.1% | 8.7% | 0.351 | 41.6% | — | — (—) | 2/3/4 |  |

## rates @ 10 Mbps

| step | mode | n | link bytes (p95) | down / up | vs RAW | vs v3 | link/app | hit | chunks | last chunk ms (p95) | chat p50/p95/p99 ms | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| D1_join_load_vd8 | raw | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 1.2 kB | — | — | 1.000 | — | 401 | 6933 (6942) | 2/10/29 |  |
| D1_join_load_vd8 | v3 | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 924 B | -0.1% | — | 1.001 | 0.0% | 401 | 6884 (6890) | 2/4/5 |  |
| D1_join_load_vd8 | v4 | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 1.1 kB | 0.0% | 0.1% | 1.000 | 0.0% | 401 | 6883 (6902) | 3/14/45 |  |
| D2_reconnect_vd8 | raw | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 659 B | — | — | 1.000 | — | 401 | 6566 (6605) | — |  |
| D2_reconnect_vd8 | v3 | 3 | 2.03 MB (2.06 MB) | 2.03 MB / 524 B | 11.4% | — | 0.886 | 11.6% | 401 | 6578 (6643) | — |  |
| D2_reconnect_vd8 | v4 | 3 | 26.5 kB (29.9 kB) | 25.8 kB / 670 B | 98.8% | 98.7% | 0.011 | 99.1% | 401 | 6591 (6641) | — |  |
| D3_interactive | raw | 3 | 8.1 kB (8.1 kB) | 6.3 kB / 1.8 kB | — | — | 1.000 | — | — | — (—) | 3/4/8 |  |
| D3_interactive | v3 | 3 | 3.4 kB (3.5 kB) | 2.4 kB / 1.0 kB | 58.0% | — | 0.381 | 0.0% | — | — (—) | 2/4/8 |  |
| D3_interactive | v4 | 3 | 3.1 kB (3.2 kB) | 2.2 kB / 912 B | 61.1% | 7.3% | 0.354 | 41.7% | — | — (—) | 2/3/25 |  |

## rates @ 5 Mbps

| step | mode | n | link bytes (p95) | down / up | vs RAW | vs v3 | link/app | hit | chunks | last chunk ms (p95) | chat p50/p95/p99 ms | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| D1_join_load_vd8 | raw | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 1.2 kB | — | — | 1.000 | — | 401 | 6825 (6881) | 2/17/27 |  |
| D1_join_load_vd8 | v3 | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 976 B | -0.1% | — | 1.001 | 0.0% | 401 | 6855 (6895) | 3/25/50 |  |
| D1_join_load_vd8 | v4 | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 1.1 kB | 0.0% | 0.1% | 1.000 | 0.0% | 401 | 6902 (6974) | 3/34/37 |  |
| D1_join_load_vd8 | v4-nocomp | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 1.6 kB | -0.1% | -0.0% | 1.001 | 0.0% | 401 | 6865 (6909) | 2/18/28 |  |
| D1_join_load_vd8 | v4-nocache | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 1.1 kB | 0.0% | 0.1% | 1.000 | 0.0% | 401 | 6894 (6923) | 3/11/24 |  |
| D2_reconnect_vd8 | raw | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 765 B | — | — | 1.000 | — | 401 | 6593 (6652) | — |  |
| D2_reconnect_vd8 | v3 | 3 | 2.04 MB (2.07 MB) | 2.04 MB / 549 B | 10.7% | — | 0.893 | 10.8% | 401 | 6566 (6581) | — |  |
| D2_reconnect_vd8 | v4 | 3 | 24.5 kB (29.0 kB) | 23.8 kB / 687 B | 98.9% | 98.8% | 0.010 | 99.1% | 401 | 6659 (6659) | — |  |
| D2_reconnect_vd8 | v4-nocomp | 3 | 18.3 kB (31.0 kB) | 17.3 kB / 1.0 kB | 99.2% | 99.1% | 0.008 | 99.4% | 401 | 6616 (6619) | — |  |
| D2_reconnect_vd8 | v4-nocache | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 728 B | 0.0% | -12.0% | 1.000 | 0.0% | 401 | 6603 (6604) | — |  |
| D3_interactive | raw | 3 | 8.1 kB (8.1 kB) | 6.3 kB / 1.8 kB | — | — | 1.000 | — | — | — (—) | 2/3/4 |  |
| D3_interactive | v3 | 3 | 3.3 kB (3.4 kB) | 2.4 kB / 894 B | 59.2% | — | 0.383 | 0.0% | — | — (—) | 3/4/4 |  |
| D3_interactive | v4 | 3 | 3.1 kB (3.1 kB) | 2.2 kB / 889 B | 61.6% | 5.8% | 0.351 | 41.8% | — | — (—) | 2/4/4 |  |
| D3_interactive | v4-nocomp | 3 | 6.0 kB (6.0 kB) | 4.0 kB / 2.0 kB | 25.9% | -81.7% | 0.628 | 41.8% | — | — (—) | 2/4/10 |  |
| D3_interactive | v4-nocache | 3 | 5.7 kB (5.8 kB) | 4.8 kB / 888 B | 29.5% | -72.8% | 0.767 | 0.0% | — | — (—) | 2/3/4 |  |

## rates @ 1 Mbps

| step | mode | n | link bytes (p95) | down / up | vs RAW | vs v3 | link/app | hit | chunks | last chunk ms (p95) | chat p50/p95/p99 ms | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| D1_join_load_vd8 | raw | 3 | 2.30 MB (2.30 MB) | 2.29 MB / 2.3 kB | — | — | 1.000 | — | 401 | 18907 (18929) | 2/7667/9708 |  |
| D1_join_load_vd8 | v3 | 3 | 2.30 MB (2.30 MB) | 2.29 MB / 1.5 kB | -0.0% | — | 1.001 | 0.0% | 401 | 18857 (18859) | 2/7888/10290 |  |
| D1_join_load_vd8 | v4 | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 1.6 kB | 0.1% | 0.1% | 1.000 | 0.0% | 401 | 18833 (18936) | 3/7931/9668 |  |
| D1_join_load_vd8 | v4-nocomp | 3 | 2.30 MB (2.30 MB) | 2.30 MB / 2.8 kB | -0.1% | -0.1% | 1.001 | 0.0% | 401 | 18863 (18895) | 3/8057/10084 |  |
| D1_join_load_vd8 | v4-nocache | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 1.6 kB | 0.1% | 0.1% | 1.000 | 0.0% | 401 | 18849 (18886) | 2/7887/9579 |  |
| D2_reconnect_vd8 | raw | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 1.2 kB | — | — | 1.000 | — | 401 | 18672 (18692) | — |  |
| D2_reconnect_vd8 | v3 | 3 | 2.04 MB (2.05 MB) | 2.04 MB / 730 B | 11.1% | — | 0.889 | 11.2% | 401 | 16553 (16736) | — |  |
| D2_reconnect_vd8 | v4 | 3 | 24.9 kB (57.4 kB) | 24.2 kB / 695 B | 98.9% | 98.8% | 0.011 | 99.1% | 401 | 6589 (6600) | — |  |
| D2_reconnect_vd8 | v4-nocomp | 3 | 25.6 kB (26.7 kB) | 24.6 kB / 1.0 kB | 98.9% | 98.7% | 0.011 | 99.1% | 401 | 6635 (6655) | — |  |
| D2_reconnect_vd8 | v4-nocache | 3 | 2.29 MB (2.29 MB) | 2.29 MB / 920 B | 0.0% | -12.4% | 1.000 | 0.0% | 401 | 18669 (18671) | — |  |
| D3_interactive | raw | 3 | 8.1 kB (8.1 kB) | 6.3 kB / 1.7 kB | — | — | 1.000 | — | — | — (—) | 2/3/4 |  |
| D3_interactive | v3 | 3 | 3.4 kB (3.5 kB) | 2.4 kB / 1.0 kB | 57.8% | — | 0.382 | 0.0% | — | — (—) | 2/3/4 |  |
| D3_interactive | v4 | 3 | 3.1 kB (3.1 kB) | 2.2 kB / 902 B | 61.6% | 9.0% | 0.348 | 41.7% | — | — (—) | 2/3/4 |  |
| D3_interactive | v4-nocomp | 3 | 5.9 kB (6.0 kB) | 4.0 kB / 2.0 kB | 26.3% | -74.7% | 0.626 | 42.1% | — | — (—) | 2/4/4 |  |
| D3_interactive | v4-nocache | 3 | 5.7 kB (5.7 kB) | 4.8 kB / 885 B | 29.3% | -67.6% | 0.767 | 0.0% | — | — (—) | 2/4/5 |  |

## rates @ 512 kbps

| step | mode | n | link bytes (p95) | down / up | vs RAW | vs v3 | link/app | hit | chunks | last chunk ms (p95) | chat p50/p95/p99 ms | errors |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| D1_join_load_vd8 | raw | 3 | 2.30 MB (2.30 MB) | 2.30 MB / 4.4 kB | — | — | 1.000 | — | 401 | 36282 (36413) | 2/100/4430 | 5 |
| D1_join_load_vd8 | v3 | 3 | 2.30 MB (2.30 MB) | 2.30 MB / 2.4 kB | 0.1% | — | 1.000 | 0.0% | 401 | 36330 (36351) | 2/6/4006 | 5 |
| D1_join_load_vd8 | v4 | 3 | 2.30 MB (2.30 MB) | 2.30 MB / 2.5 kB | 0.2% | 0.1% | 0.999 | 0.0% | 401 | 36272 (36299) | 2/5/3892 | 5 |
| D1_join_load_vd8 | v4-nocomp | 3 | 2.30 MB (2.31 MB) | 2.30 MB / 5.2 kB | -0.1% | -0.2% | 1.001 | 0.0% | 401 | 36292 (36305) | 2/4/3912 | 5 |
| D1_join_load_vd8 | v4-nocache | 3 | 2.30 MB (2.30 MB) | 2.30 MB / 2.4 kB | 0.2% | 0.1% | 0.999 | 0.0% | 401 | 36302 (36318) | 3/896/14922 | 4 |
| D2_reconnect_vd8 | raw | 3 | 2.30 MB (2.30 MB) | 2.29 MB / 1.9 kB | — | — | 1.000 | — | 401 | 35996 (35998) | — |  |
| D2_reconnect_vd8 | v3 | 3 | 2.00 MB (2.02 MB) | 2.00 MB / 984 B | 12.8% | — | 0.873 | 12.8% | 401 | 31416 (31763) | — |  |
| D2_reconnect_vd8 | v4 | 3 | 43.3 kB (55.7 kB) | 42.6 kB / 698 B | 98.1% | 97.8% | 0.019 | 98.3% | 401 | 6609 (6668) | — |  |
| D2_reconnect_vd8 | v4-nocomp | 3 | 45.1 kB (47.2 kB) | 44.1 kB / 1.0 kB | 98.0% | 97.7% | 0.019 | 98.2% | 401 | 6653 (6707) | — |  |
| D2_reconnect_vd8 | v4-nocache | 3 | 2.29 MB (2.30 MB) | 2.29 MB / 1.2 kB | 0.1% | -14.5% | 1.000 | 0.0% | 401 | 36007 (36044) | — |  |
| D3_interactive | raw | 3 | 8.0 kB (8.2 kB) | 6.3 kB / 1.7 kB | — | — | 1.000 | — | — | — (—) | 1/3/3 |  |
| D3_interactive | v3 | 3 | 3.4 kB (3.4 kB) | 2.4 kB / 995 B | 57.6% | — | 0.382 | 0.0% | — | — (—) | 2/4/4 |  |
| D3_interactive | v4 | 3 | 3.1 kB (3.2 kB) | 2.2 kB / 875 B | 61.7% | 9.6% | 0.348 | 41.5% | — | — (—) | 2/3/4 |  |
| D3_interactive | v4-nocomp | 3 | 6.0 kB (6.0 kB) | 4.0 kB / 2.0 kB | 25.3% | -76.3% | 0.631 | 41.9% | — | — (—) | 2/3/18 |  |
| D3_interactive | v4-nocache | 3 | 5.7 kB (5.9 kB) | 4.8 kB / 869 B | 29.0% | -67.4% | 0.765 | 0.0% | — | — (—) | 2/3/3 |  |

## Whole runs (sum of all steps)

| plan @ rate | mode | n | median | p95 |
|---|---|---|---|---|
| rates @ 100 Mbps | raw | 3 | 4.59 MB | 4.61 MB |
| rates @ 100 Mbps | v3 | 3 | 4.32 MB | 4.33 MB |
| rates @ 100 Mbps | v4 | 3 | 2.31 MB | 2.32 MB |
| rates @ 10 Mbps | raw | 3 | 4.59 MB | 4.59 MB |
| rates @ 10 Mbps | v3 | 3 | 4.33 MB | 4.35 MB |
| rates @ 10 Mbps | v4 | 3 | 2.32 MB | 2.33 MB |
| rates @ 1 Mbps | raw | 3 | 4.60 MB | 4.60 MB |
| rates @ 1 Mbps | v3 | 3 | 4.34 MB | 4.35 MB |
| rates @ 1 Mbps | v4 | 3 | 2.32 MB | 2.35 MB |
| rates @ 1 Mbps | v4-nocache | 3 | 4.59 MB | 4.59 MB |
| rates @ 1 Mbps | v4-nocomp | 3 | 2.33 MB | 2.33 MB |
| rates @ 5 Mbps | raw | 3 | 4.59 MB | 4.59 MB |
| rates @ 5 Mbps | v3 | 3 | 4.34 MB | 4.37 MB |
| rates @ 5 Mbps | v4 | 3 | 2.32 MB | 2.32 MB |
| rates @ 5 Mbps | v4-nocache | 3 | 4.58 MB | 4.58 MB |
| rates @ 5 Mbps | v4-nocomp | 3 | 2.32 MB | 2.33 MB |
| rates @ 512 kbps | raw | 3 | 4.61 MB | 4.61 MB |
| rates @ 512 kbps | v3 | 3 | 4.31 MB | 4.32 MB |
| rates @ 512 kbps | v4 | 3 | 2.34 MB | 2.36 MB |
| rates @ 512 kbps | v4-nocache | 3 | 4.60 MB | 4.60 MB |
| rates @ 512 kbps | v4-nocomp | 3 | 2.36 MB | 2.36 MB |
