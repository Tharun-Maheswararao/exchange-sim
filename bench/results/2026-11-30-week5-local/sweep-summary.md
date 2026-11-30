# Local benchmark results

Client-observed latency (L1) of the paced orders, from intended send time to the exec report, open loop.

| Batch cap | Speed | Paced orders | p50 | p90 | p99 | p99.9 | Transactions | Events per transaction |
|---|---|---|---|---|---|---|---|---|
| 16 | 1x | 167,107 | 76.73 s | 127.27 s | 140.61 s | 141.99 s | 12,444 | 15.6 |
| 128 | 1x | 167,107 | 10.10 s | 25.37 s | 28.27 s | 28.70 s | 2,274 | 102.8 |
| 1024 | 1x | 167,107 | 181 ms | 1.53 s | 7.67 s | 8.29 s | 3,657 | 63.9 |
| 2048 | 1x | 167,107 | 551 ms | 2.21 s | 8.00 s | 8.58 s | 1,926 | 121.4 |
| 16 | 5x | 167,107 | 86.63 s | 110.72 s | 123.90 s | 124.97 s | 10,820 | 15.6 |
| 128 | 5x | 167,107 | 33.34 s | 54.94 s | 59.87 s | 60.51 s | 1,847 | 126.6 |
| 1024 | 5x | 167,107 | 13.54 s | 17.76 s | 18.37 s | 18.50 s | 240 | 974.3 |
| 2048 | 5x | 167,107 | 9.40 s | 12.93 s | 14.67 s | 14.73 s | 129 | 1812.7 |

Where the time goes: per-stage p50 / p99 inside the system (gateway view, every request of the run, fast-forward included).

| Batch cap | Speed | append_ack | gateway_to_poll | poll_to_match | match_to_consume | consume_to_flush | internal_total |
|---|---|---|---|---|---|---|---|
| 16 | 1x | 43 ms / 1.99 s | 61.08 s / 139.72 s | 328 ms / 1.35 s | 25 ms / 120 ms | 0.1 ms / 2.1 ms | 61.28 s / 139.85 s |
| 128 | 1x | 31 ms / 2.10 s | 10.53 s / 28.39 s | 57 ms / 686 ms | 50 ms / 323 ms | 0.5 ms / 12 ms | 10.72 s / 28.43 s |
| 1024 | 1x | 25 ms / 1.83 s | 335 ms / 8.09 s | 1.2 ms / 32 ms | 59 ms / 793 ms | 0.9 ms / 52 ms | 451 ms / 8.16 s |
| 2048 | 1x | 62 ms / 2.97 s | 954 ms / 8.27 s | 5.0 ms / 217 ms | 133 ms / 1.29 s | 1.4 ms / 35 ms | 1.20 s / 8.45 s |
| 16 | 5x | 461 ms / 2.42 s | 64.00 s / 123.01 s | 306 ms / 1.97 s | 24 ms / 127 ms | 0.1 ms / 1.7 ms | 64.36 s / 123.08 s |
| 128 | 5x | 1.66 s / 4.01 s | 30.82 s / 59.87 s | 41 ms / 254 ms | 50 ms / 21.63 s | 0.4 ms / 15 ms | 30.97 s / 59.93 s |
| 1024 | 5x | 1.01 s / 2.56 s | 12.39 s / 18.07 s | 4.2 ms / 89 ms | 121 ms / 1.18 s | 2.4 ms / 35 ms | 12.58 s / 18.12 s |
| 2048 | 5x | 726 ms / 3.83 s | 9.16 s / 14.27 s | 7.3 ms / 129 ms | 210 ms / 2.21 s | 2.2 ms / 58 ms | 9.29 s / 14.37 s |
