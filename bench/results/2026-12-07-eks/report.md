## Throughput and shard scaling

Highest offered rate (paced orders per second, open loop) with p99 under 250 ms and every order answered:

| Shards | Commits | Highest rate under the limit | p50 | p99 | p99.9 | Send lag p99 |
|---|---|---|---|---|---|---|
| 1 | serial | none | | | | |
| 1 | pipelined | none | | | | |
| 2 | serial | 7,316/s (2×) | 61 ms | 84 ms | 95 ms | 0.4 ms |
| 2 | pipelined | 7,316/s (2×) | 95 ms | 131 ms | 144 ms | 0.5 ms |
| 4 | serial | 7,316/s (2×) | 115 ms | 231 ms | 266 ms | 0.4 ms |
| 4 | pipelined | 5,624/s (1×) | 166 ms | 209 ms | 215 ms | 0.4 ms |
| 8 | serial | 5,624/s (1×) | 77 ms | 155 ms | 177 ms | 0.5 ms |
| 8 | pipelined | 7,316/s (2×) | 96 ms | 168 ms | 188 ms | 0.4 ms |

Every point:

| Shards | Commits | Speed | Offered | p50 | p99 | p99.9 | Unanswered | Events per shard | Avg commit | Run |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | serial | 1× | 5,624/s | 132 ms | 258 ms | 288 ms | 0 | 823,780 | 53 ms | 47904361218 |
| 2 | serial | 1× | 5,624/s | 112 ms | 147 ms | 155 ms | 0 | 217,978 / 605,802 | 43 ms / 43 ms | 47904361218 |
| 2 | serial | 2× | 7,316/s | 61 ms | 84 ms | 95 ms | 0 | 255,358 / 669,969 | 23 ms / 24 ms | 47904361218 |
| 2 | serial | 4× | 11,613/s | 130 ms | 1.29 s | 1.39 s | 0 | 349,894 / 833,210 | 43 ms / 50 ms | 47904361218 |
| 4 | serial | 1× | 5,624/s | 112 ms | 151 ms | 162 ms | 0 | 164,506 / 515,145 / 53,472 / 90,657 | 43 ms / 44 ms / 43 ms / 23 ms | 47904361218 |
| 4 | serial | 2× | 7,316/s | 115 ms | 231 ms | 266 ms | 0 | 191,180 / 560,576 / 64,178 / 109,393 | 43 ms / 44 ms / 43 ms / 43 ms | 47904361218 |
| 4 | serial | 4× | 11,613/s | 117 ms | 515 ms | 549 ms | 0 | 259,158 / 674,569 / 90,736 / 158,641 | 43 ms / 46 ms / 44 ms / 43 ms | 47904361218 |
| 8 | serial | 1× | 5,624/s | 77 ms | 155 ms | 177 ms | 0 | 70,226 / 92,985 / 37,163 / 10,389 / 94,280 / 422,160 / 16,309 / 80,268 | 25 ms / 26 ms / 24 ms / 40 ms / 45 ms / 27 ms / 39 ms / 45 ms | 47939341941 |
| 8 | serial | 2× | 7,316/s | 111 ms | 267 ms | 294 ms | 0 | 83,227 / 106,283 / 43,865 / 13,883 / 107,953 / 454,293 / 20,313 / 95,510 | 46 ms / 43 ms / 42 ms / 39 ms / 22 ms / 47 ms / 43 ms / 25 ms | 47939341941 |
| 1 | pipelined | 1× | 5,624/s | 171 ms | 260 ms | 278 ms | 0 | 823,780 | 47 ms | 47904361218 |
| 2 | pipelined | 1× | 5,624/s | 167 ms | 208 ms | 234 ms | 0 | 217,978 / 605,802 | 45 ms / 47 ms | 47904361218 |
| 2 | pipelined | 2× | 7,316/s | 95 ms | 131 ms | 144 ms | 0 | 255,358 / 669,969 | 25 ms / 25 ms | 47904361218 |
| 2 | pipelined | 4× | 11,613/s | 161 ms | 1.27 s | 1.39 s | 0 | 349,894 / 833,210 | 26 ms / 49 ms | 47904361218 |
| 4 | pipelined | 1× | 5,624/s | 166 ms | 209 ms | 215 ms | 0 | 164,506 / 515,145 / 53,472 / 90,657 | 45 ms / 48 ms / 44 ms / 44 ms | 47904361218 |
| 4 | pipelined | 2× | 7,316/s | 170 ms | 472 ms | 502 ms | 0 | 191,180 / 560,576 / 64,178 / 109,393 | 45 ms / 48 ms / 44 ms / 44 ms | 47904361218 |
| 8 | pipelined | 1× | 5,624/s | 147 ms | 204 ms | 216 ms | 0 | 70,226 / 92,985 / 37,163 / 10,389 / 94,280 / 422,160 / 16,309 / 80,268 | 23 ms / 24 ms / 22 ms / 39 ms / 42 ms / 46 ms / 39 ms / 44 ms | 47904361218 |
| 8 | pipelined | 2× | 7,316/s | 96 ms | 168 ms | 188 ms | 0 | 83,227 / 106,283 / 43,865 / 13,883 / 107,953 / 454,293 / 20,313 / 95,510 | 24 ms / 24 ms / 21 ms / 23 ms / 24 ms / 28 ms / 40 ms / 24 ms | 47904361218 |
| 8 | pipelined | 4× | 11,613/s | 112 ms | 339 ms | 395 ms | 0 | 112,980 / 142,400 / 58,169 / 24,497 / 146,178 / 532,169 / 32,567 / 134,144 | 45 ms / 46 ms / 45 ms / 23 ms / 24 ms / 27 ms / 41 ms / 25 ms | 47904361218 |

## Batch-size trade-off

| Batch cap | Shards | Speed | Offered | p50 | p99 | p99.9 | Transactions | Events per transaction | Run |
|---|---|---|---|---|---|---|---|---|---|
| 16 | 2 | 4× | 11,613/s | 408.65 s | 458.30 s | 458.40 s | 34,255 | 16 | 47904361218 |
| 16 | 2 | 4× | 11,613/s | 260.25 s | 340.49 s | 346.13 s | 35,674 | 16 | 47939341941 |
| 128 | 2 | 4× | 11,613/s | 95.09 s | 225.69 s | 238.02 s | 15,312 | 120 | 47904361218 |
| 128 | 2 | 4× | 11,613/s | 97.81 s | 196.29 s | 198.28 s | 10,237 | 122 | 47939341941 |
| 1024 | 2 | 4× | 11,613/s | 126 ms | 2.30 s | 2.44 s | 3,752 | 315 | 47904361218 |
| 1024 | 2 | 4× | 11,613/s | 130 ms | 2.03 s | 2.16 s | 3,656 | 324 | 47939341941 |

## Failover time by lease TTL

From the fault to the end of the new primary's promotion.

| Lease | Scenario | Runs passed | Median | Min | Max |
|---|---|---|---|---|---|
| 2 s | 1: SIGKILL the primary | 3/3 | 2.51 s | 2.35 s | 3.33 s |
| 2 s | 10: lagging standby, then SIGKILL the primary | 3/3 | 2.39 s | 2.16 s | 3.09 s |
| 5 s | 1: SIGKILL the primary | 3/3 | 5.35 s | 5.04 s | 5.72 s |
| 5 s | 10: lagging standby, then SIGKILL the primary | 3/3 | 5.60 s | 5.15 s | 7.33 s |
| 10 s | 1: SIGKILL the primary | 3/3 | 10.26 s | 9.89 s | 11.13 s |
| 10 s | 10: lagging standby, then SIGKILL the primary | 3/3 | 10.24 s | 10.22 s | 11.10 s |

## Chaos suite

| Scenario | Variant | Result | Failover | Run |
|---|---|---|---|---|
| 1 | sigkill-restart | pass | 3.14 s | 47904361218 |
| 1 | sigkill-restart | pass | 3.32 s | 47939341941 |
| 2 | hook-open-transaction | pass | 3.62 s | 47904361218 |
| 2 | hook-open-transaction | pass | 2.91 s | 47939341941 |
| 3 | network-partition | pass | 3.87 s | 47904361218 |
| 3 | network-partition | pass | 3.32 s | 47939341941 |
| 4 | broker-sigkill | pass |  | 47904361218 |
| 4 | broker-sigkill | pass |  | 47939341941 |
| 5 | rolling-restart | pass |  | 47904361218 |
| 5 | rolling-restart | pass |  | 47939341941 |
| 6 | gateway-sigkill-clients-move | pass |  | 47904361218 |
| 6 | gateway-sigkill-clients-move | pass |  | 47939341941 |
| 7 | sink-sigkill-restart | pass |  | 47904361218 |
| 7 | sink-sigkill-restart | pass |  | 47939341941 |
| 8 | standby-cold-restart | pass |  | 47904361218 |
| 8 | standby-cold-restart | pass |  | 47939341941 |
| 9 | slow-subscriber | pass |  | 47904361218 |
| 9 | slow-subscriber | pass |  | 47939341941 |
| 10 | lagging-standby | pass | 3.17 s | 47904361218 |
| 10 | lagging-standby | pass | 4.65 s | 47939341941 |
| 11 | risk-sigkill-then-kill-switch | pass |  | 47904361218 |
| 11 | risk-sigkill-then-kill-switch | pass |  | 47939341941 |
| 12 | postgres-outage-30s | pass | 34.88 s | 47904361218 |
| 12 | postgres-outage-30s | pass | 35.03 s | 47939341941 |
| baseline | none | pass |  | 47904361218 |
| baseline | none | pass |  | 47939341941 |

