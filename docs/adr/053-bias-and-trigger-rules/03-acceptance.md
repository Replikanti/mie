# [ADR-053](../053-bias-and-trigger-rules.md), part 3: Acceptance

## Acceptance

Accepted 2026-10-19. Both runs used the `trigger_measure` ignored tests
(`measure_triggers`, `measure_triggers_live`) of main `040dfae` (M3), release
build. The year run covered 2025-10-01 … 2026-09-30 with
`MIE_MEASURE_EVENTS=603323345` under a 4 GB memory cap; its halves split at
the window's midpoint, 2026-04-01 12:00 UTC. The live run replayed ADR-051's
R0 live store, run `20261016T225606Z` and the other cleanly ended runs of
that capture.

- **T0 (asserted):** the year replayed 603 323 345 events, the expected
  count, with 0 rejections and 0 mismatches; values were compared at
  30 275 events. The live run: 2 042 225 events in run `20261016T225606Z`,
  0 rejections, 0 mismatches, values compared at 65 events.
- **Reachability:** every archive-reachable id fires in the year (ids
  without a trigger: none). The three absorption ids are live only and fire
  on the live store, 5m / 15m / 1h 16 / 15 / 6.
- **Cost:** the year run took a wall time of 4 078.1 s at a peak RSS of
  423 MB (the live run 75.4 s, 125 s for the test); ADR-051 R0's
  `candidate_measure` of the same replay took 3 005.3 s. The live run peaks
  at 6.1 GB of anonymous memory (a re-run under an 8 GB cap; under the
  4 GB cap it reached the limit, 28 616 `memory.max` events, and still
  passed without an OOM kill).
  `measure_candidates_live` shows the same 6.1 GB on the same store. The
  memory is `LiveReplay::run_replay` collecting and sorting a whole run's
  records before recomputing, so it grows with the run length (34 h here);
  ADR-052's 550 MB came from a 1 h 40 min sample. Follow-up: #140.

**Reported (no threshold).** *Counts per id;* the cells are the regime
labels low / medium / high / extreme / unlabelled, and the live column is
the total (every live trigger is unlabelled):

| Trigger id | Year total | Half 1 | Half 2 | Live |
|---|---|---|---|---|
| `trigger.failed_auction@1` | 697 | 91 / 94 / 57 / 126 / 8 | 76 / 88 / 96 / 61 / 0 | 2 |
| `trigger.failed_reclaim@1` | 430 | 47 / 63 / 59 / 64 / 4 | 59 / 51 / 54 / 29 / 0 | 0 |
| `trigger.breakout_acceptance@1` | 367 | 46 / 50 / 38 / 42 / 6 | 49 / 61 / 40 / 35 / 0 | 2 |
| `trigger.sfp.15m@1` | 4 267 | 628 / 591 / 392 / 447 / 85 | 691 / 674 / 470 / 289 / 0 | 15 |
| `trigger.sfp.1h@1` | 1 063 | 129 / 137 / 91 / 149 / 17 | 142 / 167 / 125 / 106 / 0 | 3 |
| `trigger.sfp.4h@1` | 257 | 15 / 37 / 17 / 48 / 4 | 22 / 31 / 27 / 56 / 0 | 0 |
| `trigger.sfp.1d@1` | 44 | 0 / 6 / 3 / 11 / 0 | 1 / 5 / 4 / 14 / 0 | 0 |
| `trigger.cvd_divergence.15m@1` | 711 | 104 / 95 / 81 / 67 / 9 | 108 / 103 / 78 / 66 / 0 | 3 |
| `trigger.cvd_divergence.1h@1` | 182 | 25 / 34 / 14 / 24 / 2 | 15 / 30 / 18 / 20 / 0 | 0 |
| `trigger.cvd_divergence.4h@1` | 42 | 5 / 5 / 8 / 1 / 1 | 5 / 8 / 8 / 1 / 0 | 0 |
| `trigger.cvd_divergence.1d@1` | 3 | 0 / 0 / 0 / 1 / 0 | 0 / 2 / 0 / 0 / 0 | 0 |
| `trigger.effort_result.5m@1` | 12 952 | 1 743 / 1 779 / 1 160 / 1 262 / 212 | 1 969 / 2 245 / 1 440 / 1 142 / 0 | 17 |
| `trigger.effort_result.15m@1` | 7 496 | 1 040 / 983 / 673 / 795 / 126 | 1 134 / 1 266 / 843 / 636 / 0 | 16 |
| `trigger.effort_result.1h@1` | 3 738 | 509 / 506 / 336 / 451 / 57 | 548 / 528 / 445 / 358 / 0 | 10 |
| `trigger.exhaustion@1` | 1 462 | 184 / 147 / 82 / 85 / 30 | 359 / 311 / 148 / 116 / 0 | 4 |
| `trigger.absorption.5m@1` | 0 | 0 / 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 / 0 | 16 |
| `trigger.absorption.15m@1` | 0 | 0 / 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 / 0 | 15 |
| `trigger.absorption.1h@1` | 0 | 0 / 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 / 0 | 6 |
| `trigger.oi_expansion_rejection.15m@1` | 1 469 | 202 / 221 / 118 / 158 / 22 | 227 / 244 / 164 / 113 / 0 | 6 |
| `trigger.oi_expansion_rejection.1h@1` | 453 | 62 / 61 / 40 / 74 / 9 | 47 / 70 / 46 / 44 / 0 | 2 |
| `trigger.oi_expansion_rejection.4h@1` | 125 | 9 / 13 / 10 / 27 / 2 | 13 / 15 / 12 / 24 / 0 | 0 |
| `trigger.oi_expansion_rejection.1d@1` | 19 | 0 / 6 / 0 / 5 / 0 | 0 / 4 / 1 / 3 / 0 | 0 |
| `trigger.oi_expansion_rejection.prior_day@1` | 319 | 42 / 44 / 23 / 50 / 4 | 34 / 45 / 48 / 29 / 0 | 1 |

*Gate pass rate per candidate id (D4):*

| Candidate id | Year passed / candidates | Rate | Live passed / candidates |
|---|---|---|---|
| `trigger.cvd_divergence.15m@1` | 711 / 752 | 94.5 % | 3 / 3 |
| `trigger.cvd_divergence.1h@1` | 182 / 192 | 94.8 % | 0 / 0 |
| `trigger.cvd_divergence.4h@1` | 42 / 46 | 91.3 % | 0 / 0 |
| `trigger.cvd_divergence.1d@1` | 3 / 4 | 75.0 % | 0 / 0 |
| `trigger.effort_result.5m@1` | 12 952 / 14 572 | 88.9 % | 17 / 17 |
| `trigger.effort_result.15m@1` | 7 496 / 8 420 | 89.0 % | 16 / 16 |
| `trigger.effort_result.1h@1` | 3 738 / 4 120 | 90.7 % | 10 / 10 |
| `trigger.exhaustion@1` | 1 462 / 1 610 | 90.8 % | 4 / 4 |
| `trigger.absorption.5m@1` | 0 / 0 | - | 16 / 16 |
| `trigger.absorption.15m@1` | 0 / 0 | - | 15 / 15 |
| `trigger.absorption.1h@1` | 0 / 0 | - | 6 / 6 |

The CVD divergences that only the previous-swing skip stops (D4), on
15m / 1h / 4h / 1d: 18 / 5 / 1 / 1.

*Context share, the percentage of trigger contexts that list a level kind,
per family* (year; `cluster` and `validated_reference` are 0 in every
family, since clusters are live only and `validated_reference` has no
source, so they are left out):

| Family (triggers) | poc | vah | val | hvn | lvn | structural_high | structural_low | prior_sweep | sfp_zone | vwap |
|---|---|---|---|---|---|---|---|---|---|---|
| failed_auction (697) | 2.4 | 47.1 | 53.2 | 37.0 | 38.5 | 0.0 | 0.0 | 82.1 | 92.8 | 11.1 |
| sfp (5 631) | 5.0 | 5.5 | 5.1 | 34.2 | 34.2 | 2.0 | 1.9 | 63.8 | 90.0 | 4.7 |
| absorption (0) | - | - | - | - | - | - | - | - | - | - |
| exhaustion (1 462) | 4.7 | 8.0 | 6.3 | 42.1 | 36.2 | 3.4 | 3.7 | 68.6 | 91.9 | 8.1 |
| effort_vs_result (24 186) | 5.4 | 5.5 | 5.0 | 38.8 | 36.0 | 0.8 | 0.9 | 70.8 | 92.4 | 8.9 |
| cvd_divergence (938) | 6.6 | 3.4 | 5.9 | 39.5 | 35.3 | 10.8 | 8.2 | 63.6 | 91.5 | 3.8 |
| oi_expansion_rejection (2 385) | 3.9 | 10.9 | 10.5 | 33.1 | 33.2 | 2.2 | 1.8 | 64.7 | 89.9 | 5.2 |
| failed_reclaim (430) | 3.0 | 54.2 | 46.3 | 34.4 | 37.0 | 0.0 | 0.0 | 84.2 | 84.9 | 12.8 |
| breakout_acceptance (367) | 5.2 | 53.1 | 47.7 | 41.1 | 34.6 | 0.0 | 0.3 | 85.6 | 91.8 | 21.5 |

On the live store the `cluster` share is 100 % for failed auction (2
triggers), absorption (37), exhaustion (4) and effort vs result (43), 78 %
for SFP (18), 67 % for CVD divergence (3), 89 % for OI (9) and 0 % for
breakout acceptance (2); the other kinds rest on too few triggers to read.

*OI outcomes per id (D7),* the year:

| OI id | no start | no end | resolution mismatch | shared boundary | not higher | out of range | fired |
|---|---|---|---|---|---|---|---|
| `trigger.oi_expansion_rejection.15m@1` | 0 | 0 | 0 | 765 | 2 033 | 0 | 1 469 |
| `trigger.oi_expansion_rejection.1h@1` | 0 | 0 | 0 | 34 | 576 | 0 | 453 |
| `trigger.oi_expansion_rejection.4h@1` | 0 | 0 | 0 | 3 | 129 | 0 | 125 |
| `trigger.oi_expansion_rejection.1d@1` | 0 | 0 | 0 | 0 | 25 | 0 | 19 |
| `trigger.oi_expansion_rejection.prior_day@1` | 0 | 0 | 0 | 65 | 313 | 0 | 319 |

The outcomes of each id sum to its SFP count (4 267 / 1 063 / 257 / 44) or,
for `prior_day`, to the 697 failed auctions. No rejection lacked a start
or end point or had a resolution mismatch. The live store: 15m 0 / 0 / 0 /
1 / 8 / 0 / 6, 1h 0 / 0 / 0 / 0 / 1 / 0 / 2, `prior_day` 0 / 0 / 0 / 0 / 1 /
0 / 1, 4h and 1d none, in the same column order.

Full results: https://github.com/Replikanti/mie/issues/24#issuecomment-6269005686
