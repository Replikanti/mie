# #28 Order-flow interactions and counter-hypotheses — report

- Issue: #28. Pre-registered by [ADR-058](../adr/058-order-flow-conditional-studies.md)
  (accepted with this report).
- Run: 2026-10-30, once, with the inputs of
  [`docs/direction.md`](../direction.md) *Personal inputs*.
- Queries: [`028-order-flow-interactions.sql`](028-order-flow-interactions.sql),
  SHA-256 `dd32d605081d6c80992655e16f453d143ee4e3ba5b17f4bbe399fcee0e7144a1`.

This report records every result the pre-registered output holds. Null
results and `insufficient` cells are included. No cell is promoted: the
cells that read `hypothesis` or `counter` are handed to the Research Lab as
hypotheses (last section).

| Part | Holds |
|---|---|
| [2](028-order-flow-interactions/02-p1-buy.md) | P1-buy w=5m; P1-buy w=15m; P1-buy w=1h |
| [3](028-order-flow-interactions/03-p1-sell.md) | P1-sell w=5m; P1-sell w=15m; P1-sell w=1h |
| [4](028-order-flow-interactions/04-p2.md) | P2 w=5m; P2 w=15m; P2 w=1h |
| [5](028-order-flow-interactions/05-p3.md) | P3 w=5m; P3 w=15m; P3 w=1h |
| [6](028-order-flow-interactions/06-p4-a.md) | P4 trigger.failed_auction@1; P4 trigger.sfp.15m@1; P4 trigger.sfp.1h@1 |
| [7](028-order-flow-interactions/07-p4-b.md) | P4 trigger.sfp.4h@1; P4 trigger.sfp.1d@1 |
| [8](028-order-flow-interactions/08-p1-trig-sfp-multiplicity.md) | P1-trig trigger.effort_result.5m@1; P1-trig trigger.effort_result.15m@1; P1-trig trigger.effort_result.1h@1; P4 SFP cells: extreme_vs_opposite; Multiplicity |

## Summary

- **Readings beyond chance.** Of 100 primary cells, 62 hold enough
  independent units to be read (N). In 17 of them the interval of E excludes
  0 (K). If no effect existed, (1 − c)·N = 3.1 would be expected. Of 995
  split cells, 334 are read and 77 exclude 0, against 16.7 expected. By
  family, K is well above the chance expectation for P2 (primary 8 of 12
  against 0.6; split 58 of 125 against 6.3), for P1-sell (primary 3 of 12,
  all at 4h) and for P1-trig (primary 4 of 12). It is at about chance for
  P1-buy (1 of 12; split 4 of 62 against 3.1). P4 reads 0 of 11 primary
  cells (split 1 of 27 against 1.4). P3 has 3 primary cells large enough to
  read, and 1 of them excludes 0; none of its split cells can be read.
- **Direction.** Seven of P2's eight primary cells read `counter` at 5m–1h:
  after high effort with a large price response, the tilt toward the
  aggressor's barrier is below the time-standardized baseline's (E between
  −0.0072 and −0.0295). The eighth, w=1h at 4h, reads `hypothesis`
  (E 0.0449). P1-sell's three cells read `hypothesis` at 4h (E 0.0185,
  0.0505, 0.1055 for w = 5m, 15m, 1h): after absorbed selling, the tilt
  toward the barrier away from the aggressor is above the baseline's.
  P1-trig reads `hypothesis` for `trigger.effort_result.15m@1` at 1h and
  4h and `counter` for `trigger.effort_result.1h@1` at 5m and 15m.
- **No net taker edge at μ = 0.10 R.** Every effect read is far below the
  taker round trip in R at its horizon. The largest primary |E| is 0.1055
  (P1-sell w=1h at 4h), where the fee is 0.25 R. At 5m and 15m the fee
  (2.14 R and 1.12 R) exceeds the largest gross race outcome possible
  (+1 R). No 1d cell, the only horizon where the fee (0.09 R) is below μ,
  can be read on one year. So no cell, primary or split, implies a net
  taker edge of μ = 0.10 R. See *Effects against costs*.
- **Block sensitivity.** 3 primary cells and 12 split cells read
  differently with the 28-day block (listed below).
- **No FDR here.** K against (1 − c)·N is a count, not a test. The
  permutation null and the false-discovery-rate correction of
  `docs/direction.md` T3 belong to the Research Lab (#32).

## Dataset

The #12 development year, records = replay = 2025-10-01 … 2026-09-30
(`1759276800000..1790812800000` ms), dataset format 2 (ADR-058 D2), built
once with the ADR-057 D9 flags:

| Manifest line | Value |
|---|---|
| `content` | `5e8e17b071487d358cb163d1dffae15efeda2fc8aa0250a9b9c4096c2a07f94c` |
| `data` | `5d9e27f862ac54dd93cff904458e9ee92767d5105a9d13a144351cba069f224d` |
| `engine` | `4c844593779da2e3-1` |
| `sampling` | `conditional.sampling@1 2c71fff23e8b0415` |
| `labeling` | `conditional.labels@2 6f90bff079e746f2` |
| `code` | `git:b6485454e7609372203c17b0b27bd4513448f0e5` (clean) |

Excluded ranges: none. The calibration slice (2024-10-01 … 2024-12-31,
version `c20761ef7e96acd21e3f6dae04cb9f2f20efb34c058dda1e775264e608f892ac`)
lies in the hold-out year, outside the year read, so `MIE_STUDY_EXCLUDE`
was empty. The study read neither the hold-out store nor any live store
(ADR-058 D1); the two R0 live builds of the acceptance were compared byte
for byte and not queried. The tool asserted D1 (verify, provenance, the ADR-057
reconciliation counts, 3 × 561 695 effort rows, 0 twin mismatches) before
it printed anything.

## Commands and inputs

From main `b648545`, clean. Binaries: `cargo build --release -p mie-cli`
and `cargo test --release -p mie-cli --test outcome_views --test
order_flow_study --no-run`. Each step ran under an 8 GB memory cap, one
after another:

```sh
mie conditional build --config <archive config> --source archive \
    --streams aggTrades,metrics --trade-correction fold \
    --from 2025-10-01 --to 2026-09-30 --out <year>
mie conditional build --config <R0 live config> --source live \
    --from 1792191366185 --to 1792315774245 --out <live 1>   # and <live 2>
mie conditional verify <year>    # and <live 1>, <live 2>
MIE_OUTCOME_DATASET=<year> \
    cargo test --release -p mie-cli --test outcome_views \
    measure_outcome_views -- --ignored --exact --nocapture
MIE_OUTCOME_DATASET=<year> MIE_STUDY_CONFIDENCE=0.95 MIE_STUDY_MU=0.10 \
    MIE_STUDY_FEE_BPS=10 MIE_STUDY_EXCLUDE= \
    cargo test --release -p mie-cli --test order_flow_study \
    measure_order_flow_study -- --ignored --exact --nocapture
```

| Input | Value | Source |
|---|---|---|
| Confidence level c | 0.95 | `docs/direction.md` *Personal inputs* |
| μ | 0.10 R | `docs/direction.md` *Personal inputs* |
| z = Φ⁻¹((1 + c)/2) | 1.959964 | ADR-058 D6 |
| n_min = ⌈(z/μ)²⌉ | 385 | ADR-058 D6 (T1 with σ ≤ 1) |
| Fee | 10 bps round trip (Binance USDⓈ-M VIP 0, taker on both sides) | `docs/direction.md` *Personal inputs* |
| Resamples, blocks, seed | 10 000; 56 days (28-day sensitivity); 28 | ADR-058 D5 |

Deviations from ADR-058: none. The build, verification and determinism
facts, and why the run's commit is `b648545`, are in ADR-058
*Acceptance*. `measure_order_flow_study` ran 1:18.61 (m:ss), peak RSS
1.7 GB.

## Reading note: units against n_min

A cell is read only when its independent units reach n_min = 385
(ADR-058 D6). Units are episodes thinned so that the counted races at
horizon H do not overlap, so one year caps them at its count of disjoint
windows: 105 120 / 35 040 / 8 760 / 2 190 / 365 at 5m / 15m / 1h / 4h /
1d. With 365 < 385, every 1d cell reads `insufficient` by construction.
At 4h a cell needs units in 385 of the 2 190 windows (17.6 %), so most
4h split cells read `insufficient` too. Episode counts bound P3 and P4
further: P3 with w = 15m and 1h has 294 and 211 episodes, and
`trigger.sfp.4h@1` and `trigger.sfp.1d@1` have 203 and 35, so none of
these cells can be read at any horizon. This follows from n_min and one
year of data, as ADR-058 D6 states; it is not a failure of the study. The
shares, E and the interval of an `insufficient` cell are printed but not
read.

Cells counted: 38 of 100 primary cells and 661 of 995 split cells read
`insufficient`. The split tables include the zero-member rows (`not_ready`
location and `flat` CVD, every one with n = 0 and reading `insufficient
(undefined 10000)`); they are kept as printed. Exclusions before any race:
1 445 / 1 455 / 1 500 baseline records whose 5m / 15m / 1h effort window
was not ready (the warm-up at the start of the year); no record had
incomplete coverage. A few P4 split and primary cells drop 1–2 members
whose stratum held no baseline race (column `dropped`).

## Effects against costs

The fee column is the taker round trip in R at the baseline's median
barrier half-width (ADR-058 D9; barrier widths only, no race read). On
the symmetric barriers the gross outcome per race in R is T, and the
effect against the baseline is E = T − T_b. Over the cells that were read
(not `insufficient`):

| H | fee (R) | read primary | largest primary \|E\| | largest primary \|T\| | read split | largest split \|E\| | largest split \|T\| |
|---|--:|--:|--:|--:|--:|--:|--:|
| 5m | 2.14 | 16 | 0.0357 | 0.0356 | 90 | 0.0732 | 0.0796 |
| 15m | 1.12 | 16 | 0.0351 | 0.0288 | 90 | 0.0681 | 0.0709 |
| 1h | 0.52 | 16 | 0.0718 | 0.0872 | 88 | 0.0878 | 0.1069 |
| 4h | 0.25 | 14 | 0.1055 | 0.0955 | 66 | 0.1161 | 0.1061 |
| 1d | 0.09 | 0 | – | – | 0 | – | – |

A net taker edge of μ needs a gross outcome of at least fee + μ per race:
0.35 R at 4h and 0.62 R at 1h, more than 1 R at 5m and 15m, which no race
outcome can reach. The largest gross |T| read is 0.1069. So no cell read
here implies a net taker edge at μ = 0.10 R, at any horizon. Net outcomes
(fees, slippage, funding) are the Research Lab's (#30, #32, #33); this
table only bounds them.

## Multiplicity

Transcribed from the tool's output below (*Multiplicity*). N counts only
the cells that were read; `insufficient` cells are not in N.

| family | cells | read (N) | intervals excluding 0 (K) | expected by chance (1 − c)·N |
|---|---|--:|--:|--:|
| P1-buy | primary | 12 | 1 | 0.6 |
| P1-buy | secondary | 62 | 4 | 3.1 |
| P1-sell | primary | 12 | 3 | 0.6 |
| P1-sell | secondary | 65 | 7 | 3.3 |
| P2 | primary | 12 | 8 | 0.6 |
| P2 | secondary | 125 | 58 | 6.3 |
| P3 | primary | 3 | 1 | 0.2 |
| P3 | secondary | 0 | 0 | 0.0 |
| P4 | primary | 11 | 0 | 0.6 |
| P4 | secondary | 27 | 1 | 1.4 |
| P1-trig | primary | 12 | 4 | 0.6 |
| P1-trig | secondary | 55 | 7 | 2.8 |

Split cells are subsets of their population and overlap each other (a
record in two location bins is in both cells), so the split lines are not
independent counts. No permutation null or FDR is applied here (ADR-058
D7).

## Block-sensitive cells

Cells whose reading changes with the 28-day block (ADR-058 D7), as
printed:

| population | table | split | H | units | E | interval (56 d) | reading |
|---|---|---|---|--:|--:|---|---|
| P1-buy w=5m | by regime | low | 5m | 1561 | 0.0266 | [0.0018, 0.0559] | hypothesis (block-sensitive (28d: inconclusive)) |
| P1-buy w=1h | by location | neither | 1h | 692 | 0.0613 | [0.0001, 0.1145] | hypothesis (block-sensitive (28d: inconclusive)) |
| P1-sell w=15m | by cvd | with | 4h | 785 | 0.0428 | [0.0002, 0.0854] | hypothesis (block-sensitive (28d: inconclusive)) |
| P2 w=5m | primary | all | 1h | 5362 | -0.0072 | [-0.0207, -0.0001] | counter (block-sensitive (28d: inconclusive)) |
| P2 w=5m | by regime | low | 5m | 4103 | -0.0238 | [-0.0569, 0.0035] | inconclusive (block-sensitive (28d: counter)) |
| P2 w=5m | by location | value_edge | 5m | 2397 | -0.0253 | [-0.0493, -0.0031] | counter (block-sensitive (28d: inconclusive)) |
| P2 w=5m | by location | structural_extreme | 1h | 1024 | 0.0844 | [0.0132, 0.1499] | hypothesis (block-sensitive (28d: inconclusive)) |
| P2 w=5m | by side | sell | 15m | 6989 | -0.0106 | [-0.0234, -0.0013] | counter (block-sensitive (28d: inconclusive)) |
| P2 w=15m | by location | structural_extreme | 1h | 722 | 0.0878 | [0.0085, 0.1511] | hypothesis (block-sensitive (28d: inconclusive)) |
| P2 w=15m | by cvd | with | 5m | 3893 | -0.0150 | [-0.0355, 0.0001] | inconclusive (block-sensitive (28d: counter)) |
| P2 w=15m | by cvd | with | 1h | 2910 | -0.0091 | [-0.0287, 0.0006] | inconclusive (block-sensitive (28d: counter)) |
| P2 w=1h | by regime | medium | 5m | 598 | -0.0120 | [-0.0413, 0.0005] | inconclusive (block-sensitive (28d: counter)) |
| P2 w=1h | by location | value_edge | 1h | 561 | -0.0436 | [-0.0957, -0.0003] | counter (block-sensitive (28d: inconclusive)) |
| P3 w=5m | primary | all | 15m | 440 | -0.0314 | [-0.0602, -0.0049] | counter (block-sensitive (28d: inconclusive)) |
| P1-trig trigger.effort_result.1h@1 | primary | all | 15m | 1305 | -0.0264 | [-0.0560, -0.0003] | counter (block-sensitive (28d: inconclusive)) |

Two kinds appear: 11 cells whose 56-day interval excludes 0 read
`inconclusive` with 28-day blocks (3 primary, 8 split), and 4 P2 split
cells that read `inconclusive` with 56-day blocks read `counter` with
28-day blocks.

## Hypotheses handed to the Research Lab

For #30 (walk-forward) and #32 (T3: permutation null and FDR). These are
the cells whose 56-day interval excludes 0. Each is a hypothesis with its
gross effect E against the time-standardized baseline; none is promoted,
none is net of costs, and none has passed T3. The Research Lab tests them
on data this study did not read (the hold-out from 2025-01-01 and live
data). Cells marked block-sensitive carry that flag.

### Primary cells (17)

| population | H | n | episodes | units | E | interval | reading |
|---|---|--:|--:|--:|--:|---|---|
| P1-buy w=1h | 1h | 9702 | 720 | 720 | 0.0718 | [0.0105, 0.1203] | hypothesis |
| P1-sell w=5m | 4h | 13147 | 6242 | 1490 | 0.0185 | [0.0017, 0.0345] | hypothesis |
| P1-sell w=15m | 4h | 11931 | 2604 | 1119 | 0.0505 | [0.0067, 0.0910] | hypothesis |
| P1-sell w=1h | 4h | 11003 | 798 | 599 | 0.1055 | [0.0562, 0.1552] | hypothesis |
| P2 w=5m | 5m | 56318 | 15033 | 14866 | -0.0295 | [-0.0473, -0.0144] | counter |
| P2 w=5m | 15m | 56318 | 15033 | 11119 | -0.0165 | [-0.0284, -0.0070] | counter |
| P2 w=5m | 1h | 56317 | 15032 | 5362 | -0.0072 | [-0.0207, -0.0001] | counter (block-sensitive (28d: inconclusive)) |
| P2 w=15m | 5m | 58785 | 5569 | 5569 | -0.0176 | [-0.0388, -0.0021] | counter |
| P2 w=15m | 15m | 58785 | 5569 | 5551 | -0.0132 | [-0.0313, -0.0008] | counter |
| P2 w=1h | 5m | 61163 | 1610 | 1610 | -0.0163 | [-0.0299, -0.0060] | counter |
| P2 w=1h | 15m | 61163 | 1610 | 1610 | -0.0131 | [-0.0334, -0.0003] | counter |
| P2 w=1h | 4h | 61033 | 1606 | 1078 | 0.0449 | [0.0130, 0.0676] | hypothesis |
| P3 w=5m | 15m | 2273 | 447 | 440 | -0.0314 | [-0.0602, -0.0049] | counter (block-sensitive (28d: inconclusive)) |
| P1-trig trigger.effort_result.15m@1 | 1h | 7496 | 4388 | 2930 | 0.0231 | [0.0071, 0.0435] | hypothesis |
| P1-trig trigger.effort_result.15m@1 | 4h | 7478 | 4378 | 1382 | 0.0307 | [0.0112, 0.0527] | hypothesis |
| P1-trig trigger.effort_result.1h@1 | 5m | 3738 | 1305 | 1305 | -0.0357 | [-0.0674, -0.0058] | counter |
| P1-trig trigger.effort_result.1h@1 | 15m | 3738 | 1305 | 1305 | -0.0264 | [-0.0560, -0.0003] | counter (block-sensitive (28d: inconclusive)) |

### Split cells (77)

| population | split | value | H | n | episodes | units | E | interval | reading |
|---|---|---|---|--:|--:|--:|--:|---|---|
| P1-buy w=5m | regime | low | 5m | 3218 | 1566 | 1561 | 0.0266 | [0.0018, 0.0559] | hypothesis (block-sensitive (28d: inconclusive)) |
| P1-buy w=5m | regime | low | 4h | 3218 | 1566 | 462 | 0.0664 | [0.0302, 0.0949] | hypothesis |
| P1-buy w=15m | regime | high | 15m | 2447 | 520 | 520 | 0.0646 | [0.0013, 0.1417] | hypothesis |
| P1-buy w=1h | location | neither | 1h | 8764 | 692 | 692 | 0.0613 | [0.0001, 0.1145] | hypothesis (block-sensitive (28d: inconclusive)) |
| P1-sell w=5m | location | neither | 4h | 11578 | 5644 | 1436 | 0.0252 | [0.0050, 0.0450] | hypothesis |
| P1-sell w=15m | regime | low | 15m | 3399 | 732 | 731 | 0.0681 | [0.0055, 0.1414] | hypothesis |
| P1-sell w=15m | regime | low | 1h | 3399 | 732 | 579 | 0.0739 | [0.0066, 0.1458] | hypothesis |
| P1-sell w=15m | location | neither | 4h | 10578 | 2421 | 1075 | 0.0540 | [0.0074, 0.0977] | hypothesis |
| P1-sell w=15m | cvd | with | 4h | 8038 | 1724 | 785 | 0.0428 | [0.0002, 0.0854] | hypothesis (block-sensitive (28d: inconclusive)) |
| P1-sell w=1h | location | neither | 4h | 9759 | 765 | 586 | 0.1023 | [0.0448, 0.1624] | hypothesis |
| P1-sell w=1h | cvd | with | 4h | 8464 | 599 | 458 | 0.1161 | [0.0541, 0.1863] | hypothesis |
| P2 w=5m | regime | low | 15m | 15648 | 4153 | 3107 | -0.0152 | [-0.0392, -0.0028] | counter |
| P2 w=5m | regime | medium | 5m | 16186 | 4316 | 4261 | -0.0242 | [-0.0438, -0.0122] | counter |
| P2 w=5m | regime | medium | 1h | 16186 | 4316 | 1571 | -0.0162 | [-0.0443, -0.0072] | counter |
| P2 w=5m | regime | high | 5m | 10680 | 2963 | 2938 | -0.0437 | [-0.0662, -0.0264] | counter |
| P2 w=5m | regime | high | 15m | 10680 | 2963 | 2222 | -0.0263 | [-0.0550, -0.0105] | counter |
| P2 w=5m | regime | high | 1h | 10679 | 2962 | 1136 | -0.0186 | [-0.0508, -0.0077] | counter |
| P2 w=5m | regime | high | 4h | 10677 | 2961 | 506 | -0.0445 | [-0.0805, -0.0340] | counter |
| P2 w=5m | regime | extreme | 5m | 12534 | 3450 | 3416 | -0.0606 | [-0.0825, -0.0460] | counter |
| P2 w=5m | regime | extreme | 15m | 12534 | 3450 | 2548 | -0.0509 | [-0.0759, -0.0428] | counter |
| P2 w=5m | regime | extreme | 1h | 12534 | 3450 | 1274 | -0.0469 | [-0.0863, -0.0356] | counter |
| P2 w=5m | regime | extreme | 4h | 12534 | 3450 | 489 | -0.0517 | [-0.0938, -0.0337] | counter |
| P2 w=5m | location | value_edge | 5m | 5176 | 2403 | 2397 | -0.0253 | [-0.0493, -0.0031] | counter (block-sensitive (28d: inconclusive)) |
| P2 w=5m | location | structural_extreme | 1h | 1860 | 1214 | 1024 | 0.0844 | [0.0132, 0.1499] | hypothesis (block-sensitive (28d: inconclusive)) |
| P2 w=5m | location | neither | 5m | 49625 | 13846 | 13717 | -0.0314 | [-0.0486, -0.0165] | counter |
| P2 w=5m | location | neither | 15m | 49625 | 13846 | 10425 | -0.0190 | [-0.0307, -0.0098] | counter |
| P2 w=5m | location | neither | 1h | 49624 | 13845 | 5135 | -0.0102 | [-0.0246, -0.0028] | counter |
| P2 w=5m | side | buy | 5m | 27934 | 8462 | 8448 | -0.0354 | [-0.0556, -0.0166] | counter |
| P2 w=5m | side | buy | 15m | 27934 | 8462 | 7075 | -0.0225 | [-0.0389, -0.0094] | counter |
| P2 w=5m | side | sell | 5m | 28384 | 8377 | 8359 | -0.0237 | [-0.0413, -0.0092] | counter |
| P2 w=5m | side | sell | 15m | 28384 | 8377 | 6989 | -0.0106 | [-0.0234, -0.0013] | counter (block-sensitive (28d: inconclusive)) |
| P2 w=5m | cvd | with | 5m | 32231 | 9227 | 9199 | -0.0284 | [-0.0478, -0.0134] | counter |
| P2 w=5m | cvd | with | 15m | 32231 | 9227 | 7597 | -0.0147 | [-0.0312, -0.0022] | counter |
| P2 w=5m | cvd | against | 5m | 24087 | 7850 | 7841 | -0.0310 | [-0.0486, -0.0144] | counter |
| P2 w=5m | cvd | against | 15m | 24087 | 7850 | 6643 | -0.0190 | [-0.0327, -0.0069] | counter |
| P2 w=15m | regime | low | 5m | 16798 | 1606 | 1606 | -0.0243 | [-0.0550, -0.0062] | counter |
| P2 w=15m | regime | low | 15m | 16798 | 1606 | 1598 | -0.0225 | [-0.0527, -0.0083] | counter |
| P2 w=15m | regime | high | 5m | 10931 | 1171 | 1171 | -0.0256 | [-0.0486, -0.0172] | counter |
| P2 w=15m | regime | high | 15m | 10931 | 1171 | 1168 | -0.0292 | [-0.0599, -0.0204] | counter |
| P2 w=15m | regime | high | 1h | 10931 | 1171 | 800 | -0.0403 | [-0.0865, -0.0228] | counter |
| P2 w=15m | regime | high | 4h | 10931 | 1171 | 438 | -0.0729 | [-0.1253, -0.0524] | counter |
| P2 w=15m | regime | extreme | 5m | 12945 | 1286 | 1286 | -0.0459 | [-0.0841, -0.0226] | counter |
| P2 w=15m | regime | extreme | 15m | 12945 | 1286 | 1284 | -0.0413 | [-0.0853, -0.0278] | counter |
| P2 w=15m | regime | extreme | 1h | 12945 | 1286 | 890 | -0.0469 | [-0.1038, -0.0358] | counter |
| P2 w=15m | regime | extreme | 4h | 12945 | 1286 | 421 | -0.0495 | [-0.1064, -0.0292] | counter |
| P2 w=15m | location | structural_extreme | 1h | 1468 | 772 | 722 | 0.0878 | [0.0085, 0.1511] | hypothesis (block-sensitive (28d: inconclusive)) |
| P2 w=15m | location | neither | 5m | 52375 | 5284 | 5284 | -0.0215 | [-0.0413, -0.0075] | counter |
| P2 w=15m | location | neither | 15m | 52375 | 5284 | 5271 | -0.0168 | [-0.0348, -0.0050] | counter |
| P2 w=15m | location | neither | 1h | 52375 | 5284 | 3577 | -0.0111 | [-0.0293, -0.0013] | counter |
| P2 w=15m | side | buy | 5m | 28882 | 3377 | 3377 | -0.0274 | [-0.0482, -0.0125] | counter |
| P2 w=15m | side | buy | 15m | 28882 | 3377 | 3375 | -0.0235 | [-0.0394, -0.0137] | counter |
| P2 w=15m | cvd | with | 15m | 37781 | 3893 | 3886 | -0.0138 | [-0.0323, -0.0017] | counter |
| P2 w=15m | cvd | against | 5m | 21004 | 2979 | 2979 | -0.0221 | [-0.0466, -0.0038] | counter |
| P2 w=1h | regime | low | 5m | 17461 | 509 | 509 | -0.0225 | [-0.0535, -0.0049] | counter |
| P2 w=1h | regime | low | 15m | 17461 | 509 | 509 | -0.0354 | [-0.0765, -0.0126] | counter |
| P2 w=1h | regime | low | 1h | 17461 | 509 | 509 | -0.0333 | [-0.0824, -0.0119] | counter |
| P2 w=1h | regime | medium | 15m | 16910 | 598 | 598 | -0.0139 | [-0.0453, -0.0020] | counter |
| P2 w=1h | regime | high | 5m | 11649 | 426 | 426 | -0.0192 | [-0.0460, -0.0065] | counter |
| P2 w=1h | regime | high | 15m | 11649 | 426 | 426 | -0.0216 | [-0.0618, -0.0032] | counter |
| P2 w=1h | regime | high | 1h | 11649 | 426 | 426 | -0.0244 | [-0.0761, -0.0034] | counter |
| P2 w=1h | regime | extreme | 5m | 13829 | 428 | 428 | -0.0309 | [-0.0585, -0.0148] | counter |
| P2 w=1h | location | value_edge | 1h | 5050 | 561 | 561 | -0.0436 | [-0.0957, -0.0003] | counter (block-sensitive (28d: inconclusive)) |
| P2 w=1h | location | neither | 5m | 55363 | 1567 | 1567 | -0.0160 | [-0.0298, -0.0050] | counter |
| P2 w=1h | location | neither | 4h | 55234 | 1563 | 1055 | 0.0456 | [0.0135, 0.0696] | hypothesis |
| P2 w=1h | side | buy | 5m | 29130 | 1020 | 1020 | -0.0240 | [-0.0420, -0.0081] | counter |
| P2 w=1h | side | buy | 15m | 29130 | 1020 | 1020 | -0.0236 | [-0.0519, -0.0020] | counter |
| P2 w=1h | side | buy | 4h | 29031 | 1017 | 775 | 0.0514 | [0.0037, 0.0887] | hypothesis |
| P2 w=1h | cvd | with | 5m | 47669 | 1331 | 1331 | -0.0143 | [-0.0269, -0.0052] | counter |
| P2 w=1h | cvd | with | 4h | 47565 | 1327 | 959 | 0.0533 | [0.0210, 0.0774] | hypothesis |
| P4 trigger.sfp.15m@1 | regime | medium | 4h | 1264 | 973 | 465 | -0.0697 | [-0.1094, -0.0245] | counter |
| P1-trig trigger.effort_result.5m@1 | regime | medium | 15m | 4024 | 3308 | 2487 | 0.0279 | [0.0090, 0.0521] | hypothesis |
| P1-trig trigger.effort_result.5m@1 | regime | high | 4h | 2599 | 2140 | 465 | 0.0488 | [0.0097, 0.0898] | hypothesis |
| P1-trig trigger.effort_result.15m@1 | regime | low | 1h | 2174 | 1286 | 885 | 0.0753 | [0.0376, 0.1273] | hypothesis |
| P1-trig trigger.effort_result.15m@1 | location | neither | 1h | 6649 | 4000 | 2733 | 0.0269 | [0.0090, 0.0484] | hypothesis |
| P1-trig trigger.effort_result.15m@1 | location | neither | 4h | 6633 | 3990 | 1332 | 0.0306 | [0.0107, 0.0515] | hypothesis |
| P1-trig trigger.effort_result.1h@1 | location | neither | 5m | 3326 | 1220 | 1220 | -0.0472 | [-0.0786, -0.0158] | counter |
| P1-trig trigger.effort_result.1h@1 | location | neither | 15m | 3326 | 1220 | 1220 | -0.0349 | [-0.0668, -0.0085] | counter |

Not handed on: the long horizons. Every 1d cell and most 4h split cells
are `insufficient` on one year, and P3 (w = 15m, 1h), `trigger.sfp.4h@1`
and `trigger.sfp.1d@1` cannot be read at all. They need more data than
one year, not another reading of this one.

## Results: the tool's output

The output of `measure_order_flow_study`, transcribed from its first line
to its multiplicity table, with every heading two levels lower and runs of
blank lines collapsed: no row is dropped and no value is rounded or
re-derived. Columns (ADR-058 D9): `n` the members whose race at H ran (hypothesis, counter or
neither barrier first); `censored` and `unavailable` the members whose
race did not run; `dropped` the members with no baseline race in their
stratum (none of these three is in `n`); `episodes`, `units` (D6); `P_h`, `P_c`, `P_n` the hypothesis,
counter and neither shares; `T = P_h − P_c`; `T_b` the standardized
baseline tilt; `E = T − T_b` with its 56-day interval at c; the reading
(D7) and its flags. The hypothesis and counter-hypothesis of each pair are
those of ADR-058 D3.

### Order-flow interaction study (#28, ADR-058)

dataset content 5e8e17b071487d358cb163d1dffae15efeda2fc8aa0250a9b9c4096c2a07f94c, data 5d9e27f862ac54dd93cff904458e9ee92767d5105a9d13a144351cba069f224d, engine 4c844593779da2e3-1, conditional.sampling@1 2c71fff23e8b0415, conditional.labels@2 6f90bff079e746f2, code git:b6485454e7609372203c17b0b27bd4513448f0e5
queries docs/research/028-order-flow-interactions.sql sha256 dd32d605081d6c80992655e16f453d143ee4e3ba5b17f4bbe399fcee0e7144a1
excluded none; twin mismatches 0

#### Inputs

c = 0.95, μ = 0.1 R, z = 1.959964, n_min = 385; fee 10 bps round trip; 10000 resamples, blocks 56 and 28 days, seed 28; 365 baseline days.

#### Horizons

| H | baselines with barriers | median half-width (bps) | fee (R) | disjoint windows in the days read |
|---|--:|--:|--:|--:|
| 5m | 525525 | 4.68 | 2.14 | 105120 |
| 15m | 525375 | 8.93 | 1.12 | 35040 |
| 1h | 524700 | 19.13 | 0.52 | 8760 |
| 4h | 522000 | 39.36 | 0.25 | 2190 |
| 1d | 504000 | 109.55 | 0.09 | 365 |

#### Exclusions before any race is read

| universe | window | trigger | records | effort not ready | incomplete coverage | no failed side |
|---|---|---|--:|--:|--:|--:|
| P1-trig | 5m | trigger.effort_result.5m@1 | 12952 | 0 | 0 | 0 |
| P1-trig | 15m | trigger.effort_result.15m@1 | 7496 | 0 | 0 | 0 |
| P1-trig | 1h | trigger.effort_result.1h@1 | 3738 | 0 | 0 | 0 |
| P4 | – | trigger.failed_auction@1 | 697 | 0 | 0 | 0 |
| P4 | – | trigger.sfp.15m@1 | 4267 | 0 | 0 | 0 |
| P4 | – | trigger.sfp.1d@1 | 44 | 0 | 0 | 0 |
| P4 | – | trigger.sfp.1h@1 | 1063 | 0 | 0 | 0 |
| P4 | – | trigger.sfp.4h@1 | 257 | 0 | 0 | 0 |
| baseline | 5m | – | 525599 | 1445 | 0 | 0 |
| baseline | 15m | – | 525599 | 1455 | 0 | 0 |
| baseline | 1h | – | 525599 | 1500 | 0 | 0 |

Part 2, moved unchanged: [P1-buy w=5m; P1-buy w=15m; P1-buy w=1h](028-order-flow-interactions/02-p1-buy.md).

Part 3, moved unchanged: [P1-sell w=5m; P1-sell w=15m; P1-sell w=1h](028-order-flow-interactions/03-p1-sell.md).

Part 4, moved unchanged: [P2 w=5m; P2 w=15m; P2 w=1h](028-order-flow-interactions/04-p2.md).

Part 5, moved unchanged: [P3 w=5m; P3 w=15m; P3 w=1h](028-order-flow-interactions/05-p3.md).

Part 6, moved unchanged: [P4 trigger.failed_auction@1; P4 trigger.sfp.15m@1; P4 trigger.sfp.1h@1](028-order-flow-interactions/06-p4-a.md).

Part 7, moved unchanged: [P4 trigger.sfp.4h@1; P4 trigger.sfp.1d@1](028-order-flow-interactions/07-p4-b.md).

Part 8, moved unchanged: [P1-trig trigger.effort_result.5m@1; P1-trig trigger.effort_result.15m@1; P1-trig trigger.effort_result.1h@1; P4 SFP cells: extreme_vs_opposite; Multiplicity](028-order-flow-interactions/08-p1-trig-sfp-multiplicity.md).
