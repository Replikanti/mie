# [ADR-051](../051-order-flow-candidates.md), part 3: D8. Where each number comes from; D9. The R1b revision and the hold-out year (#124)

### D8. Where each number comes from

| Number | Reason | Kind |
|---|---|---|
| Divergence timeframes 15m, 1h, 4h, 1d | Swings exist only on the structure timeframes (ADR-037 D1) | derivation |
| Effort windows 5m, 15m, 1h | The aggression windows ADR-035 built for this judgment; a new horizon is a new id | inherited input, own reason |
| OI point age at an anchor ≤ 360 000 ms | One grid interval plus the 60 s lag `derivatives.oi.5m@1` accepts (ADR-042 D2); less loses healthy live anchors, more reads an outage's stale point | derivation |
| Ring of 4 closed-bar records | `SWING_BARS + 1`: the swing bar is exactly `SWING_BARS` bars before the confirming one (ADR-031, ADR-037 D3) | derivation |
| R1b before R1 | `q_hi` names a tail only under a fixed `B` | derivation |
| `B` ∈ {60, 240, 1440} | The 1h, 4h and 1d bar spans in one-minute evaluations; 1440 is the shortest baseline holding every UTC hour | derivation; **`B` = 1 440, fixed by R1b on the hold-out year (D9 item 11)** |
| `B_ref` 10 080 | One week: every hour 7×, every weekday once; the longest baseline in the grid | derivation |
| R1b's 24 UTC hours | The daily activity cycle's resolution; M2 counts by them | judgment |
| R1b's statistic: Pearson X² of the 2 × 24 table (`B`, reference) × hour | The count-weighted test of "the same hour profile, up to scale"; the hour's level cancels in the split, and each hour weighs by its count (M2's coefficient of variation did not, D9) | derivation |
| 23 degrees of freedom | (2 − 1) baselines × (24 − 1) hours | derivation |
| Critical value χ²₂₃(1 − 0.05/k): 35.172 at k = 1, 46.258 at k = 18 | The χ²₂₃ quantile at the Bonferroni-split family level | derivation |
| Evaluability: no expected count below 1, at most 9 of 48 below 5 | Cochran's rule (1954): where X²'s χ² tail can be trusted; 9 is the largest count ≤ 20 % of 48. Looser lets the tail error flip a verdict at α/k; stricter (all ≥ 5) carves out M2's failing combination and stops R1b for want of data | published rule + what breaks |
| Pearson's X² rather than G | X² follows χ² more closely at small expected counts (Larntz 1978; Koehler and Larntz 1980); G gives p 0.00087 where X² gives 0.0097 on a #12-year table, either side of α/k | published comparison |
| 5 % family level, k ≤ 18 | Bonferroni over at most 3 windows × 6 `q` evaluable combinations, so a `B` that ranks like the reference fails anywhere in a half at most 5 % of the time; the same level as `n_min`'s 1.96, so both rules share one error rate. 1 % lets a distorting `B` pass more often; 10 % stops R1b for nothing one time in ten | derivation + shared level |
| `q_hi` grid {0.80 … 0.99} | Tail roughly halved per step; finer would fit the sample | judgment + derivation; **`q_hi` = 0.800, fixed by R1 at `B` = 1 440 on the hold-out year (D9 item 11)** |
| `n_min` 97 | 1.96² · 0.25 / 0.10² = 96.04 in the regime × location cells #28 estimates | derivation from the 10 pp judgment |
| 10 pp half-width | The coarsest contrast worth testing against the baseline | judgment |
| Three location bins | The two location factors #28 names plus the remainder | derivation from #28's scope |
| Minimum-cell rule | Pool labels (keeps the location contrast), else unpowered; `neither` stops | derivation |
| The median for "little progress" | The parameter-free "less than a typical window" | derivation |
| 5 min offset, 65 min extreme window | Disjoint expansion and decay; 60 + 5 | derivation |
| 6 bps at the extreme | One ordinary minute's move (ADR-044 M1 first-half p75 5.93 bps) | measurement + own reason |
| 5 bps absorption band | ADR-043 D8's cluster band, ≥ 90 % available; 1 bps holds only 42–68 levels | inherited band, own reason |
| Replenishment `added ≥ filled` | "At least as much came back"; any other ratio is tuned | derivation |
| Absorption needs `filled > 0` | No aggression, nothing absorbed; a depth outage reads `added = filled = 0`. Skipping every `feed_gap` window instead drops close to 30 % of 1h evaluations (4 depth desyncs × 60 of 821 minutes, ADR-038) | derivation |
| Exhaustion evaluates at 6 of 6 samples, checked | A multi-minute close reaches the expansion at the second sample; less than 6 is a value on an undeclared warm-up | derivation |
| Halves split 2025-04-01 12:00 UTC | The measurement year's midpoint: two equal halves of the 365-day window | derivation |
| Measurement year 2024-10-01 … 2025-09-30 | The most recent year no run, fixture or constant had read (attested on #124), with the development year's 365 days, so the per-half counts the evaluability rule and R1's floor of 97 depend on are at the scale those rules were written for | derivation, with an attestation |
| 730 expected files | 365 days × 2 streams (`aggTrades`, `metrics`) | derivation |

### D9. The R1b revision and the hold-out year (#124)

1. **The M2 result is a valid STOP.** The M2 run of the measurement tool
   on the #12 year (2025-10-01 … 2026-09-30, [result on #22](https://github.com/Replikanti/mie/issues/22#issuecomment-6132263629))
   reproduced the engine with 0 mismatches (R0) and stopped R1b by its own
   rule: `B` = 1440 failed on the second half. Under the statistic M2 ran
   (the coefficient of variation `U_B` of the 24 ratios `n_B(h)/n_ref(h)`
   against `c_k · σ0`):

   | B | first half | second half |
   |---|---|---|
   | 60 | FAIL | FAIL |
   | 240 | FAIL | FAIL |
   | 1440 | PASS (k = 13) | FAIL (k = 14) |

   `B` = 1440's second half failed on one combination, 1h at q = 0.950:
   `U_B` = 1.0472 against `c_k · σ0` = 1.4046 × 0.5374 = 0.755. Its hour
   tables, UTC hours 0–23:

   - `n_B`: 5, 19, 8, 4, 13, 6, 12, 9, 9, 7, 5, 21, 6, 23, 29, 30, 39, 13,
     13, 16, 8, 12, 8, 12 (327 episodes);
   - `n_ref`: 3, 14, 8, 3, 3, 6, 12, 1, 4, 8, 5, 24, 8, 20, 24, 27, 19, 11,
     12, 11, 11, 8, 13, 2 (257 episodes).

   The failure is not a 13–16 UTC shift. Split by hour, the squared
   deviations of the ratios from their mean of 1.86 (which make `U_B²`)
   come from:

   - UTC 7, 9 against 1 (ratio 9.0): 59 %;
   - UTC 23, 12 against 2 (ratio 6.0): 20 %;
   - UTC 4, 13 against 3 (ratio 4.33): 7 %;
   - UTC 13–16, 23, 29, 30 and 39 against 20, 24, 27 and 19 (ratios 1.15,
     1.21, 1.11 and 2.05): 1.7 % together.

   The busy hours are busy for both baselines, so their ratio stays near
   the mean. The coefficient of variation gave every hour the same weight
   whatever its count (hour 7 holds 10 episodes, hour 16 holds 58), and a
   ratio of Poisson counts with a denominator of 1–3 is heavy-tailed, so
   `σ0`'s χ² scaling did not hold there: one sparse hour decided the
   verdict.
2. **No carve-out.** The failing combination stays in the test. Under the
   revised statistic (D5) it is evaluable: 6 of its 48 expected counts are
   below 5 and none is below 1.
3. **Where the revision came from.** The revised statistic was chosen on
   the #12 year only, after that year's result was seen. That year is the
   development year from here on and carries no evidential weight for the
   revision.
4. **Attestation.** No run, fixture or constant of #22 read 2024-10-01 …
   2025-09-30 before this revision; the check is posted on #124. The
   repository's only market data from before 2025-10 is the ATR reference
   fixture, which covers 2024-07-01 … 2024-08-31.
5. **The measurement year is 2024-10-01 … 2025-09-30.**
   - *Why this year:* no run, fixture or constant has read it. It has the
     same 365 days as the development year, so the per-half counts that
     the evaluability rule and R1's floor of 97 depend on are at the scale
     those rules were written for. It is also the most recent untouched
     year, the closest to the market the constants will run on.
   - *What breaks otherwise:* a shorter window makes more combinations
     non-evaluable and more R1 cells non-servable. An older year is just as
     untouched but further from the live market. Two years double the
     import and the replay and mix more regimes.
6. **Data.** `aggTrades` and `metrics` only, imported with
   `mie archive-import` (ADR-034). No `trades`, so the fold (ADR-050, D8
   default) leaves every day unchecked and delivers the aggregates as
   published.
   - *Why no `trades`:* R1b compares two baselines on one tape. The
     omission the fold repairs was measured on the #12 year at no more than
     478 uncovered trades a day (ADR-047), against about 1.65 M aggregates a
     day (603 218 226 rows over 365 days, `docs/data-availability.md`),
     which cannot move that comparison. R1's counts move only through the
     rare rising edge such a trade flips. A year of `trades` costs about
     23–29 GB stored (ADR-050's 16–20 GB per 252 days, scaled to 365) and
     hours of download.
   - The fold report's unchecked line is recorded with the result.
7. **Pre-measurement stop rules.** Any one of these stops the process and
   is reported on #124 and #22. The window is never shifted, shortened or
   filled.
   - a missing `aggTrades` or `metrics` daily file in the coverage probe
     (730 files expected: 365 days × 2 streams);
   - a file the importer rejects;
   - a trade-id break in `aggTrades` reported by `mie archive-verify`;
   - any other `mie archive-verify` failure over the window: a normalize
     error, a hash mismatch on read, a row count or ledger that disagrees
     with the store, or a file not imported — `archive-verify` must print
     PASS;
   - an error of the measurement run's archive replay caused by such data
     (a file that does not read, a record that does not normalize). The
     run panics on it before its report is printed, so no R0, R1b or R1
     outcome exists yet.

   Holes over 60 s without an id break are recorded, not stops: consecutive
   ids mean nothing is missing. *Why a human may remedy these stops:* they
   happen before any episode is counted, so a remedy cannot tune on R1b or
   R1 outcomes.
8. **One run.** R0, R1b and R1 run once on the hold-out year, at a recorded
   commit.
   - A re-run is allowed only after an infrastructure failure (the process
     killed, out of memory, out of disk). It uses the same commit and the
     same store, and the failed attempt is reported.
   - A result is never re-run to change it.
9. **Verdict.**
   - *Pass:* R0 with 0 mismatches and 0 rejections, R1b fixes `B`, and R1
     fixes `q_hi`. #22 M3 then uses those two values.
   - *Anything else:* M3 stays blocked, and the result is recorded here and
     on #22. Neither year is used to re-tune. A remedy is a new human
     decision, and it would need data that neither year can provide.
   - *What a PASS of R1b means:* the test is conservative toward PASS near
     the reference, because `B`'s and the reference's hour tables come from
     the same tape and are positively correlated while X² assumes
     independent samples (D5, Approximations). On the development year
     `B` = 1440 gives X² of 8.6–27.0, means 16.8 and 14.9 per half, well
     below the 23 a χ²₂₃ variable averages. A hold-out PASS of `B` is
     therefore weaker evidence than its nominal p. The selection of `B` is
     unaffected: `B` = 60 and 240 fail by X² 56.1–501.9 against critical
     values of at most 45.4.
10. **The use of the development-year re-run.** The revised statistic is a
    pure function of the per-hour tables M2 printed, so it was re-run on
    them without a replay (the tool's `r1b_from_a_logged_run` on the M2
    log). Diagnosis only, not a verdict:

    | B | half | evaluable (k) | X² of the evaluable combinations | critical | diagnosis |
    |---|---|---|---|---|---|
    | 60 | first | 14 | 106.2 – 465.0, all fail | 45.378 | fails |
    | 60 | second | 14 | 119.3 – 501.9, all fail | 45.378 | fails |
    | 240 | first | 14 | 68.4 – 341.9, all fail | 45.378 | fails |
    | 240 | second | 14 | 56.1 – 373.5, all fail | 45.378 | fails |
    | 1440 | first | 12 | 9.8 – 23.2, all pass | 44.833 | passes |
    | 1440 | second | 14 | 8.6 – 27.0, all pass | 45.378 | passes |

    The formerly failing combination (1440, second half, 1h, q = 0.950)
    gives X² = 27.0, p = 0.256. `B` = 1440's median p is 0.84 on the first
    half and 0.92 on the second.

    The re-run **may** be used for:
    1. checking that the implementation computes what this ADR says,
       through unit-test pins on three real tables;
    2. showing that the failing combination is still tested, not carved
       out;
    3. showing that the test still has power against hour-ranking
       baselines (60, 240);
    4. this diagnosis table, labelled as diagnosis.

    It **may not** be used for:
    1. fixing `B` or `q_hi`;
    2. meeting any *Accept when* item;
    3. claiming that R1b passes;
    4. choosing or adjusting any constant after the hold-out year is
       touched (the evaluability rule, the family level, the `B` set, the
       grid, `n_min`, the bins, the halves).

    R1 is not evaluated as a fixing rule on the development year. The
    revised rule was chosen after the #12-year result was seen, so that
    year carries no evidential weight for it. The hold-out run decides,
    once.

11. **Hold-out run.** The run of items 8 and 9 happened once on the
    hold-out year 2024-10-01 … 2025-09-30 (split 2025-04-01 12:00 UTC). No
    attempt was repeated for a result. This item records it and changes no
    rule above.
    - *Commits.* The import, `archive-verify` and replay binary was built
      from PR #125's merge commit `6994908`; the measurement ran at main
      `5809c8c`. The diff of `crates/mie-cli/tests/candidate_measure.rs`
      and of this ADR between the two commits is empty, so the rule that
      ran is the rule that was pre-registered.
    - *Data.* The coverage probe found 730 of 730 files (`aggTrades` and
      `metrics`), 0 missing, and 730 were imported with 0 failed (one
      transport stall on a download, resumed from the ledger, no importer
      change). `archive-verify` passed: 0 id breaks, 3 holes over 60 s, and
      the metrics stream has 0 holes. The replay's dataset version is
      `6b88fbd1…`, with 0 missing days and 0 domain rejections. The fold
      reports 365 days unchecked, as pre-registered, because no `trades`
      were imported.
    - *Verdicts.*

      | Rule | Verdict |
      |---|---|
      | R0 | 0 mismatches |
      | R1b | PASS, `B` = 1440 (60 and 240 fail in both halves) |
      | R1 | PASS, `q_hi` = 0.800 |

      Per item 9, #22 M3 uses `B` = 1440 and `q_hi` = 0.800. The caveat of
      item 9 applies: the PASS of `B` = 1440 is weaker evidence than its
      nominal p. The ordering (60 and 240 fail, 1440 passes) is the same
      on both years.
    - *R1b tables.* X² over the evaluable combinations of each candidate
      and half, against the critical value at that half's k:

      | B | half | evaluable (k) | X² | critical | verdict |
      |---|---|---|---|---|---|
      | 60 | first | 13 | 90.9 – 416.8, all fail | 45.116 | FAIL |
      | 60 | second | 14 | 87.7 – 326.4, all fail | 45.378 | FAIL |
      | 240 | first | 13 | 68.8 – 325.5, all fail | 45.116 | FAIL |
      | 240 | second | 14 | 45.5 – 212.5, all fail | 45.378 | FAIL |
      | 1440 | first | 11 | 7.5 – 30.3, all pass | 44.523 | PASS |
      | 1440 | second | 13 | 6.3 – 34.6, all pass | 45.116 | PASS |

      Not evaluable at 1 440: on the first half 5m and 15m at q ≥ 0.975
      and 1h at q ≥ 0.950; on the second half 5m at q = 0.990, 15m and 1h
      at q ≥ 0.975. Every window length has an evaluable combination on
      both halves.
    - *R1 at `B` = 1 440, q = 0.800.* Episodes per regime label and bin
      (`value_edge`/`structural_extreme`/`neither`); the first half carries
      268, 160 and 79 unlabelled episodes (5m, 15m, 1h) while the regime
      warms up from the window's start, the second none; no episode is
      unlocated:

      | window | half | LOW | MEDIUM | HIGH | EXTREME | pooled |
      |---|---|---|---|---|---|---|
      | 5m | first | 250/54/1569 | 153/22/1781 | 80/5/1162 | 49/2/1249 | 532/83/5761 |
      | 5m | second | 267/94/1543 | 213/63/1849 | 131/31/1372 | 90/10/1466 | 701/198/6230 |
      | 15m | first | 148/28/935 | 100/10/1082 | 42/0/702 | 26/1/773 | 316/39/3492 |
      | 15m | second | 164/31/926 | 114/21/1112 | 80/9/834 | 56/6/898 | 414/67/3770 |
      | 1h | first | 80/4/472 | 59/2/578 | 19/1/406 | 21/1/420 | 179/8/1876 |
      | 1h | second | 73/8/525 | 82/11/621 | 32/4/419 | 24/2/416 | 211/25/1981 |
    - *Minimum-cell classification (first half, every grid value).* On
      every window the four `neither` cells are floor cells and
      `value_edge` is pooled: its pooled cell is a floor cell, and so are
      its servable cells (5m and 15m `LOW` and `MEDIUM`; on 1h none).
      `structural_extreme` is unpowered on every window: no cell, pooled
      or not, reaches 97 at any grid value (its pooled cell holds 83, 39
      and 8 at 0.800). #28 reports it with its actual interval and no
      ±10 pp claim.
    - *Why 0.800.* At 0.850 the 15m `MEDIUM`/`value_edge` floor cell holds
      71 episodes on the first half, below 97; at 0.800 it holds 100. The
      second half checks the frozen floor at 0.800: its smallest floor
      cell is 15m `MEDIUM`/`value_edge` with 114. The floor binds at the
      bottom of the grid, so #28 has no head-room to split these cells
      further (by side or by auction state) at ±10 pp.
    - *Recorded.* Exhaustion episodes at `B` = 1 440, q = 0.800: 948 on
      the first half and 1 382 on the second. The measurement's wall time
      was 1 062.6 s for the year, against ADR-037's 1 166.6 s.
    - *Sources.* The full result is on
      [#22](https://github.com/Replikanti/mie/issues/22#issuecomment-6135775324);
      the attestation that no run read the hold-out year before the rule
      merged is on
      [#124](https://github.com/Replikanti/mie/issues/124#issuecomment-6133856444).

