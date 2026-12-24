# [ADR-056](../056-forward-outcome-labels-v2.md), part 3: Accept when; Measurement

## Accept when

Pre-registered: this section is on main before any v2 run on real data.
The acceptance run uses `label_measure` (`measure_labels`,
`measure_labels_live`) from the merge commit of this ADR's code, release
build, on the #12 year 2025-10-01 … 2026-09-30 and on the ADR-051 R0 live
store.

- **T0 (asserted):** 0 mismatches against an independent model on both
  stores. The model builds its own bars and Wilder ATR from the ADR-031 and
  ADR-033 text and shares no bar or ATR code with the labeler. It checks
  every label on the live store, and on the year every trigger record's
  label plus the baselines at whole UTC hours (ADR-055's selection, chosen
  by decision time only).
- **Completeness (asserted):** exactly one label per record, in record
  order.
- **Scale cross-check (asserted):** the model's ATR_1h equals the record's
  `state.atr` at every record, in readiness and value, and
  `scale_breaks` is 0.
- **1h identity (checked against ADR-055's published counts):** v2's 1h
  `Neither` and `Unavailable` counts equal v1's: 56 372 and 899 on the
  year, 49 and 847 on the live store. A difference is a bug, not a result.
- **v1 reproducibility:** `conditional.labels@1` still derives fingerprint
  `604b624cc2522df9` (CI).
- **Prediction:** N(H) = `Neither` ÷ the races that ran (`Upper` + `Lower`
  + `Neither`). N(H) = N(1h) at every H, and N(1h) is known before the run:
  10.05 % (v1's 10.036 % of all labels, over the races that ran).
- **Miss criterion (the year):** not accepted when both hold:
  max_H N(H) ÷ min_H N(H) > **1.62**, and the log-spread
  ln(max ÷ min) lies outside the **2-SE** noise band, that is, exceeds
  twice its standard error from the block bootstrap below. Either one
  alone does not miss.
  - *Source of 1.62:* √(16.338 / 6.191) = 1.6245, rounded down. The
    hypothesis says v1's horizon dependence comes from the
    estimator–horizon mismatch. "Comes from" is taken to mean that v2
    removes more than half of v1's log-spread (ln 2.639 = 0.970, so at
    most 0.485 remains).
  - *What breaks at 1.62:* a bound of 2.64 or more accepts a rule no
    flatter than v1. A bound alone, without the band, can miss a true
    prediction from noise, because the noise floor is not known in
    advance.
  - *Why the floor is not derived:* if the about 350 disjoint daily
    windows after the warm-up were independent, a 10 % share would have
    a standard error of 1.6 pp (16 % relative), and two of them in log,
    e^(2 · 0.16) ≈ 1.38, would sit safely below 1.62. They are not
    independent: consecutive days' 1d races share most of ATR_1d's
    14-day memory, and daily volatility is persistent, so their
    `Neither` outcomes are positively correlated and N(1d) varies more
    than a binomial share. Measured on v1 (*The noise, measured on v1*),
    daily volatility has a weekly cycle and, without it, an
    autocorrelation of 0.72 at one day that falls to 0.12 at 28 days and
    none at 56, and the floor of the widest pair is 1.26,
    below 1.62: ln 1.62 = 0.48 is 2.1 times its 2 SE of 0.23. v1's 1d lacks ATR_1d's
    memory, so v2's floor is not known in advance either: the band
    measures it on the year itself.
  - *The band:* `label_measure` counts `Neither` and the races that ran
    per horizon per UTC day of the decision, empty days included. A
    circular block bootstrap (Politis and Romano 1992) resamples those
    days in blocks of **56** consecutive days, wrapping at the end, from
    uniform starts until a resample holds as many days as the year, and
    sums the max and the min horizon over the same days, so their
    correlation stays in. Over **10 000** resamples from SplitMix64 at
    seed **151**, the SE is the standard deviation of
    ln(N*(max) ÷ N*(min)). A resample without a race or a `Neither` at
    either horizon has no log-spread. While such resamples are at most
    **2.3 %** of all (230 of 10 000), the SE is taken over the others;
    above that it is undefined and counts as outside the band, since a
    horizon that more than one resampled year in 43 lacks every `Neither`
    of (a resample needs every one of its blocks empty for that) is not at a
    flat 10 %. Each number's source and what breaks at another value are
    in D12′. The report prints the SE, the undefined resamples, the
    log-spread, both conditions and the miss.
  - Under a lognormal ρ at median 1, 1.62 allows about ±0.08 of difference
    in the standard deviation of log ρ between horizons.
- **Reading of a miss (pre-registered):** the shape of the five N(H),
  5m to 1d, read from its four steps after noise is taken out.
  - *Steps.* The step from H_i to H_(i+1) is a **rise** when
    ln N(H_(i+1)) − ln N(H_i) exceeds **2** standard errors of that
    log-difference, a **fall** when it is below minus two of them, and
    **flat** otherwise. The SE is the band's bootstrap applied to the pair:
    the same UTC days, 56-day blocks, 10 000 resamples, seed 151 and limit
    on undefined resamples, so all five SEs of a run come from the same
    resamples, and the steps' correlation (measured up to +0.66 on v1) is
    in them. An undefined SE counts as outside, and the step takes its
    sign. Raw signs are not used: a step between two horizons that are
    equal in truth gets a coin-flip sign, so the case a shape lands in
    would be chance at every such step.
  - *Where a mechanism shows.* The bands widen with H; measured on v1 one
    SE of the four steps is 0.0091, 0.0191, 0.0348 and 0.0915 in log. A
    mechanism that acts at every step therefore clears the
    short steps first, and a flat step at the short end with a departure
    further up reads as a mechanism that does not act at the short end.
  - *Cases.* Each case is a set of step sequences (U rise, D fall,
    F flat, 5m→15m first). The sets are disjoint, every one of the 81
    sequences falls in exactly one of them, and `label_measure` prints the
    steps and the case.

    | Case | Steps | Reading, and why these steps |
    |---|---|---|
    | Fall from 5m (4 sequences) | 5m→15m falls; falls only, then flat steps only (DFFF, DDFF, DDDF, DDDD) | **Jumps.** A jump adds its size to one bar's true range whatever H is, while the diffusive range grows with √H, so jumps inflate ATR_H, and widen the band, most at short H. No other listed mechanism makes N fall at 5m→15m. The falls fade into flat steps where the excess drops inside the widening bands. A fall after a flat step is not this signature: the jump excess only shrinks with H, so it cannot clear a wider band after it stayed inside a narrower one |
    | Rise below 1h (6) | 15m→1h rises; no step falls; 5m→15m or 4h→1d rises too (UUFF, UUUF, UUFU, UUUU, FUFU, FUUU) | **Finite volatility memory.** If volatility clustering has a characteristic time, the scale's memory of 14 bars (70 min at 5m, 14 days at 1d) outlasts it more the longer H is, so the scale is staler, ρ disperses more and N rises at every step. The week cannot act below 1h (next case). A 15m→1h rise alone is also the rising side of a 24 h peak at 1h whose falls stayed inside their bands, so a second rise is required where the 24 h cycle leaves N flat (5m→15m) or makes it fall (4h→1d) |
    | Rise above 1h only (2) | 5m→15m and 15m→1h flat; 1h→4h flat or rising; 4h→1d rises (FFFU, FFUU) | **The week.** It acts on the 1d window and at most the 4h window (a 4h scale's 56 h memory can span a weekend), so it cannot move N from 5m to 1h. The 4h→1d step has to rise: a 1h→4h rise alone is also the rising side of a 24 h peak at 4h whose fall stayed inside the widest band. A volatility memory long enough to leave the 5m to 1h scales fresh (beyond the 1h scale's 14 h) gives the same steps; the shape cannot tell it from the week, and this is the one case where a named reading can stand for another listed mechanism |
    | Peak at 15m (1) | UDFF | **Intraday sessions.** The 15m scale's memory of 3.5 h spans a session open or a funding time of the 8 h cycle while a 15m window sits on one side of it. Both sides must clear their bands (a lone rise is the previous ambiguity), and 1h on must be flat, since sessions act through the 15m scale only |
    | Peak at 1h or 4h (5) | 5m→15m flat; rises only at 15m→1h or 1h→4h, falls only at 1h→4h or 4h→1d, at least one of each, every rise before every fall (FUDF, FUDD, FUFD, FUUD, FFUD) | **24 h seasonality.** At those horizons the scale's memory (14 h, 56 h) spans about one daily cycle while the window sits in one phase of it, so ρ disperses most there; at 5m and 15m the memory follows the phase (so 5m→15m is flat), and a 1d window spans the cycle (so 1d falls back) |
    | Fall from 5m, rise below 1h (2) | 5m→15m falls; 15m→1h and 4h→1d rise; 1h→4h does not fall (DUFU, DUUU) | **Jumps and finite volatility memory together**, the first for the short end, the second for the long end; 4h→1d has to rise because a 24 h peak would make it fall. The next version addresses both, each from its own case's reason |
    | Fall from 5m, rise above 1h only (5) | 5m→15m falls; 15m→1h does not rise; no step falls after one that does not; 4h→1d rises (DFFU, DFUU, DDFU, DDUU, DDDU) | **Jumps and the week together**, each for its end, with the week case's ambiguity at the long end. A 1h→4h fall after a flat step (DFDU) is neither: the jump excess only shrinks with H, and the week leaves 1h→4h flat or rising. The next version addresses both |
    | Other (56) | Every other sequence, all four flat included | **No pre-registered reading.** ADR-056 is not accepted, and no reading is pre-registered for the miss. The next version needs its own new mechanism argument; it may name a listed mechanism, on that new argument and not on this table. A miss whose spread is shared by steps none of which clears its band, or lies in flat steps (next item), lands here |

  - *Where the miss lies.* A case names its reading only when the miss
    lies in the steps that cleared their bands: the series rebuilt from
    the flat steps alone, every cleared step set to 0 in log, has
    max ÷ min of at most 1.62. Otherwise the reading is *other*, whatever
    the steps. A flat step can carry the miss on its own when its band is
    wider than ln 1.62 = 0.48, and a case keyed on a short step that
    cleared would then name the mechanism of a miss made elsewhere. On
    v1's measured noise it cannot: the widest band, 4h→1d, is ±0.18, and
    all four flat steps at their band edges add up to 0.31. The rule
    guards v2's 1d, whose 14-day scale memory v1 lacks; the review's
    superseded noise model had a ±0.56 4h→1d band, under which a 5m 7 %
    high (inside the ±0.08 the bound allows) with a 1d 40 % low
    (10.7 / 10 / 10 / 10 / 6 %) read jumps for 57.9 % of its misses before
    this rule. `label_measure` prints the flat steps' ln(max ÷ min) next to
    the case.
  - *What the rule achieves.* Measured on v1's noise
    (`measure_label_noise_from`, *The noise, measured on v1*): 200 000
    pseudo-years per truth, each a block resample of the year's real days
    (56-day blocks, seed 151; the first 10 000 are the band's) with its
    ln N*(H) shifted by the truth's log minus the year's, so it keeps the
    year's noise, serial dependence and cross-horizon correlation; the
    miss by both conditions and the reading with the measured SEs fixed.
    Of the misses:
    - the week on 1d only (10 / 10 / 10 / 10 / 18 %, misses in 87.7 % of
      the draws): the week 91.7 %, other 4.1 %, a wrong mechanism 4.2 %;
    - the week on 4h and 1d (10 / 10 / 10 / 12 / 18 %, 83.3 %): the week
      92.5 %, other 3.4 %, a wrong mechanism 4.1 %;
    - jumps with a flat tail (18 / 13 / 10.5 / 10 / 10 %, 99.8 %): jumps
      98.4 %, other 0.2 %, a wrong mechanism 1.4 %;
    - a 5m excess inside the bound with a 1d low (10.7 / 10 / 10 / 10 /
      6 %, 82.1 %), a miss no listed mechanism makes: other 100.0 %, a
      wrong mechanism 0.0 %. Its 5m→15m step, ln 1.07 = 0.068, is 7.4 step
      SEs and falls in nearly every draw, but the 4h→1d fall that follows
      a flat step is no listed signature;
    - a flat truth misses in 14 of 200 000 draws (0.007 %), and 1 of
      those names a reading: the measured floor (1.26) lies far below
      1.62.

    These rates carry v1's noise around v2's truths (caveat in *The
    noise, measured on v1*); v2's wider 1d noise would lower the week's
    share and raise *other*.

  The next version follows from that reason, not from a refit.
- **Reported, no threshold:**
  - per horizon, N as a share of all labels and of the races that ran,
    next to the prediction and v1's share;
  - the spread, the bootstrap's SE, whether each miss condition holds,
    the miss, and the shape with its reading;
  - censored windows by reason, `Unavailable`, `same_ms`, the clear
    counts, `reach_backs`, `scale_breaks`;
  - wall time and peak RSS.
- **Not reported (ADR-055's restriction, kept):** upper-vs-lower shares,
  excursion or time quantiles, and any split by trigger, regime or
  location.
- **Reachability, flagged now:** every criterion runs on the year.
  - The live store holds one cleanly ended run shorter than 60 h, so its
    4h and 1d races are all `Unavailable` (v1's live 4h and 1d had 0
    `Neither` because of censoring).
  - The live store gives T0, completeness, the scale cross-check and the
    1h identity. The miss criterion is evaluated on the year only.
- **No hold-out needed:** no constant of the rule is fitted. b comes from
  the null; 14 and the bars carry their own reasons above. v1's published
  shares enter only the prediction and the threshold.

## Measurement

Measured 2026-10-28; **accepted**. Both runs used the `label_measure`
ignored tests (`measure_labels`, `measure_labels_live`) of main `5f9d9e6`
(the merge commit of this ADR's code, #153), release build, with the engine
key `4c844593779da2e3-1`, the sampling policy `conditional.sampling@1`,
fingerprint `2c71fff23e8b0415`, and the labeling policy
`conditional.labels@2`, fingerprint `6f90bff079e746f2`. The year run covered
2025-10-01 00:00 UTC (inclusive) to 2026-10-01 00:00 UTC (exclusive), the
window `1759276800000..1790812800000` ms, with
`MIE_MEASURE_EVENTS=603323345`; its provenance data version is
`5d9e27f862ac54dd93cff904458e9ee92767d5105a9d13a144351cba069f224d`. The live
run replayed ADR-051's R0 live store, the one cleanly ended run
`20261016T225606Z`, with the data version
`9348410a56c0d05d469f3f7e78c1c405d80db333d9d34df694b45ce256caca2d`. Every
number below is from these two runs. The prediction, the miss criterion and
the reading of a miss were on main before either run (*Accept when*).

**Criteria**, each checked against the printed reports:

- **T0 (asserted): met.** The year replayed 603 323 345 events, the
  expected count, with 0 rejections and no trailing gaps; 0 mismatches
  (order 0) in 44 855 of 561 695 labels checked (every trigger record's
  label plus the baseline labels at whole UTC hours). The live run: 2 042 225
  events, 0 rejections, 0 mismatches (order 0) in 2 185 of 2 185 labels.
- **Completeness (asserted): met.** 561 695 records and 561 695 labels in
  the year (`opened` 561 695, `emitted` 561 695); 2 185 records and 2 185
  labels on the live store (`opened` 2 185, `emitted` 2 185), 0 incomplete
  runs.
- **Scale cross-check (asserted): met.** The model's ATR_1h equals the
  record's `state.atr` in readiness and value: 0 mismatches, ready and equal
  at 560 796 records in the year and at 1 338 on the live store; `scale_breaks`
  0 on both.
- **1h identity: holds.** v2's 1h `Neither` and `Unavailable` counts are
  56 372 and 899 on the year and 49 and 847 on the live store, equal to
  ADR-055's published counts.
- **v1 reproducibility:** `conditional.labels@1` still derives
  `604b624cc2522df9`, pinned by `GOLDEN_LABELING_FINGERPRINT` in the label
  tests, which CI runs; this measurement did not re-run it.
- **Prediction and miss criterion (the year): not a miss.** N(H) is
  `Neither` ÷ the races that ran; predicted 10.05 % at every H. The spread
  max ÷ min over the five horizons is **1.5811** (4h over 5m), within the
  **1.62** bound. Its log-spread, 0.4581, lies outside the 2-SE band (the
  bootstrap's SE of ln(max ÷ min) is 0.0582, 0 undefined resamples; 56-day
  blocks, 10 000 resamples, seed 151), so one condition holds and the
  other does not; a miss needs both. The live store is not evaluated for the
  miss (*Reachability*).

**Verdict.** T0, completeness, the scale cross-check and the 1h identity
are met, and the prediction is not missed, so this ADR is **accepted**.

**Per horizon, the year** (561 695 labels). N is `Neither` as a share of
all labels and of the races that ran (`Upper` + `Lower` + `Neither`), next
to the prediction (10.05 % at every H) and v1's share of all labels.
Censored windows by reason `gap` / `stale_reference` / `rejected` /
`end_of_data`, as a share of the labels (counts in brackets where nonzero);
clear counts are baseline / trigger.

| H | Neither, of all labels | N, of races that ran | v1, of all labels | Censored | Unavailable | same_ms | Clear baseline / trigger |
|---|---|---|---|---|---|---|---|
| 5m | 43 925 (7.820 %) | 7.821 % (43 925 of 561 620) | 16.338 % | 0 / 0 / 0 / 0.001 % (5) | 74 (0.013 %) | 0 | 94 333 / 25 519 |
| 15m | 44 593 (7.939 %) | 7.942 % (44 593 of 561 465) | 12.548 % | 0 / 0 / 0 / 0.003 % (17) | 224 (0.040 %) | 0 | 33 758 / 22 828 |
| 1h | 56 372 (10.036 %) | 10.053 % (56 372 of 560 765) | 10.036 % | 0 / 0 / 0 / 0.011 % (62) | 899 (0.160 %) | 0 | 8 678 / 16 654 |
| 4h | 68 977 (12.280 %) | 12.366 % (68 977 of 557 794) | 9.281 % | 0 / 0 / 0 / 0.044 % (245) | 3 670 (0.653 %) | 0 | 2 185 / 9 815 |
| 1d | 56 383 (10.038 %) | 10.471 % (56 383 of 538 492) | 6.191 % | 0 / 0 / 0 / 0.276 % (1 548) | 22 724 (4.046 %) | 0 | 365 / 3 604 |

`reach_backs`: 0 and `scale_breaks`: 0 in the year.

**Per horizon, the live store** (2 185 labels), same columns (the 4h and
1d races are all `Unavailable`, so their N has no races):

| H | Neither, of all labels | N, of races that ran | v1, of all labels (year) | Censored | Unavailable | same_ms | Clear baseline / trigger |
|---|---|---|---|---|---|---|---|
| 5m | 213 (9.748 %) | 10.157 % (213 of 2 097) | 16.338 % | 0.915 % (20) / 0.275 % (6) / 0 / 0.229 % (5) | 73 (3.341 %) | 0 | 373 / 82 |
| 15m | 133 (6.087 %) | 6.873 % (133 of 1 935) | 12.548 % | 2.838 % (62) / 0.275 % (6) / 0 / 0.778 % (17) | 213 (9.748 %) | 0 | 134 / 74 |
| 1h | 49 (2.243 %) | 3.781 % (49 of 1 296) | 10.036 % | 11.533 % (252) / 0.275 % (6) / 0 / 2.929 % (64) | 847 (38.764 %) | 0 | 35 / 58 |
| 4h | 0 (0.000 %) | none (0 of 0) | 9.281 % | 40.092 % (876) / 0.275 % (6) / 0 / 4.851 % (106) | 2 185 (100.000 %) | 0 | 9 / 29 |
| 1d | 0 (0.000 %) | none (0 of 0) | 6.191 % | 94.874 % (2 073) / 0.275 % (6) / 0 / 4.851 % (106) | 2 185 (100.000 %) | 0 | 2 / 16 |

`reach_backs`: 497 on the live store. The live N is not comparable with the
year's: one run of under 60 h holds 3 UTC days, and most 1h labels are
censored (11.533 %) or `Unavailable` (38.764 %). The tool also printed a
spread of 2.6865 (5m over 1h) for the three live horizons with races and an
SE of 0 from the 3 days; neither is a criterion, the miss is evaluated on
the year only.

**Shape of N(H), the year.** The five steps against their own 2-SE bands
(the bootstrap applied to each pair; U rise, D fall, F flat):

| Step | ln change | SE | Step |
|---|---|---|---|
| 5m → 15m | +0.0154 | 0.0158 | F |
| 15m → 1h | +0.2356 | 0.0323 | U |
| 1h → 4h | +0.2071 | 0.0369 | U |
| 4h → 1d | −0.1664 | 0.0620 | D |

The sequence is FUUD. The series rebuilt from the flat step alone has
max ÷ min of 1.0155. The tool prints the case "peak at 1h or 4h: 24 h
seasonality".

**Cost.** The year run took a process wall time of 1:20:17 (the tool reports
4 817.3 s) at a peak RSS of 1 473 824 kB, for 603 323 345 events. The live
run took a process wall time of 1:09 (the tool reports 41.2 s) at a peak RSS
of 6 247 756 kB.

**Observations, recorded and not concluded.**

- N(H) is not flat. Three of the four steps clear their 2-SE bands (FUUD):
  N rises 15m → 1h and 1h → 4h and falls 4h → 1d. The five values run from
  7.821 % (5m) up to 12.366 % (4h) and back to 10.471 % (1d), against the
  predicted 10.05 % at every H.
- v2 removes 53 % of v1's log-spread: ln 1.5811 = 0.458 against v1's
  ln 2.639 = 0.970, which is why the spread passes the 1.62 bound (that
  bound asks for more than half). The noise band, separately, reports the
  remaining spread as larger than noise alone would give.
- The shape matches the pre-registered "peak at 1h or 4h: 24 h seasonality"
  reading. *Accept when* pre-registers that reading for a miss only. This
  run is not a miss, so it is recorded here as an observation and as the
  candidate for the next labeling version, not as a conclusion of this ADR.
  Whether the reading holds would need that version's own mechanism
  argument and its own pre-registered run.
- ADR-055's restriction stands: no upper-vs-lower shares, excursion or time
  quantiles, and no split by trigger, regime or location are reported
  (*Accept when*).
