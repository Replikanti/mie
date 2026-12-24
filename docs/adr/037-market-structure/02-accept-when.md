# [ADR-037](../037-market-structure.md), part 2: Accept when

## Accept when

All four rules hold on the whole archive backfill of #12, 2025-10-01 …
2026-09-30 (365 UTC days, aggTrades only, 603 218 226 events,
`docs/data-availability.md`), measured by `structure_measure.rs`. Each
rule is judged per timeframe over the whole window; the halves, split at
2026-04-01 12:00 UTC, are recorded only. The rules were pre-registered on
#80 before any full-window run; changing a rule after a run voids that
run. There is no clause that lets a failure be explained away.

Why the whole year (a derivation from the null): at `N` = 3 the null gives
1d about 36 swing highs a year but about 3 in 30 days, so 30 days cannot
carry any 1d ratio. Even a year gives 1d only a few dozen swings and
sweeps per side; with `n` sweeps, the chance that one outcome is absent by
luck alone is about 2 · 0.5ⁿ, not negligible for a 1d half-year. Hence
whole-window rules.

- **R0, the run is valid.**
  - (a) Events = 603 218 226 and domain rejections = 0.
  - (b) At the engine's values (`SWING_BARS`, `SFP_WINDOW_BARS`,
    `TOUCH_TOLERANCE_BPS`, `MAX_LEVELS`), the model reproduces every
    engine `StructureEvent`. Swing: timeframe, side, price, `swing_time`,
    `confirmed_bar_end`. Sweep: timeframe and level identity, with the
    engine's sweep time inside the model's sweep bar. SFP and break:
    outcome, `resolved_bar_end`, `extreme`, `window_bars`.
  - (c) The model reproduces the registry's highs, lows and resolved
    sweeps (identity and `touches`) after every closed bar of each
    structure timeframe; levels swept by the closing event itself count as
    still present, because decision 8 applies that trade's sweeps after
    the close.

  Any mismatch voids the run; it is never read as a result.
- **R1, every structure fact occurs.** On every structure timeframe, each
  of these occurs at least once: a swing high, a swing low, a sweep of a
  high, a sweep of a low, an SFP, a break, and a level with `touches` ≥ 1.
  Why: a fact that never occurs in a year of BTC cannot be researched
  (#24, #26, #31), so its absence is a definition bug.
- **R2, the cap loses less than the noise.** Per timeframe, an uncapped
  registry runs next to the cap-20 one. `lost` = the sweeps the uncapped
  registry records of levels the capped one had already evicted; `n` and
  `p` = the cap-20 sweeps and their SFP share. PASS when
  `lost / (n + lost) ≤ sqrt(p (1 − p) / n)`. Why: the lost share bounds how
  far the cap can move the SFP share, `|p_uncapped − p_cap| ≤ lost share`
  whatever the lost sweeps' outcomes, and keeping that bound within one
  standard error keeps the cap's bias below the sampling noise of the
  statistic it feeds.
- **R3, the SFP window closes on a thinning tail.** On every timeframe,
  fewer sweeps have their first close at or inside the level in window
  bar 3 than in window bar 2. Why: if bar 3 had as many first reclaims as
  bar 2, the window edge would cut through the rejection mass and the
  SFP / break split would depend on an arbitrary boundary. Under the null
  the first-return probability falls with `k`, so a FAIL means structure
  that `K` = 2 misses.

On a FAIL of R1–R3, a `@2` of the affected ids recalibrates the failing
parameter (ADR-029 lock). A new `structure.levels.<tf>` or
`structure.swing.<tf>` version also re-versions `location.*` and re-runs
its measurement (ADR-044). An R0 mismatch caused by an engine defect takes
the same `@2` path.

Recorded, not criteria (per timeframe, whole window and halves): S1 swings
per day and per bar at `N` = 1 … 5 against `u_N²`, and the confirmation
delay; S2 level life at `N` = 1 … 5; S3 sweeps per day, the SFP share at
`K` = 1, 2, 3, 4, 6, the first-reclaim bar, and the sweep position in its
bar; S4 touches at 1–20 bps; S5 the uncapped list sizes, evictions, `lost`
at caps 10, 20, 40, 80 and 160, the evicted levels' distance, and the
resolved history depth; run facts (events, rejections, wall time).

S5 also records the alternatives to the cap (#104). For every cap of 10,
20, 40, 80 and 160, every distance threshold of 500, 1 000, 2 000, 5 000
and 10 000 bps, and `until_swept`, each with `max_resolved` 20, per
timeframe: the active evictions, `lost` against the uncapped registry, the
R2 verdict the rule would get (printed as "alternative", not a gate), and
the active-list p99 and maximum per side. From those, premise P of #95 (no
cap or distance that evicts at least one active level passes R2 on all
four timeframes) is printed as `HOLDS` or `FAILS`. S5 further records the
TTL age `A*`, the smallest level age at which the uncapped registry's
sweeps of older levels fit R2's bound, and the growth: the uncapped
active-list maximum per UTC calendar month. Why each value:

- **Caps.** 10, 20 and 40 are #80's, kept so the numbers stay comparable.
  80 and 160 continue the doubling to the first value above the year's
  largest uncapped list (148, 15m highs). A larger cap binds nowhere in
  this year and would repeat the uncapped result.
- **Distances.** 500 bps sits just below the 15m p10 of the distance at
  which cap 20 evicted (556.7), and 1 000 at its p50 (1 051.7). 2 000 and
  5 000 sit below the 1h and 4h p50 (2 520.6 and 5 270.5). 10 000 is the
  value at which a low can never retire: the denominator is the close,
  so a low `0 < L < close` is always less than 10 000 bps away. Below
  500, the threshold would retire levels nearer to the close than about
  90 % of those cap 20 evicted on 15m, where no cap acted. Above 10 000,
  it retires no low at all.
- **`max_resolved` 20 for every alternative.** The resolved list changes
  no sweep, so no alternative's `lost` or R2 depends on it. It stays at
  the `@1` value so that each alternative differs from `@1` in its active
  rule only.
- **`A*` is exact,** because a TTL removes exactly the sweeps of the
  levels that outlive it; no TTL model is run.
- **Twelve calendar months** tell √T growth (about 0.71 of the year-end
  size at mid-year) from linear growth (0.5).

S6 records the live/replay skew (#104): cold models of cap 20 and of
`until_swept`, started at 00:00 UTC on the 1st of each month after the
window start, are compared after every closed bar with the full-window
model of the same rule by level identity (side, price, `swing_time`).
Per rule, timeframe, side and start it records the active levels and the
pending and resolved sweeps only the full model holds (`extra`,
`extra_swept`) or only the cold one holds (`missing`, `missing_swept`),
and the days until all four stay 0; per rule and timeframe the median and
maximum of those days over the starts, and how many starts never
converge. Why:

- **Starts.** 00:00 UTC on the 1st of a month is a bar boundary of every
  structure timeframe, so a cold model's bars equal the replay's from `X`
  on and the record measures memory, not bar alignment. At another hour
  the 4h and 1d bars would not line up. The window's first month start is
  the replay start itself, which has no skew; that leaves 11 starts spread
  over both halves.
- **Rules.** Cap 20 is measured next to `until_swept` because on 4h and
  1d it already evicts almost nothing (21 and 0 active levels in the
  year, S5), so it shows the skew that exists today.
- **Validity.** `missing` must be 0 under `until_swept`: from `X` on, a
  cold model confirms a subset of the same swings and sweeps them at the
  same trades. `missing_swept` is not part of validity: both resolved
  lists keep only their 20 newest sweeps, so the cold list can still hold
  a sweep the full list has already dropped, and `missing_swept` can be
  non-zero under `until_swept`.
- **Recorded only.** The skew record has no threshold: the warm-start
  (#106) is needed whatever the skew, and how long a skew lasts is a
  property of the path.

Measured 2026-10-11, not met. R0 valid: 0 engine/model mismatches over
9 249 swings, 4 334 sweeps of highs, 4 403 sweeps of lows, 5 631 SFPs,
3 106 breaks and 46 327 registry comparisons; 0 domain rejections;
603 218 226 events as expected. R1 PASS on every timeframe (the fewest on
1d: 4 touches, 21 breaks, 32 sweeps of highs). R3 PASS on every
timeframe (window bar 2 → 3: 15m 1 003 → 429, 1h 226 → 74, 4h 46 → 26,
1d 11 → 6). **R2 FAIL on 15m and 1h**:

| R2 | `n` | `p` | `lost` | Lost share | sqrt(p (1 − p) / n) | Verdict |
|---|---|---|---|---|---|---|
| 15m | 6 603 | 0.6462 | 220 | 0.0322 | 0.0059 | FAIL |
| 1h | 1 669 | 0.6369 | 45 | 0.0263 | 0.0118 | FAIL |
| 4h | 400 | 0.6425 | 2 | 0.0050 | 0.0240 | PASS |
| 1d | 65 | 0.6769 | 0 | 0.0000 | 0.0580 | PASS |

Consequence: `max_levels` 20 is not justified on 15m and 1h, and this ADR
stays proposed. The `@2` of the affected ids — the `structure.levels.<tf>`
ids whose cap changes, at least 15m and 1h, and with them `location.*`
(ADR-044) — is a separate issue with its own plan. Until it lands, the
locked `@1` ids keep cap 20, with the bias stated in Consequences. Results:
<https://github.com/Replikanti/mie/issues/80#issuecomment-6103670815>.

References: ADR-012, ADR-013, ADR-019, ADR-022, ADR-023, ADR-024, ADR-025,
ADR-027, ADR-028, ADR-029, ADR-031, ADR-032, ADR-033, ADR-035, ADR-036,
ADR-041, ADR-044, ADR-045, ADR-047.
