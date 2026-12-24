# [ADR-051](../051-order-flow-candidates.md), part 2: D5. Effort vs result; D6. Exhaustion; D7. Absorption

### D5. Effort vs result

`candidate.effort_result.<5m|15m|1h>@1` (M3).

- **Inputs.** `flow.window.<tf>@1`, the windows ADR-035 built for this
  judgment. A new horizon would be its own id.
- **Effort and progress.** `effort = |delta|`. `progress = displacement ×
  sign(delta)`: price movement in the direction of the net aggression, at
  most 0 when price did not move or moved against it. There is no
  evaluation when `delta == 0` or `displacement` is `None`.
- **When it evaluates.** Once per event that closes at least one 1m bar,
  on the windows after that event. A gap that closes k minutes in one
  event yields one evaluation; that window already carries `feed_gap`.
  A minute without an evaluation (`delta == 0`, no displacement, a window
  not ready) leaves the value, and so `active`, as it was: it neither
  emits nor re-arms. An effort or a progress that does not fit an `i64`
  (D2) makes the value `Unavailable{OutOfRange}` and is no sample.
- **Baseline.** The previous `B` evaluations of the same window (the
  current one excluded), held in a ring. Quantiles are nearest-rank and
  exact on integers: the q-quantile is the ⌈q·B⌉-th smallest value, so
  q = 0.5 is the lower median ADR-043 uses.
- **The value carries** `effort`, `progress`, `effort_high` (the `q_hi`
  quantile of effort), `effort_median`, `move_high` and `move_median` (the
  same quantiles of `|displacement|`) and `active`, with the window's
  length and end, the aggressor that carried its net aggression (ADR-023)
  and its coverage. It is the last judged evaluation.
- **Candidate condition.** `effort ≥ effort_high` and `progress ≤
  move_median`: aggression in the tail, with less progress than a typical
  window's absolute move. *Why the median for "little progress":* it is the
  parameter-free meaning of "less than a typical window"; any other
  quantile would be a second tuned number.
- **Emission.** On the rising edge only, when `active` turns from false to
  true. *Why:* overlapping windows keep a condition true for many minutes,
  and an edge rule needs no parameter. Cooldowns and episode
  de-duplication belong to #25.
- **Order of the two fixing rules: R1b fixes `B`, then R1 fixes `q_hi` at
  that `B`.** *Why:* `q_hi` is a quantile of the last `B` evaluations, so
  the same `q_hi` names a different tail under a different `B`; a `q_hi`
  read before its `B` is fixed means nothing. R1b passes a `B` only if it
  holds in every evaluable (window length, `q`) combination, so `B` does
  not depend on the `q_hi` R1 picks later. Rejected: a joint search over
  the 3 × 6 (`B`, `q`) pairs. It would let the episode floor choose `B`
  for the count it happens to yield rather than for what `B` is for, and
  it fits two numbers to one half.
- **Halves (both rules).** Split at the midpoint of the measurement year
  (D9): 2025-04-01 12:00 UTC for the hold-out year 2024-10-01 … 2025-09-30.
  *Why the midpoint:* it gives two equal halves of the 365-day window, so
  the half that sets a value and the half that checks it carry the same
  exposure (the split ADR-037 and ADR-044 use on the #12 year, at
  2026-04-01 12:00 UTC). The first half sets the value; the second half
  only checks it. One continuous replay; an episode belongs to the half of
  its emission time.
- **`B` = 1 440, fixed by R1b on the hold-out year (D9 item 11).** `B`
  exists so that a rank does not depend on which hours of the day filled
  the baseline. R1b measures exactly that.
  - **Candidates.** `B` ∈ {60, 240, 1440}: the spans of the 1h, 4h and 1d
    bars (ADR-031) in evaluations, one per minute. 60 and 240 are sub-day
    baselines, which R1b picks if the intraday activity cycle turns out
    not to distort a rank. 1440 is the shortest baseline that holds every
    UTC hour once.
  - **Reference.** `B_ref` = 10 080, one week. It holds every UTC hour 7
    times and every weekday once, so neither the hour nor the weekday that
    filled it decides a rank. It is the longest baseline in the grid.
  - **Statistic (revised for #124; M2 used the coefficient of variation,
    D9).** For each window length, each grid `q` and each half, `n_B(h)` and
    `n_ref(h)` are the episodes of `B` and of the reference emitted in UTC
    hour `h` (0–23), with `m(h) = n_B(h) + n_ref(h)`, `N_B = Σ n_B`,
    `N_ref = Σ n_ref` and `N = N_B + N_ref`. The statistic is Pearson's X²
    of the 2 × 24 table (`B`, reference) × hour:
    `X² = Σ_h (n_B(h)·N_ref − n_ref(h)·N_B)² / (m(h)·N_B·N_ref)`, which
    equals `Σ (O − E)²/E` over the 48 cells with `E_B(h) = m(h)·N_B/N` and
    `E_ref(h) = m(h)·N_ref/N`.
    - If `B` ranks every hour the way the reference does, each hour's
      `m(h)` episodes split between the two baselines with the same
      probability in every hour, whatever that hour's level, and X² follows
      χ² with (2 − 1)(24 − 1) = 23 degrees of freedom. A different number
      of hours or of baselines gives a different count; 23 is not a choice.
  - *Why the split, not the raw per-hour rate.* A short baseline makes raw
    rates nearly uniform by construction: `B` = 60 ranks each window
    against its own hour, so "high effort" fires about as often in the
    quietest hour as in the busiest. That is the behaviour `B` must avoid,
    so a uniformity test on raw rates would select the `B` this rule exists
    to reject. The hour's own level cancels in the split, so an hour-of-day
    profile the reference also has is never a failure, whatever that
    profile is.
  - *Why count-weighted, not the coefficient of variation of the ratios
    `n_B(h)/n_ref(h)` (M2's statistic).* In X² each hour enters with the
    information its count carries. The coefficient of variation gave an
    hour of 10 episodes the weight of an hour of 58, and at `n_ref(h)` = 1–3
    a ratio of Poisson counts is heavy-tailed, so its χ²-scaled null did not
    hold there. One sparse hour decided M2's verdict (D9).
  - *Why Pearson's X², not the likelihood-ratio G.* X² follows χ² more
    closely at small expected counts (Larntz 1978; Koehler and Larntz
    1980). On the #12 year's 1h, q = 0.975, second-half table of `B` = 1440,
    which the evaluability rule below excludes, the two statistics give
    p = 0.0097 and 0.00087, on either side of α/k: with G the verdict would
    depend on the formula, not on the data.
  - *Why UTC hours.* They resolve the daily activity cycle, and M2 counts
    by them. A finer bin divides the counts and adds noise without asking
    a finer question.
  - **Evaluability (Cochran 1954).** A combination is evaluable when no
    expected count is below 1 and at most 9 of its 48 expected counts
    (20 %) are below 5. Computed exactly in integers: `E_B(h) < c` ⇔
    `m(h)·N_B < c·N`, and the same for `N_ref`. A combination with
    `N_B = 0` or `N_ref = 0` is not evaluable, and so is one with an hour
    where `m(h) = 0` (its expected counts are 0).
    - *Why:* it is the standard condition under which X²'s χ² tail can be
      trusted; 9 is the largest count that is at most 20 % of 48.
    - *Looser:* the error of the asymptotic tail at α/k grows to the size of
      the G example above, so a verdict can flip on the approximation.
    - *Stricter (every expected count ≥ 5):* it removes M2's failing
      combination (6 of 48 below 5), which is the carve-out the maintainer
      ruled out (D9), and it leaves more window lengths without an
      evaluable combination, so R1b stops more often for want of data.
    - A non-evaluable combination is recorded and does not count against
      `B`. A window length without one stops R1b only for a candidate that
      fails no evaluable combination of that half (the order is under Stop
      rules, below).
  - **Threshold.** `X² ≤ χ²₂₃(1 − 0.05/k)`, where `k` is the number of
    evaluable (window length, `q`) combinations of that `B` and half, at
    most 3 × 6 = 18. The critical value is 35.172 at k = 1 and 46.258 at
    k = 18.
    - *Why 0.05:* the Bonferroni split keeps at 5 % the chance that a `B`
      which ranks like the reference fails anywhere in its half. 5 % is
      also the level of `n_min`'s 1.96 (R1), so the two rules share one
      error rate.
    - *What breaks at 0.01:* a distorting `B` passes more often, which is
      the error R1b exists to prevent. *At 0.10:* a `B` that ranks like the
      reference fails somewhere one time in ten, and R1b stops for nothing.
  - **Approximations.** Two pull in opposite directions.
    - Episodes cluster, so the true noise is larger than the multinomial
      one and the test is stricter.
    - `B` and the reference read the same tape, so their hour tables are
      positively correlated, while X²'s homogeneity test assumes two
      independent samples. The variance of the split is then smaller than
      the test assumes, and the test is conservative toward PASS. On the
      #12 year this side dominates near the reference: `B` = 1440's
      evaluable X² lie between 8.6 and 27.0, with means of 16.8 (first
      half) and 14.9 (second), well below the 23 degrees of freedom a
      χ²₂₃ variable averages, and its median p is 0.84 on the first half
      and 0.92 on the second, where 0.5 would be expected.
    - Consequence, recorded before the hold-out run: a hold-out PASS of
      `B` is weaker evidence than its nominal p says; a mild hour
      distortion at 1440 could pass. This is recorded, not corrected. The
      selection itself is unaffected: the test's job is to reject baselines
      that rank by hour, and on the #12 year `B` = 60 and 240 fail every
      evaluable combination with X² from 56.1 to 501.9 against critical
      values of at most 45.4 (D9).
  - **Counting.** An episode belongs to the UTC hour of its emission time.
    Only episodes emitted while the reference baseline is ready count, so
    every `B` is compared over the same minutes. The tool records, for
    every combination, X², p, the cells below 5 and below 1, the
    evaluability, k and the critical value.
  - **Selection.** `B` is the smallest candidate that passes in every
    evaluable combination on the first half. *Why the smallest:* a shorter
    baseline holds fewer values, warms up sooner (`Samples(B)`) and
    follows a change of volatility sooner; once the hour-of-day profile is
    kept, a longer baseline buys nothing R1b measures. The second half
    checks the chosen `B` with the same test.
  - **Stop rules.** The candidates are taken smallest first, and each `B`
    is decided by the first of these steps that applies:
    1. `B` fails an evaluable combination on the first half: `B` is out and
       the next candidate is taken. A window length of `B` without an
       evaluable combination does not matter then: a failing combination
       already rules `B` out.
    2. A window length has no evaluable combination on the first half:
       stop. A larger `B` is not taken: it would be picked while this one
       may still pass.
    3. `B` fails an evaluable combination on the second half: stop.
    4. A window length has no evaluable combination on the second half:
       stop.
    5. Otherwise `B` is fixed.

    If every candidate leaves at step 1, no candidate passes on the first
    half: stop. Every stop is reported on #22. `B_ref` is never picked by
    default: it cannot be tested against itself, and its 7× state and
    7-day warm-up are costs a human accepts, not a rule.
- **`q_hi` = 0.800, fixed by R1 at `B` = 1 440 on the hold-out year (D9
  item 11).** `q_hi` is the highest value of {0.80, 0.85, 0.90, 0.95,
  0.975, 0.99} at which, on the first half of the measurement year (D9),
  every window length yields at least `n_min` = 97 episodes in every floor
  cell (MC below). The floor binds at the bottom of the grid (see *If only
  0.80 passes*); the binding cell is 15m `MEDIUM`/`value_edge`, 100
  episodes at 0.800 and 71 at 0.850.
  - **Cells.** #28 splits its comparisons by regime and by location (its
    scope: "regime/location splits", with location named as "VAH/VAL,
    structural extremes"). Its estimates therefore live in cells of a
    `volatility.regime.1h@1` label (4) × a location bin (3): 12 cells per
    window length. The bin is read from the episode's D3 context, the
    registry levels whose padded zone contains the anchor:
    - `value_edge`: the context lists a `Vah` or `Val` level, from either
      profile the registry reads (the prior day and the 7-day composite);
    - `structural_extreme`: it lists a `StructuralHigh` or `StructuralLow`
      level;
    - `neither`: it lists neither.
  - *Why these bins.* They are the two location factors #28 names, plus
    the remainder that #28's comparison with the unconditional baseline
    needs.
    - VAH and VAL form one bin, as `AuctionState::AtValueEdge` does
      (ADR-044), and highs and lows form one bin. #28's hypotheses are
      stated for both sides and every event carries its side, so a side
      split is a contrast #28 does not name, and it would halve every
      cell.
    - `value_edge` and `structural_extreme` may overlap; an episode in
      both counts in both, because #28 compares each factor with the
      baseline. A precedence between them would be a choice no source
      makes. A separate "both" cell would be the interaction, which #28
      does not name; as the rarest cell it would decide `q_hi` for a split
      nobody asked for.
    - Not bins: `PriorSweep`, a level price has already gone beyond and so
      no longer an extreme (at a p50 of 80 per closed minute, ADR-044 M3,
      it would sort episodes by proximity to old prices); SFP zones, which
      are #24's trigger context (ADR-037 D7); POC, HVN, LVN, the VWAP and
      clusters, which #28 does not list (they fall into `neither`); and the
      auction state. The auction state is a condition of #28's third
      hypothesis pair, not one of its location splits; the prior-day VAH
      and VAL it classifies against are registry levels already; and for a
      divergence it describes the last close, not the anchor.
  - **Selectability.** The bins are computed by the measurement tool from
    the recorded context, never by the engine. Location stays out of every
    definition's inputs, so the `location.levels@1` selection (D3) is
    untouched. R1 runs on the current set, where the context names
    `location.levels@2`.
  - **Excluded episodes.** Episodes before the regime warms up
    ("unlabelled") or while the registry is not ready ("unlocated") are
    counted and reported, but belong to no cell.
  - **Where 97 comes from.** It is the smallest n with a 95 % half-width of
    at most 10 percentage points on a proportion near 0.5: 1.96² · 0.25 /
    0.10² = 96.04. The half-width must hold in the cells #28 estimates,
    which are regime × location, not regime alone. ±10 pp is the coarsest
    contrast worth testing against the unconditional baseline; a wider
    half-width cannot tell a conditional rate from the baseline at the
    effect sizes #28 looks for, a narrower one multiplies the episodes
    needed by its inverse square. That 10 pp is a judgment.
  - **Minimum-cell rule (MC), fixed now and applied on the first half
    before `q_hi` is read.** A cell is *servable* if its count reaches 97
    at one or more grid values. Every grid value is read because the count
    need not fall monotonically as `q` rises: a shrinking active set can
    split one run into two rising edges.
    - A servable cell is a floor cell.
    - A non-servable `value_edge` or `structural_extreme` cell leaves the
      floor, and its bin's regime-pooled cell (all four labels) becomes a
      floor cell instead. *Why pool labels, not bins:* pooling bins erases
      the location factor under study, while pooling labels keeps the
      location-versus-baseline contrast and loses only its interaction
      with regime.
    - If the pooled cell is also non-servable, the bin is *unpowered* for
      that window length. It leaves the floor, the ADR names it, and #28
      reports it with its actual interval and no ±10 pp claim. No `q_hi`
      can change that, so it must not block the choice.
    - A non-servable `neither` cell stops R1. `neither` holds most
      episodes, so if it cannot carry the regime split, that window length
      cannot support the one split every episode has. That is a finding
      about #22's definition, not a rare cell.
    - The floor cells fixed on the first half are frozen; the second half
      checks them as they are.
  - **The grid.** The steps roughly halve the tail: 20, 15, 10, 5, 2.5 and
    1 %. A finer search would fit the number to the sample, the argument
    ADR-044 decision 9 made against moving a value only to reach a target.
  - **If only 0.80 passes.** R1 passes with `q_hi` = 0.80, and the ADR
    records that the floor binds at the bottom of the grid. There is no
    head-room left: #28 cannot split those cells further (by side or by
    auction state) at ±10 pp. The grid is not extended below 0.80 after
    seeing data, because that is the re-pick this rule forbids.
  - **Stop rules.** Stop and report on #22, with the per-cell table, if no
    grid value passes every floor cell on the first half, if a `neither`
    cell is non-servable, or if the second half misses a floor cell at the
    chosen `q_hi`. No other value, bin, `n_min` or window set is picked
    silently. The remedy (coarser bins, a wider half-width for #28, more
    data) is a human decision, recorded as a revision of this ADR before
    M3 fixes any constant.
- **Warm-up.** `Samples(B)`, where a sample is an earlier evaluation in
  the baseline: the k-th evaluation shows `WarmingUp{k − 1, B}`, and the
  (B + 1)-th, judged against the B before it, is the first value. At
  `B` = 1 440 that is a day of minutes with an evaluation.
- **Parameters.** `baseline_evaluations` = `B` = 1 440, `effort_quantile`
  = `q_hi` = 0.800 (a `Rate`), `result_rule` =
  `progress_at_most_move_median`, `window_ms`.

### D6. Exhaustion

`candidate.exhaustion@1` (M3). Inputs: `candidate.effort_result.1h@1`,
`candidate.effort_result.5m@1` and `bars.time.1m@1`, so recalibrating
effort vs result re-versions exhaustion through its input versions. At the
evaluation ending at `t`, all three must hold:

- **Expansion.** The 1h evaluation ending at `t − 5 min` has `effort ≥
  effort_high` and `progress ≥ move_high`. It is looked up by its end; if
  it is missing, there is no evaluation.
- **Decay.** The 5m evaluation ending at `t` has `delta_5m ×
  sign(delta_1h) ≤ effort_median(5m)`: aggression in the expansion's
  direction is back to no more than typical, or has reversed.
- **At the extreme.** The last close is within 6 bps of the extreme of the
  65 closed minutes `(t − 65 min, t]` in the expansion's direction:
  `|extreme − close| · 10 000 ≤ |extreme| · 6`, exact.

Why each number:

- **The 5-minute offset** is the decay window's length. With it, expansion
  and decay cover disjoint minutes; otherwise the 1h effort would include
  the decaying minutes it is compared against.
- **65** is 60 + 5, derived from the two windows.
- **6 bps** means "within one ordinary minute's move of the extreme". The
  measured first-half p75 of the 1m close-to-close move is 5.93 bps
  (ADR-044 M1); that run is the measurement, the reason is this one. A
  smaller value demands that the close be the extreme print itself; a
  larger one accepts a pullback bigger than an ordinary minute, which is
  the start of a retracement rather than "at the extreme".
- **The 1h/5m pair.** 1h is the longest window and 5m the finest
  (ADR-035). A 15m decay probe would need a quarter of the hour to decay
  before it reports.

Emission is on the rising edge. Warm-up is `Samples(6)` 1h evaluations:
the expansion is read at `t − 5 min` and evaluations come one per minute,
so the first `t` with an expansion to read is the sixth 1h evaluation (the
one at `t − 5 min` and the five after it). A sample is a judged 1h
evaluation, and there is no evaluation before the sixth. The count is
checked, not only implied by the offset: one event that closes several
minutes (a trades gap, a quiet tape) gives one evaluation for all of them,
so after the first judged 1h evaluation at `E` a single close of `E+1 …
E+5` brings the expansion at `t − 5 min` in reach at the second sample.
Evaluating there would make the value ready on 2 of the 6 samples the
definition declares. The value stays warming up until the first exhaustion
evaluation, at 6 of 6 when the minute that completes the count has none.
The value is the last evaluation: the 1h and 5m evaluations it read, the
decay's aggression in the expansion's direction, the extreme and the
close, and each part of the condition. A minute without an evaluation
leaves it as it was. Parameters: `decay_window_ms` = 300 000,
`expansion_window_ms` = 3 600 000, `extreme_tolerance` = 0.0006.

### D7. Absorption

`candidate.absorption.<5m|15m|1h>@1` (M3), live only. Inputs:
`candidate.effort_result.<tf>@1` and `book.liquidity.window.<tf>@1`, which
run on the same clock (ADR-043 D6).

- **Condition.** The effort-vs-result condition holds for the window, and
  on the passive side opposite the aggressor (Buy aggression means Ask,
  Sell means Bid), inside the 5 bps band, `filled > 0` and `added ≥
  filled`. The "level" of
  "aggression into a level" is the price where the fills rest and refill,
  an order-flow fact; registry-level gating is #24's.
- **Why `added ≥ filled`.** "Replenished" means at least as much resting
  size came back as aggression took. Any other ratio would be a tuned
  number. ADR-043 D5 books inferred fills into both `added` and `filled`,
  so `added − filled` does not depend on the inferred share; a test pins
  this.
- **Why `filled > 0`.** Absorption is aggression absorbed at a level; with
  nothing filled there is no aggression to absorb, and `0 ≥ 0` would call
  the side replenished. That is what a depth outage produces: after an
  order-book gap `book.l2` is unavailable until a resync, trades on an
  unready book are booked as no fills, and `book.liquidity.window.<tf>@1`
  stays ready, flagged `feed_gap`, over empty minutes. Without the rule
  every judged minute of the outage would read `added = filled = 0` and
  fire. A window whose observed minutes do have fills is evaluated and
  carries `feed_gap` in its book coverage.
- **Why not skip every window flagged `feed_gap`.** The #10 soak (ADR-038)
  had 4 depth desyncs after the initial syncs in 13 h 41 min, each resynced
  within 1.2 s. Each one flags the 60 minutes of 1h windows that contain
  it: about 4 × 60 of 821 minutes, close to 30 % of the 1h evaluations,
  dropped for seconds of missing depth. A window with fills but a short gap is observed well
  enough; the rule drops only windows where no aggression was observed.
- **Why 5 bps.** ADR-043 D8 puts its cluster candidates, the passive
  walls, inside 5 bps of mid by construction, and its *Accept when* holds
  that band to ≥ 90 % availability. The 1 bps band holds only 42–68 levels
  per side (ADR-043 M3), so it misses refills just behind the touch.
- **No evaluation** when the band's `beyond_window` is set (part of the
  flow was not observed), when the book window is warming up or
  unavailable, when it ends at another minute than the judged
  effort-vs-result evaluation, or when nothing was filled on the passive
  side in the band, and none in a minute without one. Such a
  minute leaves the value as it was. Archive replays therefore keep it
  warming up.
- Emission is on the rising edge. Warm-up is `Samples(1)`: a minute with
  both inputs ready, the first evaluation. The value is the last
  evaluation: the effort-vs-result value it read, the passive side, the
  band, `added` and `filled` there, the book window's coverage, whether the
  side was replenished, and `active`. Parameters: `band` = 0.0005,
  `replenish_rule` = `added_at_least_filled`.

