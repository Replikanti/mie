# ADR-056: Forward outcome labels v2 — barriers scaled by the ATR(14) of each horizon's own bars

- Status: accepted
- Measured: 2026-10-28 (#151, see *Measurement*); accepted, T0 and
  completeness met on both stores and the prediction not missed (spread
  max ÷ min 1.5811 against the 1.62 bound)
- Date: 2026-10-26

| Part | Holds |
|---|---|
| [2](056-forward-outcome-labels-v2/02-d12-numbers.md) | D12′. Where each number comes from |
| [3](056-forward-outcome-labels-v2/03-acceptance-and-measurement.md) | Accept when; Measurement |

## Context

ADR-055 decided the forward outcome labels of #26, `conditional.labels@1`
(fingerprint `604b624cc2522df9`). Its D4 scales the barrier pair of
horizon H by the one ATR there is, `volatility.atr.1h@1`, as
`reference ± b_H · ATR(1h)` with `b_H = √(π · H / 32 h)`, and predicts from
a driftless Brownian null that 0.92 % of the races are still open at H
(`Neither`). Its measurement (#26 M3, ADR-055 *Measurement*) met T0 and
completeness and missed that prediction by 7 to 18 times: on the #12 year
the `Neither` share was 16.338 / 12.548 / 10.036 / 9.281 / 6.191 % at
5m / 15m / 1h / 4h / 1d. At 5m and 15m it exceeds the 10.8 % that D4 lists
under "what breaks". ADR-055's Consequences pre-register what follows: a
large miss means a new labeling version from a stated reason, not a refit,
because no hold-out is left (ADR-053 D7). #151 asks for that version.

This ADR states the mechanism, derives the barrier rule of
`conditional.labels@2` from it, and pre-registers its prediction and the
miss criterion before any v2 run on real data. Every step below is
derived. The noise numbers are measured, not simulated: labeling v1's
per-day counts on the #12 year (*The noise, measured on v1* below) give
the step SEs, the noise floor and the rates at which *Reading of a miss*
names a wrong mechanism. The review's simulations (PR #153), which these
numbers first came from, are kept only as superseded history.

### The mechanism

1. **Estimator noise is not the cause.**
   - Under the constant-σ Brownian null an hour's true range has mean
     √(8/π)σ and standard deviation √(4 ln 2 − 8/π)σ (Feller), so its
     coefficient of variation is 0.298.
   - Wilder smoothing of length L keeps 1/(2L − 1) of the variance of its
     inputs. At L = 14 that is 1/27, so the coefficient of variation of
     ATR(14) is 0.298 / √27 = 0.0573.
   - With that noise the null `Neither` share rises from 0.92 % to about
     1.03 % (ρ below lognormal with that spread, through the series of
     step 2), not to 6–16 %.
2. **The share is set by quiet windows.**
   - Let ρ = the window's diffusive σ ÷ the σ the barrier scale implies.
   - The probability that a race is still open at H is
     g(ρ) = (4/π) Σₙ≥₀ (−1)ⁿ/(2n+1) · exp(−(2n+1)² π² ρ² / 2) (the
     exit-time series of ADR-055 D4 with the band in units of the true σ).
   - g(1) = 0.92 %, g(0.8) = 5.4 %, g(0.7) = 11.3 %, g(0.6) = 21.5 %.
   - N(H) = E[g(ρ_H)] is therefore driven by the low tail of ρ_H, that is
     by how well the scale tracks the window's own volatility.
3. **Why v1 falls with H.**
   - For a time-changed Brownian motion, E[range over T | σ] =
     √(8/π) · √V_T, where V_T = ∫σ² over T.
   - Split an hour into k windows of H = 1h / k. Then
     √k · meanᵢ √Vᵢ ≤ √(Σᵢ Vᵢ) (Cauchy–Schwarz), with equality only for
     uniform variance.
   - So `ATR(1h) · √(H / 1h)` overstates the scale of the typical 5m or
     15m window: its band is too wide, which gives more `Neither`. By the
     same inequality it understates the scale of 4h and 1d windows, which
     gives fewer `Neither`.
   - The fixed 14 h memory of ATR(1h) adds a lag whose ratio to H runs
     from 168 (5m) to 0.58 (1d).
   - Both effects match the measured fall from 16.338 % to 6.191 %.
4. **The hypothesis this version tests:** BTC volatility has no preferred
   time scale between 5m and 15 days (14 daily bars). Then the law of ρ_H,
   for an estimator built from 14 bars of length H, does not depend on H,
   so N(H) is the same at every H.
5. **What can break it:** what is not scale free: jumps, fixed-period
   seasonality (intraday sessions, the 24 h cycle, the week), and a
   characteristic time of volatility clustering. The pre-registered
   reading of a miss (*Accept when*) maps every shape of N(H) to one of
   them, or to none.

### The noise, measured on v1

Measured before any v2 label exists, so the pre-registration stands: the
only real-data inputs are the engine's bars and labeling v1, whose counts
ADR-055 published.

- **Source.** `label_measure`'s `measure_label_noise` replays the #12 year
  (data provenance `5d9e27f862ac54dd93cff904458e9ee92767d5105a9d13a144351cba069f224d`,
  engine `4c844593779da2e3-1`, 603 323 345 events) through the engine, the
  sampler and a labeler under `conditional.labels@1` (fingerprint
  `604b624cc2522df9`); no v2 label is computed. Its v1 counts equal
  ADR-055's published ones (561 695 labels, 1h `Neither` 56 372,
  `Unavailable` 899). It writes the per-UTC-day `Neither` and race counts
  of 365 days; `measure_label_noise_from` reruns the analysis below from
  them with this ADR's bootstrap (56-day blocks, 10 000 resamples, seed
  151). The file also holds each day's 1d range, from which v2's 1d
  `Neither` could be approximated (a range against a Wilder(14) average
  of ranges is v2's 1d race); beyond the volatility below it stays
  unanalysed until the acceptance run, so no v2 outcome is read before
  it.
- **Persistence of daily volatility.** ln of the daily realized σ from
  the engine's 1m closes has a weekly cycle: Saturday's mean is 0.64 and
  Sunday's 0.35 below the Monday to Friday means, and the weekday means
  hold 28.8 % of its variance. Its raw autocorrelation, 0.562 / 0.327 /
  0.542 / 0.418 / 0.373 / 0.233 at 1 / 2 / 7 / 14 / 28 / 56 days, rises
  again at every whole week because of that cycle, not because of memory:
  a day off a whole week it is 0.318 / 0.250 at 6 / 8 days, 0.142 / 0.113
  at 27 / 29 and 0.004 / 0.012 at 55 / 57. With the weekday means removed,
  the AR(1) slope is φ = 0.7235 (lag-1 autocorrelation 0.725,
  block-bootstrap 95 % interval 0.610 … 0.781; the raw slope of 0.560 is
  pulled down by the Friday to Saturday and Sunday to Monday steps), and
  the autocorrelation is 0.725 / 0.591 / 0.359 / 0.177 / 0.124 / −0.063
  at 1 / 2 / 7 / 14 / 28 / 56 days (−0.097 at 42, −0.060 / −0.053 at
  55 / 57): the dependence left after the cycle is about 0.12 at 28 days
  and gone by 42 to 56. ln of the 1d log range, whose own noise
  attenuates φ (0.339 raw, 0.431 without weekday means), shows the same:
  its weekday means hold 26.0 % of its variance, and without them its
  autocorrelation is 0.267 / 0.063 / 0.068 / 0.002 at 7 / 14 / 28 / 56
  days.
- **SE of ln N(H)**, 5m / 15m / 1h / 4h / 1d: 0.045 / 0.049 / 0.057 /
  0.075 / 0.132, 195 to 642 times the binomial variance (design effect),
  that is, worth 870 to 2 900 independent races instead of 560 000.
- **The horizons are not independent.** Over the resamples, ln N(H) of
  neighbouring horizons correlate 0.985 / 0.944 / 0.897 / 0.738, and 5m
  with 1d 0.508. The steps correlate too: 5m→15m with 15m→1h +0.66,
  1h→4h with 4h→1d +0.61, 15m→1h with 4h→1d −0.30, the rest within
  ±0.18. Every SE below is taken over the same resamples, so these
  correlations are in it; nothing assumes independent horizons.
- **Step SEs** (5m→15m … 4h→1d): 0.0091 / 0.0191 / 0.0348 / 0.0915 in log.
- **Noise floor.** The widest pair is 1h with 1d, SE 0.116 of its
  log-difference, so two SE are a ratio of e^(2 · 0.116) = 1.26; v1's own
  5m / 1d spread has an SE of 0.115.
- **Block length.** The same counts at blocks of 1 / 14 / 28 / 56 / 91 /
  122 days give an SE of ln N(1d) of 0.103 / 0.091 / 0.111 / 0.131 /
  0.146 / 0.150 and a widest-pair 2-SE ratio of 1.200 / 1.191 / 1.230 /
  1.261 / 1.293 / 1.297 (`measure_label_noise_from`'s block-length
  sensitivity: this ADR's bootstrap, 10 000 resamples, seed 151, at each
  length; the widest pair is 1h with 1d at 14 to 56 days and 5m with 1d
  at 1, 91 and 122).
  The floor stays below 1.62 at every block tried.
- **Caveat: v1's 1d is not v2's 1d.** v1 scales every horizon by ATR(1h),
  whose memory is 14 h, so its 1d races lack the dependence that ATR_1d's
  14-day memory adds between consecutive days of v2's 1d races; and v1's
  1d share is 6.2 %, not 10 %. v2's 1d noise is therefore likely wider.
  The margin is why the band's numbers still hold: noise alone reaches the
  bound only when two SE reach ln 1.62 = 0.48, a pair SE of 0.24, which is
  2.1 times the measured 0.116. The review of this ADR (PR #153) checked
  that margin under v2's ATR_1d memory on synthetic years only (no v2
  label on real data): ln σ as the measured weekday offsets plus a fast
  and a slow AR(1) component fitted to the autocorrelation without them,
  a Wilder(14) ATR_1d, 400 years. v2's 1d SE of ln N came out 0.09 (an
  expected share per day) to 0.17 (one Bernoulli race per day), a 2-SE
  ratio of 1.20 to 1.41, below 1.62; an AR(1) at φ = 0.725 with the same
  SD gives the same. The 0.24 is 1.4 to 2.6 times those SEs, so v1's
  noise is a usable proxy for the margin. The acceptance run's band
  measures v2's own floor in any case.
- **Superseded history.** The review simulated AR(1) log daily σ with a
  Wilder(14) ATR_1d and found a 2-SE noise ratio of 1.31 / 1.43 / 1.50 /
  1.67 at φ = 0 / 0.8 / 0.9 / 0.95, and its shape simulation fixed
  independent per-horizon SEs (1d: 0.26 relative, the φ = 0.95 value).
  The measurement replaces both. Its model is not the reason: at the
  measured φ of 0.72 (without the weekly cycle) it gives about 1.4, as
  the calibrated rerun does, between its φ = 0.5 and 0.8 rows (1.34,
  1.43). The 1.50 and 1.67 belong to φ = 0.9 and 0.95, which the
  measured 0.72 excludes. The shape simulation's independent horizons
  are replaced because the measured horizons are correlated.

Delivery is in two PRs under #151: this ADR (proposed, with the
prediction) with the code and tests; then the measurement of *Accept when*
recorded here, which settles the status. No accepted ADR is edited.
ADR-055's status line becomes `superseded by ADR-056`; nothing else in it
changes.

## Decision

### Approach

`conditional.labels@2` keeps all of ADR-055 except the barrier scale. Each
horizon's band is `reference ± b · ATR_H`, where ATR_H is ADR-033's
ATR(14) over the closed bars of the horizon's own timeframe and
b = √(π/32) at every horizon. The labeler computes ATR_H itself, with the
same domain bar and ATR code the engine runs, from the accepted events up
to and including the decision event. No engine feature, catalog entry,
lock, state hash or record changes.

*Why this rule:* v1's `ATR(1h) · √(H / 1h)` has a fixed bar length and a
fixed 14 h memory, so its error depends on H (mechanism, step 3). An
estimator whose bars and memory both scale with H removes that dependence
if volatility has no preferred time scale (step 4). At 1h it *is* v1's
rule, so v1's measured 1h share is a parameter-free prediction for every
horizon.

*Rejected:*

- **Refitting b_H to the measured shares.** That is a refit, and no
  hold-out is left (ADR-053 D7).
- **Per-timeframe ATR as engine features.** That changes Market State and
  the ADR-054 snapshot and needs a new sampling version, far beyond this
  issue. Labels are not Market State.

### What stays as in ADR-055

Each decision below is unchanged, with the reason the scale change does not
touch it:

- **D1, one label per record:** the join key reads the records, not the
  barriers.
- **D3, the horizons:** the scale is per horizon; which horizons exist is
  the trigger evidence's question (ADR-053), not the scale's.
- **D5, the tie rule:** it orders touches of whatever barriers there are.
- **D6, every censor rule:** censoring reads the trades stream, its gaps,
  its rejections and the end of the data, never a barrier.
- **D7, excursions and the last trade:** measured from the reference, not
  from a barrier.
- **D8, the passages:** their prices come from the trigger's evidence.
- **D9, thinning:** it reads decision times and episode flags only.

### D2′. Reference, path, window and what a label depends on

- Reference, path and window are ADR-055 D2's.
- A label now depends on three things: the trades strictly after the
  record's event, the record's reference, and the five ATR_H. The labeler
  computes the ATR_H from the accepted events up to and including the
  decision event. It still never takes the engine.
- `ForwardLabel.atr` stays the record's ATR(1h). Each horizon's scale is
  carried by its barriers: ATR_H = offset / b, recoverable to better than
  2 · 10⁻⁸ USDT (the offset's rounding of at most half a unit, divided by
  b = 0.31333, is 1.6 · 10⁻⁸ USDT). So `Display` and the label struct stay
  unchanged.

### D4′. Barriers (replaces ADR-055 D4)

- **Definition:** upper / lower = reference ± b · ATR_H.
  - ATR_H = ATR(14) per ADR-033 decisions 2 and 6 (Pine `ta.atr(14)`: the
    mean of the first 14 true ranges, then Wilder smoothing, each step
    rounded half to even to 1e-8, and the series-continuity table), over
    the closed ADR-031 bars of H's timeframe (`Timeframe::M5`, `M15`,
    `H1`, `H4`, `D1`; the horizons are bar timeframes by D3).
  - It is read after the decision event is applied, from closed bars only.
    The developing bar is never used, and the value is read once, when the
    label opens.
- **Value:** b = √(π/32) = 0.313329 at every H, stored as
  `SCALE_MULTIPLE_E5 = 31_333` per 10⁵. The offset is rounded half to even
  to 1e-8 USDT (the price unit, ADR-027).
  - Storage error < 0.5 / 31 333 = 1.6 · 10⁻⁵ relative.
  - 31 333 is v1's 1h multiple, so v2's 1h band is v1's.
- **Derivation:** under the null, E[ATR_H] = √(8H/π) σ (the mean range of
  a bar of length H, Feller). So a = b · ATR_H = √(H/4) σ, the mean exit
  time a²/σ² is H/4 at every H, and the null `Neither` share is still
  (4/π) e^(−π²/2) = 0.92 %. The *Accept when* prediction replaces that
  null as the expected value: the mechanism says the null is not the
  value, only that the value does not depend on H.
- **Why ATR(14) at every timeframe:**
  - At 1h it is the engine's `volatility.atr.1h@1`, the regime's
    estimator and v1's scale. That identity is what makes v1's measured
    1h share a prediction known before the run.
  - One length at every timeframe keeps memory ÷ horizon = 14 at every H,
    which is the invariance condition of the hypothesis.
- **What breaks at other values:**
  - **b.** A mean exit time of H/2 leaves 10.8 % of null races open, and H
    leaves 37 %: the race stops answering "which threshold first". H/6
    leaves 0.08 % but measures a sixth of the horizon. Any b ≠ 31 333 per
    10⁵ also breaks the 1h identity, so the prediction would need a model
    of how N depends on b: a fit.
  - **L ≠ 14 at 1h.** The same loss of the identity.
  - **A different L per horizon.** Breaks the invariance: memory ÷ horizon
    would depend on H again.
  - **A shorter L.** Raises the estimator noise: the coefficient of
    variation is 0.298 / √(2L − 1), so L = 7 gives 0.083 and L = 3 gives
    0.133.
  - **A longer L.** Raises the lag, the second v1 effect.
- **Warm-up:** a scale needs 15 bars of its timeframe after a cold start or
  a break: the first bar is partial and only anchors, then come 14
  samples (ADR-033 decision 6).
  - That is 75 min, 3 h 45 min, 15 h, 60 h and 15 d.
  - A scale that is not ready, an offset that rounds to 0, or a barrier
    outside the price range makes the race `Unavailable`. The excursions
    are still computed.
  - Consequences: the year's first 15 days have no 1d race (15 of 365
    days, about 4 % of the 1d labels); a live store shorter than 60 h has
    no 4h or 1d race.
- *Rejected:*
  - **Refit b_H.** No hold-out.
  - **Narrower bands, for example a mean exit time of H/16.** Under the
    dispersion of ρ the share still stays far above 1 % (g is convex in
    the low tail of ρ), and the race would measure a sixteenth of H.
  - **Realized variance from 1m returns.** It needs new choices (the step,
    the window) that ATR(14) already settles, and those choices would be
    made after seeing v1's shares.
  - **A median or otherwise robust ATR.** A new estimator with no domain
    precedent. It is the v3 candidate if jumps cause a miss.
  - **Engine features plus `conditional.sampling@2`.** Changes Market
    State; labels are not Market State.
  - **A barrier scale from the window itself.** Not known at decision, so
    no hypothesis could act on it.

### D10′. Provenance

- `LABELING_V2 = PipelineKey::new("conditional.labels", 2)`.
- `labeling_text(Labeling::V2)` names every rule: ADR-055's text with the
  `labeling` line and the `barriers` line replaced. The new `barriers`
  line names the scale (ATR(14) of ADR-033 over the closed ADR-031 bars of
  the horizon timeframe, read after the decision event, restarted on a bar
  error), the multiple 31 333 per 10⁵, the rounding and the three
  `Unavailable` causes. Its FNV-1a 64 fingerprint (ADR-029) is pinned by a
  golden test.
- `LABELING_V1`, its text and its fingerprint `604b624cc2522df9` stay, and
  stay executable through `Labeling::V1`, so every published v1 number can
  be re-derived. `Labeling::CURRENT` is v2.

### D11′. Placement and isolation

- The labeler holds its own `BarSet` and five `AtrSeries` (the ATR(14)
  stepper `AtrRegimeSeries` is now built on): O(1) memory beside ADR-055
  D11's.
- `observe` feeds them with every accepted event. `reject` never does: the
  engine commits an event atomically, so a rejected event changes no
  engine bar either, and the labeler's bars stay the engine's.
- An event the bars cannot take (`BarError`), or a bar a scale cannot take
  (an ATR overflow), can only come from an event the engine never took: a
  trailing trades gap, or a labeler started after the engine. It resets
  the bars and scales (or that scale) to warming up and counts in
  `LabelStats.scale_breaks`.
- The D11 guard in `tools/check-architecture.sh` is unchanged: the bars
  and scales are domain code, read by the labeler only.

Part 2, moved unchanged: [D12′. Where each number comes from](056-forward-outcome-labels-v2/02-d12-numbers.md).

### Out of scope

- Engine, catalog, lock, state-hash or ADR-054 sampling changes, and new
  `volatility.atr.*` features.
- A warm-started labeler (#106, ADR-052): the scales start cold with the
  replay, like the engine.
- Any constant fitted to the year, and the calibration slice of
  `docs/direction.md`.
- Upper-vs-lower shares, excursion or time quantiles, and any split by
  trigger, regime or location.
- Re-running v1.
- #27, #28 and #38.
- Changes to the semantics of ADR-055 D1, D3 and D5–D9.

## Consequences

- Labels are still not Market State: no feature, catalog, lock, state-hash,
  record or engine golden changes. `AtrRegimeSeries` is rebuilt on the
  extracted `AtrSeries` with bit-identical output, pinned by the existing
  ATR and regime goldens and the Pine reference fixture.
- The labeler builds one more `BarSet` per accepted event, and so does the
  measurement's model. ADR-055's year run took 1:26:36 at a peak RSS of
  1.47 GB, well inside the 8 GB cap the measurement runs under.
- The year's first 15 days have no 1d race and its first 60 h no 4h race;
  on the R0 live store (one cleanly ended run shorter than 60 h) every 4h
  and 1d race is `Unavailable`.
- v1 stays reproducible: `Labeling::V1` keeps its text, fingerprint and
  label goldens.
- If the prediction misses, this ADR stays `proposed` with a `- Measured:`
  line and the pre-registered reading, and the next version follows from
  that reason, not from a refit; in the *other* case, from a new mechanism
  argument.

## Alternatives considered

- **Amending ADR-055 instead of superseding it.** ADR-055 is the frozen
  record of labeling v1: its decision text is what fingerprint
  `604b624cc2522df9` names, and its D4 prediction is the one #26 M3
  refuted. Editing a proposed ADR in place is allowed, but it would put a
  second pre-registered prediction into the file whose first one failed,
  and which prediction preceded which run could then only be recovered
  from git history. One status line would cover two labeling versions, one
  of them refuted. Rejected: one labeling version maps to one ADR.
- **Refitting b_H to the measured shares.** No hold-out is left (ADR-053
  D7). Rejected.
- **Per-timeframe ATR engine features and `conditional.sampling@2`.**
  Changes Market State for a label-only need (D4′). Rejected.
- **Narrower bands, realized variance from 1m returns, a robust ATR, a
  scale from the window.** Still far above 1 %, new post-hoc choices, no
  precedent (the v3 candidate for jumps), or not known at decision (D4′).
  Rejected.

Part 3, moved unchanged: [Accept when; Measurement](056-forward-outcome-labels-v2/03-acceptance-and-measurement.md).
