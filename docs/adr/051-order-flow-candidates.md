# ADR-051: Order-flow candidates — divergences on confirmed swings, effort vs result, exhaustion and absorption

- Status: accepted
- Date: 2026-10-12

| Part | Holds |
|---|---|
| [2](051-order-flow-candidates/02-d5-d7-effort-exhaustion-absorption.md) | D5. Effort vs result; D6. Exhaustion; D7. Absorption |
| [3](051-order-flow-candidates/03-d8-d9-numbers-and-hold-out-year.md) | D8. Where each number comes from; D9. The R1b revision and the hold-out year (#124) |

## Context

#22 asks for deterministic candidate detectors for the composite order-flow
concepts of brief §8: CVD, OI and price divergences defined on confirmed
swing points; absorption (high aggression into a level, passive liquidity
replenished, little price progress); exhaustion (aggression decaying at an
extreme after expansion); and effort vs result (net aggression against
displacement relative to a rolling baseline). Each detector is versioned
with explicit parameters and emits candidate events that carry their inputs.
Its acceptance criteria: synthetic tape tests per detector that fire on the
constructed pattern and not on near misses, and candidate events that carry
location context and feature versions, never a direction or an execution
meaning.

Candidates are hypotheses, not signals. Conditional Behavior and research
decide whether they mean anything (ADR-012, ADR-013); aggression is not
direction (ADR-023).

What exists, and what each detector is built from:

- Confirmed swings per structure timeframe, `structure.swing.<tf>@1`
  (ADR-037). ADR-037 D10 split the swings out of the level registry so
  that the candidates of this issue could build on them alone.
- The continuous CVD `flow.cvd.continuous@1` and the rolling aggression
  windows `flow.window.<5m|15m|1h>@1` (ADR-035). ADR-035 decision 6 leaves
  "baselines and effort-versus-result judgments" to this issue.
- The 5-minute open-interest grid `derivatives.oi.5m@1`, produced by both
  the archive and live capture (ADR-042 D2).
- The book liquidity windows `book.liquidity.window.<5m|15m|1h>@1`, live
  only, on the same clock as the flow windows (ADR-043 D6).
- The level registry and the auction state (ADR-044), the Market State hash
  (ADR-041), the feature registry with its lock and goldens (ADR-029), and
  exact fixed point (ADR-027).

The design keeps tuned numbers to a minimum. Divergences are sign rules and
need no threshold. Effort vs result needs two numbers, a baseline length
`B` and one high quantile `q_hi`, fixed by two rules registered here in
advance. The rules were first run on the archive year of #12 (M2); since
#124 they run on a hold-out year that no run had read (D9), and the #12
year is the development year. Exhaustion and absorption are
built on effort vs result and add no tuned number of their own. The
alternative, an independent threshold per detector set by judgment (a "top
decile" effort, a 2× replenishment ratio, a minimum divergence size), means
about ten numbers nobody measured. ADR-043 decision 8 refused its cluster
threshold for that reason, and the ADR content rule of this repository
forbids it.

Delivery is in three steps under #22: M1 ships this ADR, the candidate
framework and the divergences; M2 ships the measurement tool that runs
R1b and R1 (below); M3 fixes `B` and `q_hi` from the hold-out run of D9 and
ships effort vs result, exhaustion and absorption. The M2 run on the #12
year stopped on R1b; D9 records that result, the revision of R1b's
statistic it led to (#124) and the hold-out year the revised rules run on.
The hold-out run passed both rules: M3 runs at `B` = 1 440 and `q_hi` =
0.800 (D9 item 11).

## Decision

### The #22 / #24 boundary (normative for every candidate)

- **#22 ships Market State facts:** the `candidate.*@1` features (values
  in `MarketState.candidates`) and the `CandidateEvent`s
  (`MarketStateEngine::candidate_events()`). Every event carries its
  inputs with their feature keys and a location context (D3).
- **Candidates never carry a bias, a direction, a location gate or an
  execution meaning.** Nothing in #22 decides that a candidate is a
  trigger.
- **#24 owns the trigger rule of each `TriggerFamily`:** the rule that
  turns a candidate, plus location and bias, into a trigger event with its
  own parameter version. This is the split ADR-037 already made between
  the structure fact `StructureEvent::Sfp` and the trigger family
  `TriggerFamily::Sfp`.
- **Location gating belongs to #24** (ADR-012, brief §11). "At VAH" or
  "into a registry level" are trigger-rule conditions. A candidate records
  its location context and never filters on it, so one candidate can be
  tested against several locations.
- `crates/mie-domain/src/trigger.rs` changes only in its docs: the
  `CvdDivergence` (M1) and `Absorption`, `Exhaustion` and `EffortVsResult`
  (M3) variants link to their candidate fact, as `FailedAuction`, `Sfp` and
  `FailedReclaim` link to theirs. No `TriggerFamily` variant is added: the
  OI divergence feeds no variant directly, and `OiExpansionRejection`
  stays a #24 rule.
- **Naming.** No type, field or `Display` text says bullish, bearish, long,
  short, signal, reversal or continuation. The only sided fields are facts:
  `structure::Side` (which extreme), `event::Aggressor` (which taker side
  carried the net aggression, ADR-023) and `book::Side` (which passive
  side).

### D1. Facts and exposure

- `MarketState.candidates` is appended as the **last** field, after
  `trade_count`. *Why last:* ADR-041 D2 then holds unchanged. Every field
  encoded before it is written as before, with no encoding bump, and the
  new feature-set version makes old and new hashes incomparable. A test
  pins that the engine still reproduces the two encoding-v1 goldens pinned
  before #22 once the field is left out and the pre-#22 stamp is put back.
- `Aggressor` gets the state-hash code Buy 0, Sell 1 (declaration order),
  for the effort-vs-result values of M3.
- ADR-041 is accepted and is not edited; this decision records the
  extension of its field list.
- Candidate events are not hashed, the same as structure and location
  facts: the values they follow from are state.

### D2. The stage

- The candidate stage runs after the location stage in
  `MarketStateEngine::apply`, on the committed state of the same event, and
  cannot fail. *Why after location:* every event carries a location context
  (D3), read from the registry the same event rebuilt.
- Arithmetic is exact: `i128` on `i64` inputs. A derived difference that
  does not fit its type makes that value `Unavailable{OutOfRange}`; it
  never rejects the event. *Why:* an ordinary trade must not be rejected
  for every family because one derived difference is out of range (the
  reason of ADR-043 D9). For a divergence, the value of a family is
  `Unavailable{OutOfRange}` while the last comparison of either side did
  not fit, and the next comparison that fits makes it ready again.
- The tracker is mutated in place, never cloned per event; the stage reads
  only the committed state, so it cannot move any other field.
- Facts are emitted per closed bar in close order, per swing that bar
  confirmed, the CVD comparison before the OI one. At an event that closes
  a 1m bar, effort vs result follows per window (5m, 15m, 1h), then
  exhaustion, then absorption per window (D5–D7).

### D3. Location context (events only, never a feature input)

- A `LocationContext` holds the anchor price and two parts:
  - `levels`: a `FeatureValue` that names the registry read
    (`LevelSet.feature`, `location.levels@2` or `@1`) and lists the
    identity and zone (kind, source, side, anchor, price, low, high) of
    every registry level whose zone, padded by the registry's own
    tolerance, contains the anchor price. That is the in-zone test of
    `location/registry.rs` (ADR-044 D7) applied to the point `[p, p]`, a
    crate-private helper on the same code. Warming up or unavailable when
    the registry is.
  - `auction`: a copy of `state.location.auction`.
- For a divergence the anchor is the swing price, and every registry level
  derived from the candidate's own swing is left out, whatever its kind:
  same `structure.levels.<tf>` source, same side, anchored at the same
  swing bar. That is its structural level, and the prior sweep and SFP
  zone it becomes once a trade goes beyond it. *Why:* the context says
  where the candidate happened, and the candidate's own swing is the
  candidate, not a place. The event that confirms a swing also enters it
  into the registry, so every context would list it; and when the
  confirming trade itself trades beyond the swing price, structure sweeps
  the new level in the same event, so a kind-bound exclusion would list it
  as a prior sweep or not depending on that one trade's price. Levels of
  the same swing bar from other timeframes' registries stay: they are
  other swings. For the other candidates (M3) the anchor is the last
  close.
- *Why no location input:* if a candidate definition declared
  `location.levels@2`, then `catalog::current_set_with(&[location.levels@1])`
  would leave that candidate without its upstream. That breaks
  `with_features` for `location.levels@1` (ADR-044 D10), the
  `selectable_versions_are_older_than_current` test and the pre-#96 pin.
  The context names the registry version it read instead, and a test
  builds the `location.levels@1` engine.

### D4. Divergences

`candidate.divergence.cvd.<tf>@1` and `candidate.divergence.oi.<tf>@1`,
tf = 15m, 1h, 4h, 1d.

- **Timeframes.** The structure timeframes. #22 defines divergences on
  confirmed swings, and swings exist only there (ADR-037 D1).
- **Anchor.** For each structure timeframe the tracker records the first
  trade that sets the developing bar's high, and the first that sets its
  low. A strictly higher price (lower, for the low) replaces the record,
  so a tie keeps the first. At that trade it records
  `flow.cvd.continuous@1` after the trade (its `cvd` and `gaps`), the ready
  `derivatives.oi.5m@1` point if there is one and its boundary lies at most
  360 000 ms before the trade, and the trade time.
- **Why 360 000 ms for the OI point.** A grid point stays ready until an
  open-interest event closes the next boundary, so during an open-interest
  outage the ready point can be arbitrarily old, and an anchor would read
  an hours-old open interest as the open interest at the swing (the
  review of #120 found two such divergences on the golden tape, at 26 and
  96 minutes). The bound is one grid interval (300 000 ms: until the next
  boundary is due) plus the grid's `max_age_ms` of 60 000 ms. *Why the
  slack:* a live boundary closes only on the first 10 s poll after it, so
  for a few seconds of every interval the newest ready point is just over
  one interval old although the feed is healthy; without the slack those
  anchors would lose their point live but not in the archive, whose
  samples sit on the boundaries. *Why 60 000 ms and no more:* it is the lag
  `derivatives.oi.5m@1` itself accepts between a boundary and its sample
  (ADR-042 D2); a feed that has not delivered within it leaves the next
  boundary `Unavailable` anyway, so a point older than 360 000 ms means an
  outage, and the anchor has no point.
- **Lookup.** Closed bars' records sit in a ring of `SWING_BARS + 1` = 4
  per timeframe. *Why 4:* the swing bar is exactly `SWING_BARS` closed bars
  before the confirming bar, because every elapsed interval yields a bar,
  empty or not (ADR-031, ADR-037 D3); a shorter ring loses the swing bar, a
  longer one holds records nothing reads. The stage walks the event's
  closed bars in close order and, after each one, handles the
  `StructureEvent::Swing` facts it confirmed (`confirmed_bar_end ==
  bar.end()`); the trade comes last. This ordering lets a swing confirmed
  inside a multi-bar close (after a silence) find its bar. A confirmed
  swing whose bar has no matching record, which the ring rules out for
  every swing the engine itself confirms, breaks the side's chain of pairs
  instead of comparing across it.
- **Why the first trade at the extreme.** Then `cvd_new − cvd_prev` is
  exactly the net taker aggression between the two price extremes when
  the gap counts agree (ADR-035 D2). A divergence then reads "price
  reached a further extreme while net aggression since the previous
  extreme ran the other way". Rejected: the CVD at the swing bar's close,
  which mixes in the aggression after the extreme; and the CVD's own
  intrabar extreme, which needs per-bar CVD high/low state and belongs to
  no single price print.
- **Pairs.** Two consecutive anchored swings of one side and timeframe
  form a pair. It carries both anchors (swing time, known-at, price,
  anchor trade time, CVD, gap count, swing coverage), `price_change`,
  `cvd_change`, `gaps_between`, `span_ms` (anchor to anchor) and its
  coverage.
- **CVD rule** (signed, so it mirrors): high side `new.price > prev.price`
  and `cvd_new < cvd_prev`; low side `new.price < prev.price` and
  `cvd_new > cvd_prev`. Every comparison is strict, so an equal price or
  an equal CVD is no divergence.
- **OI rule** (unsigned, so it does not mirror): on either side, a further
  extreme (higher high or lower low) with `oi_new < oi_prev`. *Why
  unsigned:* open interest counts positions on both sides, so a new
  extreme reached on fewer open positions is the non-confirmation on
  either side. *Why the 5-minute grid:* both the archive and live capture
  produce it (ADR-042 D2), so the feature means the same in both. If
  either anchor has no grid point (none ready, or one older than the
  anchor bound above), the OI comparison has no change
  and is not divergent; the value records the missing point.
- **No magnitude threshold in `@1`.** Each comparison carries its changes,
  the gaps and the span, so #28 and #31 can threshold on measured
  contribution (ADR-013). A size floor would be a number nobody measured,
  and would force a `@2` once research finds the useful one.
- **Coverage.** The OR of both swings' coverage, plus `feed_gap` when
  `gaps_between > 0`: the CVD change then misses whatever traded inside
  the gaps.
- **Value and warm-up.** The value holds the last comparison of each side,
  `None` until that side's second anchored swing. Warm-up is `Samples(1)`,
  where a sample is an anchored confirmed swing. An event is emitted only
  for a divergent comparison, by the event that confirms the later swing,
  at the swing's `known_at`: there is no look-ahead beyond ADR-037's own
  confirmation delay.
- **Inputs.** `structure.swing.<tf>@1`, `bars.time.<tf>@1`,
  `flow.cvd.continuous@1` and trades; for OI also `derivatives.oi.5m@1`.
- **Parameters.** `anchor_rule` = `first_trade_at_extreme`,
  `compare_rule` = `strict`, `timeframe_ms`.

Part 2, moved unchanged: [D5. Effort vs result; D6. Exhaustion; D7. Absorption](051-order-flow-candidates/02-d5-d7-effort-exhaustion-absorption.md).

Part 3, moved unchanged: [D8. Where each number comes from; D9. The R1b revision and the hold-out year (#124)](051-order-flow-candidates/03-d8-d9-numbers-and-hold-out-year.md).

## Consequences

- `MarketState` grows by one field (`candidates`); every state hash and
  the feature-set version change, and old and new hashes are incomparable
  (ADR-041 D2). The pre-#22 encoding is pinned by a test.
- Divergences are known only when the later swing is confirmed: `N` bars
  late, as the swings themselves (ADR-037). 1d divergences need at least
  two anchored daily swings of one side, so weeks of replay.
- The per-trade cost is up to 8 comparisons (high and low on four
  timeframes) and, on a new extreme, one small record copy. Comparisons
  happen only when a swing is confirmed.
- The OI comparison reads a grid point at most 360 000 ms old at the
  anchor (D4); archive points are up to one 5-minute interval old, live
  ones are fresher. `resolution_ms` on each point tells them apart. An
  open-interest outage longer than that leaves the anchors inside it
  without a point, so no OI comparison crosses it.
- In archive replays the location context lists no cluster levels (ADR-043
  is live only), so contexts from archive and live differ by those levels.
- A divergence across a trades gap carries `feed_gap`: the CVD change
  misses whatever traded inside the gap.
- Effort vs result, exhaustion and absorption run at `B` = 1 440 and
  `q_hi` = 0.800, the values the hold-out run fixed (D9). Effort vs result
  is warming up for the first 1 440 evaluations of a window, a day of
  minutes; exhaustion for six judged 1h evaluations after that; absorption
  needs a live run longer than that day before its first evaluation.
- Absorption is silent where no aggression into the band was observed: a
  depth outage leaves the value as it was, and a window partly over one is
  judged on its observed minutes, flagged `feed_gap` (D7).
- The R1 floor binds at the bottom of the grid: #28 has no head-room to
  split the regime × location cells further at ±10 pp, and
  `structural_extreme` is unpowered on every window (D9 item 11).
- R1b's test is lenient near the reference: both baselines read the same
  tape, so their hour tables are positively correlated and X² is
  conservative toward PASS (D5, D9). A mild hour distortion of `B` = 1440
  could pass; a baseline that ranks by hour fails with a wide margin.
- The hold-out year lives in its own raw store, with its own import ledger
  and staging. The development year's replays and their dataset versions
  are untouched, and the hold-out replay reads no development-year
  lookahead day (ADR-050 D6). That store lacks the 2025-09-30 23:55
  open-interest sample, which Binance files in the 2025-10-01 `metrics`
  file: the year's last 5-minute open-interest point is missing. It
  touches no R1b or R1 count, and it is recorded.
- Without a magnitude threshold, the divergence event rate is set by the
  swing rate and the share of pairs that diverge, which M2 records per
  timeframe on the archive year. #25 owns episode de-duplication.

## Alternatives considered

- **A magnitude floor on divergences** (a minimum price or CVD change).
  A number nobody measured; it would force a `@2` once #28/#31 measure the
  useful one. Rejected for `@1`.
- **The CVD at the swing bar's close as the anchor reading.** Mixes in the
  aggression after the extreme. Rejected.
- **The CVD's own intrabar extreme.** Needs per-bar CVD high/low state and
  belongs to no single price print. Rejected.
- **A signed OI rule** (mirroring the CVD rule). Open interest counts both
  sides' positions; a falling OI at a new low is the same non-confirmation
  as at a new high. Rejected.
- **Location as a feature input of the candidates.** Breaks the
  `location.levels@1` selection (D3). Rejected; the context records it.
- **Gating candidates on location** (only at VAH/VAL or registry levels).
  A trigger-rule condition (#24, ADR-012); it would hide the candidates
  #28 needs as its baseline. Rejected.
- **An independent tuned threshold per detector.** About ten unmeasured
  numbers. Rejected (Context).
- **A joint (`B`, `q`) search.** Lets the episode floor choose `B`, and
  fits two numbers to one half (D5). Rejected.
- **Raw per-hour rates or max/min for R1b.** Select the baseline R1b
  exists to reject, or have no simple null (D5). Rejected.
- **The coefficient of variation of the ratios `n_B(h)/n_ref(h)`** (M2's
  statistic). Weighs every hour alike whatever its count, and a ratio with
  a denominator of 1–3 is heavy-tailed; one sparse hour decided M2's
  verdict (D9). Rejected.
- **The coefficient of variation with a higher zero-floor.** Any floor that
  drops hours with `n_ref(h)` ≤ 3 drops exactly M2's failing combination:
  a carve-out by another name. Rejected.
- **The likelihood-ratio statistic G.** Follows χ² less closely at small
  expected counts; on a #12-year table it puts p on the other side of α/k
  than X² (D5). Rejected.
- **An exact conditional (Monte Carlo) test.** Valid at any count, but it
  needs a seeded sampler and a draw count, and its Monte Carlo error sits
  right at α/k. The evaluability rule makes the χ² tail adequate wherever
  the test is used. Rejected.
- **A time-of-day-aware baseline** (ranking each window against the same
  hour of earlier days). `B` exists so that a rank does not depend on which
  hours filled the baseline; a per-hour baseline makes raw rates uniform
  across hours, the `B` = 60 behaviour R1b rejects, so it fails against
  the one-week reference by construction. M2 shows no hour-of-day
  distortion at 1440 that would need correcting (D9). Rejected.
- **A different `B` set.** The M2 failure is a property of the statistic,
  not of `B` (D9), so a new set would be chosen on an artifact. Rejected.
- **Carving out 1h at q ≥ 0.950.** It would choose the test by its result
  on the year being tested. Rejected.
- **Taking the #12-year re-run as the verdict.** The revised statistic was
  chosen after that year's result was seen, so the year carries no
  evidential weight for it (D9). Rejected; the hold-out year decides.
- **A cooldown or hysteresis on emission.** Parameters; the rising edge
  needs none, and episodes are #25's. Rejected for `@1`.

## Accept when

- **R0.** An independent measurement model written from this text
  reproduces the engine with 0 mismatches:
  - divergences, effort vs result and exhaustion over the full #12 year
    (2025-10-01 … 2026-09-30), including the location bin of every
    effort-vs-result episode (done for the divergences in M2), and over
    the hold-out year (2024-10-01 … 2025-09-30, D9);
  - absorption over every live raw store with depth available at run time
    (the #10 soak, the #13 runs), with at least one evaluated absorption
    minute: a run reaches its first evaluation only after the 1 440
    earlier evaluations effort vs result warms up over (`B`, D9) plus the
    window, 25 h on the 1h window. The #10 store (13 h 41 min in two runs,
    ADR-038) is too short and evaluates none, so this item needs a live
    store with a run of at least 25 h; `measure_candidates_live` fails
    when no minute is evaluated.
- **R1b.** The `B` rule passes on both halves of the hold-out year.
- **R1.** The `q_hi` rule passes on both halves of the hold-out year, at
  R1b's `B`.
- **Recorded, not criteria:**
  - divergence shares per timeframe: consecutive same-side swing pairs,
    the share at a further extreme, the CVD-divergent share and the
    OI-divergent share;
  - R1b's per-hour episode counts and, for every `B`, window length and
    `q`, per half: X², p, the cells below 5 and below 1, the evaluability,
    k and the critical value;
  - R1's per-cell counts per half for every grid `q` at the chosen `B`,
    each cell marked floor, pooled or unpowered, plus the unlabelled and
    unlocated counts;
  - exhaustion and absorption rates;
  - the year's replay wall time, against ADR-037's 1 166.6 s;
  - for the hold-out run: the coverage table, the `archive-verify`
    summary, the fold report's unchecked line, the dataset version and the
    commit.
- No clause lets a mismatch be explained away.

Every criterion is reachable once the hold-out import completes, and
otherwise settled by the D9 stop rules, except the absorption part of R0:
no live store holds a run of 25 h yet (the #10 soak's longest run is
shorter), so it waits for one.

## Acceptance

Accepted 2026-10-18. Every R0 run used the `candidate_measure` ignored
tests at main `47d2e58` (M3, `B` = 1 440, `q_hi` = 0.800).

- **R0, effort vs result and exhaustion.** `measure_candidates` over the
  #12 year replayed 603 323 345 events, the expected count, with 0
  mismatches and 0 rejections: effort-vs-result facts 5m/15m/1h
  14 572 / 8 420 / 4 120 and 1 610 exhaustion facts, wall 3 005.3 s
  (ADR-037's measurement run: 1 166.6 s). Over the hold-out year:
  521 397 971 events, 0 mismatches, 0 rejections, facts
  13 722 / 8 240 / 4 358 and 2 330, wall 1 315.7 s.
- **R0, absorption.** `measure_candidates_live` over the #10 soak and the
  #13 runs: 0 mismatches, 0 rejections and, as this text predicts, no
  evaluated absorption minute, so the test's assert fails there. Two
  captures were made for the 25 h run, binary main `47d2e58` with the
  example ingest configuration:
  - run `20261015T203016Z` lost the network after 24 h 41 min and never
    reconnected: 0 mismatches, 58 evaluated minutes (5m 34, 15m 24, 1h 0),
    short of the 1h window;
  - run `20261016T225606Z`, 34 h 33 min without a restart and stopped with
    a clean `run_end`, rode out an 8-minute network outage and seven depth
    resyncs: 2 042 225 events, 0 mismatches, 0 rejections, 1 585 evaluated
    absorption minutes (5m 603, 15m 563, 1h 419) and absorption facts
    16 / 15 / 6, all matched, with effort-vs-result facts 17 / 16 / 10 and
    4 exhaustion facts.
- **R1b and R1** passed on both halves of the hold-out year at `B` =
  1 440 and `q_hi` = 0.800, with the recorded tables:
  https://github.com/Replikanti/mie/issues/124#issuecomment-6135775852

Full R0 results:
https://github.com/Replikanti/mie/issues/22#issuecomment-6226620582
