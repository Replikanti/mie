# ADR-055: Forward outcome labels — ATR-scaled barrier races, excursions and passages from the trades after the decision

- Status: superseded by ADR-056
- Measured: 2026-10-21 (M3, see *Measurement*); not accepted, the `Neither`
  share misses the D4 prediction by 7 to 18 times; labeling v2 is tracked in
  #151
- Date: 2026-10-20

| Part | Holds |
|---|---|
| [2](055-forward-outcome-labels/02-d6-censoring.md) | D6. Censoring |

## Context

#26 asks to measure what happened after each context, strictly from data
after the decision time (Conditional Behavior brief, outputs; brief §12; the
Strategy Research Lab brief, leakage controls). Its scope:

- outcomes: which of an upside and a downside threshold is reached first
  (thresholds in ATR multiples and/or bps, to be decided), the maximum
  favorable and adverse excursion within horizons, time to event, level
  revisit, invalidation reached first, excursion distributions;
- labels computed in replay only and stored separately from features, so
  feature computation can never read them;
- censoring: samples whose horizon hits the end of data or a feed gap are
  marked censored, never silently dropped;
- a deterministic tie rule when both thresholds are touched at the same
  event time.

Its acceptance criteria: a leakage test (changing any event after the
decision time changes labels only, never the context record), and tests for
threshold races, censoring and ties.

What exists:

- The context records of ADR-054: one per trigger event and one baseline
  sample per event that closes a 1m bar, each keyed by the `CanonicalKey`
  (ADR-028) of its event, whose time is the decision time. ADR-054 D2
  snapshots `trade.last_price@1` as "the threshold reference at decision
  time" and `volatility.atr.1h@1` for "thresholds in ATR multiples", both
  named for #26.
- ADR-054 *Out of scope* hands this issue "forward outcome labels, horizons,
  censoring, and horizon-overlap thinning of samples"; its Consequences ask
  #26/#27 to thin the about 525 000 baseline samples a year by horizon.
- ADR-034 decision 3 orders archive open interest at the end of its
  interval because "look-ahead is the costlier error for forward labels
  (#26)".
- `docs/direction.md` T3 consumes the labels: "the probability of each
  threshold being reached first", against the baseline in the same location
  context.

This ADR decides the label, its window, the barriers, the tie rule,
censoring, excursions, passages, thinning, provenance and placement. No
accepted ADR is edited.

Delivery is in three PRs under #26: M1 ships this ADR and the domain
labeler `mie_domain::conditional::label`; M2 the replay driver and the
measurement tool `label_measure`; M3 records the measurement of *Accept
when* here and flips the status.

## Decision

### Approach

A pure domain labeler takes in the ADR-054 records as they are emitted,
plus the accepted events after them, and emits one **forward label** per
record, in record order, to a sink separate from the records. A label
depends on two things only: the **trade path strictly after the record's
event** in canonical order, and two values the record already holds at
decision time, `state.last_price` and `state.atr`. So the labeler never
sees the engine, and no engine, catalog or sampler code sees a label. The
outcomes are trade-level first passages and window extremes over five
horizons, with one symmetric ATR-scaled barrier pair per horizon. Trades
gaps, rejected trades and the end of data censor labels explicitly.

*Rejected: labels built from 1m bars.* The 5m barrier band (D4) is
2 · 0.09045 = 0.181 ATR wide, 1.4 times the null expected 1m range of
0.129 ATR (the hourly range, which the ATR measures, times √(1/60) under
the Brownian null of D4). One bar would often touch both barriers, and
which came first would be lost. A bar's high and low also include the
trades of its minute from before the decision. *Rejected: labels as engine
features.* That is the leakage path this issue exists to close.

### D1. Unit and join

- **One label per context record**, keyed `(event, ordinal)`. `ordinal` is
  the record's position among its event's records in the ADR-054 D1 order:
  the baseline sample first, then the triggers in emission order.
- All records of one event share their path fields (the same reference,
  ATR and trades); trigger records also carry D8 passages.
- *Why per record:* #27 gets a 1:1 join for about 7 % duplicated path data:
  36 096 trigger records against 525 599 baseline records in the #12 year
  (ADR-054 *Acceptance*).
- *Rejected:* one row per event plus a separate passage table. Two joins
  for #27, to save 7 %.

### D2. Reference and window

- **Reference** = the record's `state.last_price` (`trade.last_price@1`,
  `Ready`): the last trade at decision.
- **Path** = `Trade` prices only.
- **Window** of horizon H = the trades with a canonical key greater than
  the record's `event` and a time before `event.time + H`: half-open, like
  the ADR-031 bars and the ADR-035 windows. Trades in the decision's
  millisecond that rank after the decision event belong to the label, never
  to the record; the decision trade itself and every trade before it do
  not.
- A window **closes** when an event (of any stream) at or after its end is
  observed: events are delivered in canonical order, so every trade before
  the end has been seen. Whether a trades outage took some of them is known
  only from the trades stream, so a closed window stays censorable until
  its label is emitted (D6).
- *Rejected:*
  - The context anchor as reference. A CVD divergence's anchor is the swing
    price, which can be days old, so the label would include moves that had
    already happened.
  - Mark price as the path. The archive imports no mark-price stream
    (ADR-034 D2), so live and archive labels would differ.
  - Kline high and low. They include the bar's trades from before the
    decision.

### D3. Horizons: H ∈ {5m, 15m, 1h, 4h, 1d}

- These are the bar timeframes trigger evidence is built on (ADR-053):
  effort at 5m / 15m / 1h; SFP, CVD divergence and OI expansion at
  15m / 1h / 4h / 1d; exhaustion on its 1h expansion; the auction ids
  against prior-day value. So every trigger id has a horizon at its own
  scale, and baseline records carry the same set, which keeps every
  conditional-vs-baseline contrast like for like.
- *Rejected 1m:* it is the sampling grid step (ADR-054 D3), and no evidence
  is built at that scale.
- *Rejected anything longer than 1d:* no evidence spans more than 1d, and
  the longest horizon sets both the end-of-data censoring (the last H of
  every replay) and the memory held for open labels (D11).

### D4. Barriers

- **Definition:** upper / lower = reference ± b_H · ATR, with ATR =
  `volatility.atr.1h@1` at decision: the only ATR there is (ADR-033), and
  the one ADR-054 D2 snapshots for #26.
- **Values:** b_H = √(π · H / 32 h), giving 0.09045 / 0.15666 / 0.31333 /
  0.62666 / 1.53499 for the five horizons, stored as
  `BARRIER_MULTIPLE_E5 = [9_045, 15_666, 31_333, 62_666, 153_499]` per 10⁵.
  The offset `b_H · ATR` is rounded half to even to the price unit (1e-8
  USDT, ADR-027). Storing b_H to 10⁻⁵ errs by at most 0.5 · 10⁻⁵ / 0.09045
  < 6 · 10⁻⁵ relative.
- **Derivation:**
  - Under a driftless Brownian null with σ per √hour, the mean range of an
    hour is √(8/π) · σ (Feller), so ATR ≈ 1.596 σ.
  - The mean exit time from ± a is a² / σ². With a = b_H · ATR that is
    b_H² · 8/π hours, so b_H² = π H / 32 h gives a mean exit time of H / 4.
  - The null share of races still open at H is then, to the leading term of
    the exit-time series, (4/π) · e^(−π²/2) ≈ **0.92 %**.
- **What breaks at other values:**
  - Mean exit time H/2 leaves 10.8 % of null races open at H, and H leaves
    37 %: "neither" becomes a large third outcome and the race no longer
    answers "which threshold first".
  - H/6 leaves 0.08 % open, but the race then measures a scale six times
    shorter than its horizon.
- **Why ATR rather than bps:**
  - The regime is the ATR percentile (ADR-017, ADR-033), and the exit time
    of a fixed-bps band scales with 1/σ². In bps, the race outcome and its
    timeout share would mostly restate the regime label.
  - ATR scaling makes the null P(upper first) = ½ and the null timeout
    share the same in every regime.
  - bps outcomes stay derivable: the excursions (D7) are stored in price
    units next to the reference and the ATR.
- *Rejected:*
  - One multiple for every horizon. At 1 ATR the null mean exit is
    8/π h ≈ 2.55 h, so the 5m race would almost never resolve and the 1d
    race would measure about 2.5 h.
  - bps barriers (above).
  - Both units: twice the races, and the bps race only restates the
    regime.
- **Unavailable:** an ATR that is not `Ready`, an offset that rounds to 0,
  or a barrier outside the price range makes the race `Unavailable`. The
  excursions are still computed.

### D5. Tie rule

- A **touch** is a trade at or beyond a barrier: price ≥ upper, or price ≤
  lower. One trade cannot touch both, since upper > reference > lower.
- When the two barriers are first touched in the same millisecond, **the
  earlier canonical key wins**. For trades that key is the exchange trade id
  (ADR-028), the matching sequence.
- The race then sets `same_ms: true` if the other barrier is also touched
  later in that millisecond.
- *Why:* the canonical order is the order everything in the engine is
  defined on, and the trade id is the exchange's own sequence.
- *Rejected:* a `Tie` outcome, which throws away the exchange sequence; a
  fixed "pessimistic" side, which is a direction (ADR-010, the naming rule
  of ADR-054 D1). The flag lets a consumer drop these races, and M3 reports
  how many there are.

Part 2, moved unchanged: [D6. Censoring](055-forward-outcome-labels/02-d6-censoring.md).

### D7. Excursions and time to event, per horizon

- `up` = max(0, highest trade − reference), with the time of the earliest
  trade at that highest price; `down` the same on the low side. An
  excursion of 0 (no trade beyond the reference) has no time.
- `last` = the price of the last trade in the window; none for an empty
  window.
- The race's `at` = the time of the touching trade: the time to event.
- The fields are named up/down, not MFE/MAE: favorable and adverse need a
  direction, and direction belongs to the hypothesis (#28) under the
  ADR-054 naming rule.

### D8. Trigger passages (level revisit, invalidation)

Each trigger record gets up to two prices, read from its own `TriggerEvent`
(`evidence_prices`), so they are known at decision. Each row names the
exact field of the evidence:

| Evidence (`TriggerEvent.evidence`) | `level` | `extreme` |
|---|---|---|
| `Sfp(sweep)` | `sweep.level.price` | `sweep.extreme` |
| `Auction(status)` | `status.side == Some(Region::Above)` → `status.vah`; `Some(Region::Below)` → `status.val`; `Some(Region::In)` or `None` → none | none |
| `Candidate(CvdDivergence(event))` | `event.comparison.pair.current.price` | `event.comparison.pair.current.price` |
| `Candidate(OiDivergence(event))` | `event.comparison.pair.current.price` | `event.comparison.pair.current.price` |
| `Candidate(Exhaustion(event))` | none | `event.value.extreme` |
| `Candidate(EffortVsResult(_))`, `Candidate(Absorption(_))` | none | none |
| `OiExpansion(expansion)` | as for `expansion.rejection`: `OiRejection::Sfp(sweep)` as `Sfp`, `OiRejection::FailedAuction(status)` as `Auction` | as for `expansion.rejection` |

- *Why these fields:* the swept level is what an SFP is about and the
  sweep's extreme is how far it went (ADR-037 decisions 6 and 7); the value edge on the
  status's side is the level an auction label refers to (ADR-044 decision
  8); the
  later swing's anchor price is the extreme a divergence compares (ADR-051
  D4); the exhaustion extreme is the price aggression decayed at (ADR-051
  D6). Effort vs result and absorption judge windows, not prices.
- **Passage:** each price gets a first passage within the 1d window. Its
  side is fixed at decision: a price above the reference is reached by the
  first trade at or above it, a price below by the first trade at or below
  it. A price equal to the reference is `AtDecision`. The other results are
  `Touched { at }`, `NotWithin` (the 1d window closed with full coverage)
  and `Censored { at, reason }` (D6).
- **Composition:** "revisited within H" and "extreme reached before the
  opposite barrier" are comparisons of these times with the D4 and D7
  fields, done in #27's views. Which side counts as invalidation is the
  hypothesis's call (ADR-014).
- **Baselines** carry no passages: whether a price p was reached within H
  is read from their excursions.
- `OiDivergence` has no trigger (ADR-053 D7); its row only keeps the
  function total.

### D9. Horizon-overlap thinning (handed over by ADR-054 *Out of scope*)

Each horizon gets a `clear` flag.

- **Baseline:** the first baseline record is clear, then each next one
  whose decision time is at least the last clear one's time + H.
- **Triggers:** the same greedy rule, run over the episode openers
  (`Episode.opener`, ADR-054 D4) of one trigger id. Non-openers are never
  clear.
- **Result:** the clear records of one stream have disjoint outcome
  windows, and for triggers also disjoint inputs (ADR-054 D4).
- The flag reads only decision times and episode flags, so it is not a
  label, cannot leak, and needs no constant beyond H.

### D10. Provenance

- `LABELING_V1 = PipelineKey::new("conditional.labels", 1)`.
- `labeling_text()` names D2–D9: the reference and window rule, the
  horizons, the multiples and their rounding, the touch and tie rule, the
  excursion rule, the censor rules, the passage table and the thinning rule.
  Its FNV-1a 64 fingerprint (`Fingerprinter::write_str`, ADR-029) is pinned
  by a golden test, so a change that forgets the version bump fails a test.
- `LabelProvenance { context: ContextProvenance, labeling,
  labeling_fingerprint }` is delivered once per run. #27 adds the code
  version.
- Any change to D2–D9 is a new labeling version.

### D11. Placement and isolation

- **Pure domain code** (`ForwardLabeler`): no `HashMap`, no clock.
- **API:** `open(&ContextRecord)`, `observe(&MarketEvent, emit)`,
  `reject(&MarketEvent)`, `finish(emit)`, `stats()`. The driver calls
  `observe` with each accepted event first, then `open` with each record the
  sampler emitted at it. The labeler never takes the engine.
- **Window extremes:** one monotonic deque each for the maximum and the
  minimum per horizon over the window of the oldest open label of that
  horizon. Windows close in record order, since decision times do not
  decrease, so a trade costs amortized O(1) per horizon. A censor reads the
  held trades once, newest first, for every open label at once.
- **Pending touches:** two ordered sets keyed by `(price, label, target)`,
  one per side; a touch costs O(log n).
- **Memory:** about one day of open labels and at most one day of trades
  (the trades after the oldest unemitted record's event), plus, during a
  trades outage that runs over a label's until, the labels of the outage's
  first day and the records opened during it: a complete label waits for a
  trades-stream event (D6). No trades arrive meanwhile, so the trades held
  stay within one day, and few records open, since a baseline needs a 1m
  bar close and only trades-stream events close bars (ADR-031 decision 4).
  The held labels go out when the stream resumes (its gap is the first
  trades-stream event) or at `finish()`.
- **Replay only:** the labeler is built by the mie-app replay driver (M2)
  and by tests, never wired into `mie ingest`. The driver ends a replay
  as D6 states: the trades-stream trailing gaps to `observe`, then
  `finish()`.
- **Guard in `tools/check-architecture.sh`:** no file under
  `crates/mie-domain/src`, `crates/mie-ports/src` or `crates/mie-app/src`
  may name `label::` or `ForwardLabel` on any line, or a `label` path
  segment in any `use` item (joined across lines, so renamed, grouped and
  `super`/`self` imports count), except
  `crates/mie-domain/src/conditional/label*` and
  `crates/mie-app/src/conditional.rs`. `mie_domain::conditional` declares
  the module without a re-export, so every use names its path. The script
  runs probes of these import shapes against its own scan first. Features are
  computed only in mie-domain (ADR-019, ADR-025), so this closes the only
  path from a label to a feature. It is a text guard, not a proof; review
  still applies.
- **Walk-forward:** purging and embargo belong to the lab's split
  (#29/#30). Every label carries its decision time and horizons, which is
  what that split needs.

### D12. Where each number comes from

| Number | Source | What breaks at another value |
|---|---|---|
| Horizons 5m, 15m, 1h, 4h, 1d | D3: the bar timeframes trigger evidence is built on (ADR-053) | 1m: the grid step, no evidence at that scale. Longer than 1d: no evidence spans it, and it lengthens the end-of-data censoring and the memory held |
| b_H = √(π · H / 32 h) | D4: null mean exit time H/4, from ATR ≈ √(8/π) σ (Feller) and the exit time a²/σ² | H/2: 10.8 % null timeouts; H: 37 %; H/6: the race measures a scale six times shorter than H |
| 0.92 % null timeouts | (4/π) · e^(−π²/2), the leading term of the exit-time series at H = 4 · mean exit time | — (a prediction M3 reports next to the measured share) |
| `BARRIER_MULTIPLE_E5`, 10⁵ | b_H stored to 5 decimals: relative error < 6 · 10⁻⁵ | 4 decimals: the 5m multiple errs by up to 0.055 %, 3 decimals by up to 0.55 % |
| Offset rounded half to even to 1e-8 USDT | The price unit (ADR-027); half to even has no bias | — |
| ATR = `volatility.atr.1h@1` | The only ATR (ADR-033), snapshotted for #26 (ADR-054 D2) | Another timeframe needs a new engine feature: out of scope |
| 0.181 ATR vs 0.129 ATR (bar labels rejected) | 2 · 0.09045, and ATR · √(1/60) for the null 1m range | — (the reason, not a parameter) |
| 1d passage window | The longest horizon (D3) | Shorter: levels of 1d evidence could not be revisited at their own scale |
| Thinning step = H | D9: disjoint windows of one stream | Shorter: clear windows overlap; longer: fewer clear records than disjointness needs |
| Censor "strictly before c" | Event time has millisecond resolution and the order within the censor's millisecond is unknown (ADR-028) | "At or before c": a trade in a millisecond the gap covers would count |
| ~45 000 model-checked year labels | 36 096 trigger records + 8 760 whole UTC hours of baselines (Accept when) | Fewer: weaker T0; every label: a model as costly as the replay times the window |
| Development year 2025-10-01 … 2026-09-30 | The #12 year every earlier measurement used; nothing is fitted, so no hold-out is needed | — |
| 0 mismatches (T0) | The labeler and the model are deterministic code written from one text, so any difference is a bug | — |

There is no other number.

### Out of scope

- The Parquet writer, DuckDB views, the `mie` subcommand and the code
  version (#27).
- Studies, intervals, the favorable/adverse mapping and counter-hypothesis
  pairs (#28).
- Purging and embargo of walk-forward splits (#29/#30).
- Fees, slippage, funding and R units (`docs/direction.md`).
- Live labeling and egress (#38).
- New ATR timeframes, and any engine, catalog, state-hash or ADR-054 change:
  there is no new sampling version.
- A history-chain driver.
- Reading conditional outcome rates in M3.

## Consequences

- Labels are not Market State: no feature, catalog, lock, state-hash,
  record or engine golden changes, and the ADR-041 equivalence still covers
  everything a label is computed from.
- About 561 000 labels a year (one per record), each with five horizons;
  the effective count is far lower, since baseline windows of consecutive
  minutes overlap at every horizon. Studies use the `clear` records or a
  block bootstrap (#27/#28).
- The last day of any replay is censored at 1d (`EndOfData`), the last 4h at
  4h, and so on: M2's `label_window` lets a caller feed events beyond the
  record window so those labels complete.
- Late gaps after emission leave emitted labels unchanged; the count is
  reported, not repaired. Labels are correct for the data the replay
  delivered in order.
- The Brownian null may not fit BTC: fat tails and the Wilder lag of the ATR
  can push the measured `Neither` share well above 0.92 %. M3 reports it
  next to the prediction; a large miss means a new labeling version from a
  stated reason, not a refit (no hold-out is left, ADR-053 D7).
- In archive replays every label reads the same trades as live (the path is
  trades only), so archive and live labels differ only where the records
  differ (ADR-054 Consequences).
- A label's `Display` line is canonical and pinned on the candidate golden
  tape.

## Alternatives considered

- **Labels from 1m bars.** Bands narrower than a bar's range and bars that
  straddle the decision (Approach). Rejected.
- **Labels as engine features.** The leakage path (Approach). Rejected.
- **bps barriers, or both units.** The race would restate the regime (D4).
  Rejected; bps stays derivable.
- **One ATR multiple for all horizons.** Short races never resolve, long
  ones measure the wrong scale (D4). Rejected.
- **A `Tie` outcome or a fixed side on ties.** Loses the exchange sequence,
  or is a direction (D5). Rejected.
- **The context anchor, mark price or kline extremes as reference or path.**
  Old moves, no archive stream, or pre-decision trades (D2). Rejected.
- **Reopening emitted labels on late gaps.** Labels would no longer be a
  stream; counted instead (D6). Rejected.
- **A window final when it closes.** An event of another stream would then
  decide whether a window ending inside a silent trades outage is censored
  or reported as fully covered (D6). Rejected: a window is final when its
  label is emitted.
- **A label emitted when its last window closes.** For the 1d window and
  the passages, closing and emission would be the same event, so an
  event of another stream at the 1d end would again decide whether a trades
  outage over it is censored, even a ten-minute one. Rejected: emission
  waits for a trades-stream event at or after the label's until (D6).
- **A rejected trades-stream event censoring at its own time.** Its time
  is the one value the engine refused; a time jump at the end of the data
  then reported up to a day of unobserved path of every open label as
  fully covered (D6). Rejected.
- **A rejected trades-stream event censoring at the last accepted one
  whatever its time.** An out-of-order trade dated earlier then left races
  won after its time standing (D6). Rejected: a rejection censors at the
  earlier of its time and the last accepted trades-stream event, so it
  never extends the known coverage and may shorten it.
- **One label per event.** Two joins for #27 (D1). Rejected.
- **Passages in a follow-up issue.** The issue names level revisit and
  invalidation; as neutral passages they need no hypothesis (D8). Rejected.

## Accept when

M3 runs `label_measure` (M2) on the #12 year, 2025-10-01 … 2026-09-30, and
on the ADR-051 R0 live store:

- **T0 (asserted):** 0 mismatches against an independent brute-force model
  written from this text:
  - on the live store, every label;
  - on the year, every trigger record's label plus the baseline labels
    whose `minute_end` falls on a whole UTC hour: about 45 000 labels,
    chosen by decision time only, never by outcome, so the model costs
    about as much as the replay.
- **Completeness (asserted):** exactly one label per record, in record
  order.
- **Reported, no threshold:**
  - per horizon, the `Neither` share (next to the 0.92 % null prediction),
    the censored shares by reason, `Unavailable` and `same_ms`;
  - `reach_backs` and the clear counts;
  - wall time and peak RSS.
- **Deliberately not reported:** upper-vs-lower shares, excursion or time
  quantiles, and any split by trigger, regime or location. No outcome is
  read before #27/#28 and the calibration slice of `docs/direction.md` are
  fixed.
- **Reachability:** every criterion runs on stores that exist today: the
  #12 year is imported, and the R0 live store holds a cleanly ended run.

## Measurement

Measured 2026-10-21; **not accepted**. Both runs used the `label_measure`
ignored tests (`measure_labels`, `measure_labels_live`) of main `b13318c`
(M2), release build, each under an 8 GB memory cap (and a 400 % CPU cap), with
the engine key `4c844593779da2e3-1`, the sampling policy
`conditional.sampling@1`, fingerprint `2c71fff23e8b0415`, and the labeling
policy `conditional.labels@1`, fingerprint `604b624cc2522df9`. The year run
covered 2025-10-01 00:00 UTC (inclusive) to 2026-10-01 00:00 UTC
(exclusive), the window `1759276800000..1790812800000` ms, with
`MIE_MEASURE_EVENTS=603323345`; its provenance data version is
`5d9e27f862ac54dd93cff904458e9ee92767d5105a9d13a144351cba069f224d`. The live
run replayed ADR-051's R0 live store, the one cleanly ended run
`20261016T225606Z`, with the data version
`9348410a56c0d05d469f3f7e78c1c405d80db333d9d34df694b45ce256caca2d`. Every
number below is from these two runs.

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
- **Reported, no threshold: reported** in the tables below: per horizon the
  `Neither` share next to the 0.92 % prediction, the censored shares by
  reason, `Unavailable`, `same_ms`, the clear counts, `reach_backs`, and the
  cost.

**Per horizon, the year** (561 695 labels). Censored windows by reason
`gap` / `stale_reference` / `rejected` / `end_of_data`, as a share of the
labels (counts in brackets where nonzero); clear counts are baseline /
trigger.

| H | Neither (null 0.92 %) | Censored | Unavailable | same_ms | Clear baseline / trigger |
|---|---|---|---|---|---|
| 5m | 91 769 (16.338 %) | 0 / 0 / 0 / 0.001 % (5) | 899 (0.160 %) | 0 | 94 333 / 25 519 |
| 15m | 70 481 (12.548 %) | 0 / 0 / 0 / 0.003 % (17) | 899 (0.160 %) | 0 | 33 758 / 22 828 |
| 1h | 56 372 (10.036 %) | 0 / 0 / 0 / 0.011 % (62) | 899 (0.160 %) | 0 | 8 678 / 16 654 |
| 4h | 52 132 (9.281 %) | 0 / 0 / 0 / 0.044 % (245) | 899 (0.160 %) | 0 | 2 185 / 9 815 |
| 1d | 34 776 (6.191 %) | 0 / 0 / 0 / 0.276 % (1 548) | 899 (0.160 %) | 0 | 365 / 3 604 |

`reach_backs`: 0 in the year.

**Per horizon, the live store** (2 185 labels), same columns:

| H | Neither (null 0.92 %) | Censored | Unavailable | same_ms | Clear baseline / trigger |
|---|---|---|---|---|---|
| 5m | 143 (6.545 %) | 0.915 % (20) / 0.275 % (6) / 0 / 0.229 % (5) | 847 (38.764 %) | 0 | 373 / 82 |
| 15m | 92 (4.211 %) | 2.838 % (62) / 0.275 % (6) / 0 / 0.778 % (17) | 847 (38.764 %) | 0 | 134 / 74 |
| 1h | 49 (2.243 %) | 11.533 % (252) / 0.275 % (6) / 0 / 2.929 % (64) | 847 (38.764 %) | 0 | 35 / 58 |
| 4h | 0 (0.000 %) | 40.092 % (876) / 0.275 % (6) / 0 / 4.851 % (106) | 847 (38.764 %) | 0 | 9 / 29 |
| 1d | 0 (0.000 %) | 94.874 % (2 073) / 0.275 % (6) / 0 / 4.851 % (106) | 847 (38.764 %) | 0 | 2 / 16 |

`reach_backs`: 497 on the live store. The live `Neither` shares are not
comparable with the year's: at 4h and 1d most labels are censored (40.092 %
and 94.874 %) and 38.764 % of the labels are `Unavailable` at every horizon.

**Cost.** The year run took a process wall time of 1:26:36 (the tool reports
5 196.5 s) at a peak RSS of 1 474 508 kB, for 603 323 345 events; ADR-054's
sampling-only year run took 58:00.25 at 425 684 kB. The live run took a
process wall time of 1:13.12 (the tool reports 42.1 s) at a peak RSS of
6 248 076 kB, against 1:13.90 and 6 248 084 kB for ADR-054's live run, the
6.1 GB that ADR-053's Acceptance records for `LiveReplay::run_replay`
collecting a whole run (#140).

**Verdict.** T0 and completeness are met. The `Neither` share misses the
0.92 % prediction of D4 by 7 to 18 times in the year (16.338 / 12.548 /
10.036 / 9.281 / 6.191 % at 5m / 15m / 1h / 4h / 1d, that is 17.8 / 13.6 /
10.9 / 10.1 / 6.7 times), and at 5m and 15m it exceeds the 10.8 % that D4
lists under "what breaks" (a mean exit time of H/2). The share falls
monotonically as H grows; this is recorded as an observation, no mechanism
is asserted here. Per *Consequences*, a large miss means a new labeling
version from a stated reason, not a refit (no hold-out is left, ADR-053
D7), so this ADR is **not accepted** and stays `proposed`. The labeling
version that follows is tracked in #151. Upper-vs-lower shares, excursion
and time quantiles and any split by trigger, regime or location are
deliberately not reported (*Accept when*).
