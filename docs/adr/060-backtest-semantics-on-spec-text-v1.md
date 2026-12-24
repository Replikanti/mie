# ADR-060: Backtest semantics on spec text v1

- Status: proposed
- Date: 2026-11-03

| Part | Holds |
|---|---|
| [2](060-backtest-semantics-on-spec-text-v1/02-d9-d11-censoring-values-metrics.md) | D9. Censoring: ADR-055 D6's rules applied to the position; D10. Per-trade values; D11. Metrics and the regime split |
| [3](060-backtest-semantics-on-spec-text-v1/03-d12-d17-outcome-pipeline-guard-numbers.md) | D12. Outcome kind `backtest`; D13. Pipeline `research.backtest@1`; D14. `BacktestEngine` port; D15. Leakage guard; D16. Source, and what #33 inherits; D17. Where each number comes from |
| [4](060-backtest-semantics-on-spec-text-v1/04-accept-when.md) | Accept when |

## Context

#30 asks for the backtest: an experiment spec goes in, and a result with
net outcomes in R comes out through the ADR-040 store, reproducible and
with its provenance. The Strategy Research Lab brief names the inputs
(trigger, location, entry, invalidation, target, fees, slippage, funding,
latency, sample period, data and feature versions), and its acceptance
asks for reproduction and for a check against an independent value.

ADR-040 left two things open for this issue:

- **Rule ids.** ADR-040 D3 validates the rule references of the
  `location`, `trigger`, `entry`, `invalidation`, `target`, `slippage` and
  `funding` slots for syntax and feature membership only. No rule id is
  resolved, so no spec has meaning yet.
- **Spec text v1 or v2.** ADR-040 *Consequences*: #30 either records its
  results through the store with spec text v1, or lands the spec-text-v2
  ADR first.

#30 was decomposed into S1 (this ADR, #166), S2–S5 (#167–#170, the
simulator, the outcome text and metrics, the rule registry, the pipeline)
and S6 (#171, the acceptance run). The decomposition and its STOP 1
resolution are in
https://github.com/Replikanti/mie/issues/30#issuecomment-6592036297
(§5–§6). Its decisions 1–7 are inputs here: the decision is taken on spec
text v1 (1), R is planned risk (2), one open position per spec (3), the
S6 trigger family (4), taker fees on both legs (5), the S6 values with
nothing calibrated (6), and the history chain as the only source (7).

Delivery: this ADR stays proposed. S2–S5 may refine it in place (README
lifecycle), and each refinement is named in the PR that makes it. S6
records the *Acceptance* section and flips the status.

## Decision

### Approach

One ADR settles every semantic question and number that S2–S5 implement
and S6 accepts, on spec text v1. The decisions below are D1–D17.

*Rejected: a spec-text-v2 ADR first.* The canonical text is the identity
(ADR-040 D2), so v2 would orphan every stored result, and it would fill
no slot the backtest lacks (D1). *Rejected: one ADR per sub-issue.* S2–S5
share one decision model, and S6's independent check has to be
pre-registered in a single text before any backtest result exists.

### D1. Spec text v1 suffices (the answer to ADR-040 *Consequences*)

- #30 records through the ADR-040 store with spec text v1. The backtest
  uses only the extension paths ADR-040 allows: registries for its opaque
  rule ids (ADR-040 D3) and a new outcome kind (ADR-040 D6). Every #30
  input already has a v1 slot (#30 plan §1 table).
- Three weak spots of v1 are recorded here:
  1. *Exactly-once slots.* `entry`, `invalidation`, `target` and `trigger`
     may appear once each (`crates/mie-domain/src/research/spec.rs`).
     Scale-outs, trailing stages and "trigger + N confirmations" (#31) fit
     only as composite rule ids or as a new repeatable line kind. Changing
     the cardinality of an existing key is v2, and the first consumer that
     needs it writes the v2 ADR.
  2. *Closed `fees` line.* It accepts exactly two names, `maker` and
     `taker`, so a third fee concept needs a new line kind or v2.
  3. *Resolution after parsing.* A spec can pass `validate` and still not
     run, and a misspelled parameter would give a new id with the same
     behaviour. Mitigation: the strict resolver (D2) and a second
     `validate` stage (D13).
- The ADR-040 golden spec (the `crates/mie-domain/src/research.rs` module
  docs, id `3f902847001e1998`) stays a parse and identity golden. It does
  **not** resolve under registry v1: it uses `location.at_level@1`, uses
  `trigger.failed_auction@1` as a rule id, uses `target.level@1` (#31),
  and lacks the `side`, `atr` and `buffer` parameters. S4 pins that as a
  resolution-error test.

### D2. Rule registry v1

Every parameter is required and none has a default, so every value a run
uses is in the canonical text and the id names it.

| Slot | Rule | Parameters | Valid range | Effect |
|---|---|---|---|---|
| trigger | `trigger.fires@1` | `feature=feature:<trigger.*@N>` | a `trigger.` member of the spec's set | a decision at each emission of that id |
| location | `location.any@1` | none | — | admits every decision |
| entry | `entry.next_trade@1` | `side=text:with\|against` | these two | D3, D6 |
| invalidation | `invalidation.atr@1` | `atr=feature:<volatility.atr.*@N>`, `multiple=rate:m` | m > 0 | stop = reference ∓ ⟨m·ATR⟩ |
| invalidation | `invalidation.beyond_extreme@1` | `atr=feature:…`, `buffer=rate:b` | b ≥ 0; only ids with an extreme (below) | stop = extreme ∓ ⟨b·ATR⟩ |
| target | `target.r_multiple@1` | `r=rate:k`, `max_hold_ms=int:n` | k > 0; 1 ≤ n ≤ sample end − start; `latency` < n | target = reference ± ⟨k·R⟩; time stop at decision + n |
| slippage | `slippage.fixed@1` | `rate=rate:s` | 0 ≤ s < 1 | D6 |
| funding | `funding.recorded@1`, `funding.none@1` | none | — | D7 |
| state-filter | `none` only | — | — | state-filter rules belong to #31 |
| regime-filter | unchanged (ADR-040 D1) | — | — | an unready label fails every line |

⟨x⟩ is x rounded half to even, once, to 1e-8 USDT. ∓ and ± are taken with
the side's sign σ (long +1, short −1).

ADR-061 D3 adds three rows to this table: `slippage.spread@1` and
`slippage.depth_walk@1` (fills priced on `book.l2@1`) and
`target.r_multiple_maker@1` (a resting maker target). (Extended by
ADR-061, #172.)

- *Why `trigger.fires@1 feature=…`:* one registry entry covers every
  trigger id, current and future, and the spec's `features` set pins the
  trigger's version (ADR-053 *Approach*). *Rejected:* the trigger id as
  the rule id, the golden spec's form, which needs one registry entry per
  trigger id and version.
- *Why `location.any@1` only:* every trigger is already location-gated
  (ADR-053 D4). A finer location filter refines a hypothesis, which is
  #31's job.
- *Why an explicit `atr` feature parameter:* the text then pins the ATR
  version, as it pins the trigger's. *Why ATR multiples, not bps:*
  ADR-055 D4's argument; a bps distance would restate the regime.
- *The ranges are the domain of definition, not plausibility caps.*
  - m = 0 gives R = 0.
  - b < 0 puts the stop inside the extreme, which is a different rule.
  - k ≤ 0 puts the target on the stop's side.
  - s ≥ 1 gives a fill price ≤ 0.
  - A hold longer than the sample changes no result: such a deadline lies
    past the sample end, and the trade censors at end of data either way
    (D9). The bound also rules out deadline overflow.
  - `latency` ≥ hold can never fill (D6).
  - There is no upper cap on m, b or k: a cap would be a number without a
    source.
- *Which ids have an extreme.* `beyond_extreme` is allowed for
  `trigger.sfp.*`, `trigger.cvd_divergence.*`, `trigger.exhaustion@1` and
  `trigger.oi_expansion_rejection.<15m|1h|4h|1d>@1`, the ids with an
  ADR-055 D8 extreme. It is refused for the three auction ids
  (`failed_auction`, `failed_reclaim`, `breakout_acceptance`),
  `effort_result.*`, `absorption.*` and
  `oi_expansion_rejection.prior_day@1` (a failed-auction rejection, which
  has no extreme). v1 adds no extreme for those families: a new evidence
  price needs its own source, and `invalidation.atr@1` covers every
  family. The ATR must be ready even when b = 0, so a buffer sweep
  compares the same decisions.
- *Strict resolution.* Each of these is its own error, and all are listed
  in line order (the ADR-040 D1 style): an unknown id, version or
  parameter; a missing parameter; a wrong type; an out-of-range value; a
  feature parameter of the wrong family; `beyond_extreme` on an id
  without an extreme; `latency` ≥ `max_hold_ms`; any `state-filter` rule.
  - *Line order* is the canonical text's: the fields in canonical order,
    the `state-filter` lines sorted as the text sorts them. Within one
    line the given parameters come first, in name order, then the missing
    ones, in name order, then the line's cross-rule error. An unknown id
    or version skips that rule's parameter checks, since there is no row
    to check them against. *Why:* a parsed spec keeps no source line
    numbers, because its equality is canonical-text equality (ADR-040),
    and `validate` prints the canonical text, so the canonical lines are
    the only lines the errors can point at. *Rejected:* source line
    numbers, which would make two specs with the same identity report
    differently.
  - *The two cross-rule errors:* `beyond_extreme` without an extreme is
    reported on the `invalidation` line, and only when the `trigger` line
    resolved, since without a resolved trigger there is no id to classify.
    `latency` ≥ `max_hold_ms` is reported on the `target` line, and only
    when `max_hold_ms` passed its own checks, since an out-of-range hold
    is already its own error. *Why:* each error then names the line whose
    change fixes it, and one mistake gives one error.
  - The family of `atr=` is the set of ATR features the backtest can read
    (`volatility.atr.1h@1` today), and an id with an extreme is one this
    section lists. A feature registered later is refused by both until it
    is classified, so no id gains a meaning by default.
  - A `volatility.regime.*` feature of the spec's set that the backtest
    cannot read is its own error, on the `features` line. *Why:* a spec
    parsed under another registry than the catalog's can list one, and
    without a reader no decision could record or filter on its label
    (D11, D12); refusing it keeps resolution total.
  (Refined by S4, #169.)

### D3. Side mapping per trigger family

Each family reads its evidence side, *up* or *down*, from the evidence's
own sided fact. `with` maps up to long and down to short; `against` does
the reverse.

| Trigger ids | Evidence (`TriggerEvent.evidence`) | Field | up | down |
|---|---|---|---|---|
| `failed_auction`, `failed_reclaim`, `breakout_acceptance` | `Auction(status)` | `status.side` | `Some(Above)` | `Some(Below)` (`Some(In)` or `None`: skipped `no_side`) |
| `sfp.*` | `Sfp(sweep)` | `sweep.level.side` | `High` | `Low` |
| `cvd_divergence.*` | `Candidate(CvdDivergence(e))` | `e.comparison.pair.side` | `High` | `Low` |
| `effort_result.*` | `Candidate(EffortVsResult(e))` | `e.value.aggressor` | `Buy` | `Sell` |
| `exhaustion` | `Candidate(Exhaustion(e))` | `e.value.expansion.aggressor` | `Buy` | `Sell` |
| `absorption.*` | `Candidate(Absorption(e))` | `e.value.effort.aggressor` | `Buy` | `Sell` |
| `oi_expansion_rejection.*` | `OiExpansion(x)` | as for `x.rejection` (the `Sfp` or `Auction` row) | | |

- *Why relative to the evidence:* trigger facts carry no side (ADR-053
  D1), but every piece of evidence carries a sided fact (ADR-053 D1's
  list: `structure::Side`, `location::Region`, `event::Aggressor`). An
  absolute long/short would put mirror-image setups, a swept high and a
  swept low, into one spec.
- *Why the expansion's aggressor for exhaustion:* the exhaustion extreme
  is the highest high after net buying or the lowest low after net selling
  (`Exhaustion::extreme`, `crates/mie-domain/src/candidate/effort.rs`).
- Direction belongs to the hypothesis (ADR-055 D7). It lives in the spec
  and in `mie_domain::backtest` only. No trigger, candidate, record or
  label type gains a side, so the ADR-053 D1 naming rule stands.
- *Rejected:* absolute `long|short` (above); a hand mapping per family
  ("an SFP of a high is short"), which is an interpretation no accepted
  ADR makes.

### D4. Decision event, reference, filters

- A **decision** is each emission of the rule's trigger id in
  `MarketStateEngine::trigger_events()` after an accepted sample event
  (ADR-053 D2). It reads the state after that event. Prefix events
  (ADR-052 D10) are driven but never evaluated.
- *Order within an event:* the simulator first applies the event to the
  open position (fill, touch, funding, gap), and only then takes that
  event's decisions, in emission order. Why: a decision then can never
  fill on its own event, ADR-055 D2's strictly-after rule, and a position
  that this event's trade closes frees the slot (D8) for this event's
  decisions. *Rejected:* decisions first. A decision would then see the
  position as it was before the event, and a decision on the trade that
  fills the exit would be skipped as `overlap` although no position is
  open after that trade.
- *Reference:* `trade.last_price@1` at the decision, ADR-055 D2's
  reference. A decision is skipped as `stale_reference` when no trade came
  before it, or when a trades gap was delivered after the last trade and
  at or before the decision (ADR-055 D6's condition). *Rejected:* a
  reference from another stream, since the archive imports no mark price
  and no book price as a domain event (ADR-034 D2); and a stale last
  price used anyway, whose path to the decision is unknown (ADR-055 D6).
- *Filters:* `location.any@1` admits every decision. Regime filters apply
  ADR-040 D1 to the label at the decision; an unready label fails because
  it is no listed label. Decisions removed here count as `filtered`, not
  as skipped. *Why:* a filtered decision lies outside the hypothesis,
  while a skipped one lies inside it and could not trade. *Rejected:* one
  count for both, which would hide how much of the hypothesis could not
  trade.
- **Order of the checks.** Each decision goes through these checks in
  this order, and the first one that removes it names its count:
  1. `filtered` (the filters above);
  2. `no_side` (D3);
  3. `stale_reference` (above);
  4. `no_risk` (D5);
  5. `stop_side` (D5);
  6. `overlap` (D8).

  A decision that passes all six opens the position. *Why this order:*
  checks 1–5 read only the spec and the state and prices at the decision,
  and `overlap` alone depends on earlier trades. With `overlap` last,
  every count except `overlap` is a function of the spec and the data,
  whatever the exit path, so a cost or latency sweep moves decisions only
  between `overlap` and `trade` lines. `overlap` then counts exactly the
  decisions that would have traded. Checks 2–5 follow their dependencies:
  the levels need σ and the reference (D5), and `no_risk` comes before
  `stop_side` (D5). σ and the reference do not depend on each other, so
  their order changes no trade, only the split of the counts, and this
  ADR fixes it in the order D3 and D4 define them. *Rejected:* an
  unordered set of reasons, under which two implementations that both
  follow the text render different `skipped` lines; and `overlap` first,
  under which every other count would depend on the exit path.
- *Conservation:* `triggers` = `filtered` + Σ`skipped` + the number of
  `trade` lines (D12).

### D5. Levels and the R unit

- *Risk:* R = |reference − stop| in price units. This is planned risk
  (STOP 1 decision 2), so cost assumptions never change the unit.
- *Validity:* the stop needs σ · (reference − stop) > 0.
  - With `invalidation.atr@1`, an unready ATR or an offset that rounds to
    0 skips the decision as `no_risk` (ADR-055 D4's `Unavailable` causes).
  - Under either invalidation rule, a stop or a target outside the price
    range skips it as `no_risk` (ADR-055 D4: either barrier outside the
    range makes the race `Unavailable`). The levels are fixed at the
    decision, so no overflow comes before the entry fill (D10).
  - With `invalidation.beyond_extreme@1`, an unready ATR skips the
    decision as `no_risk`, checked before `stop_side`, because the stop
    needs ⟨b·ATR⟩ (D2 requires a ready ATR even at b = 0). *Why:* ADR-055
    D4 names an ATR that is not `Ready` as an `Unavailable` cause, and the
    `invalidation.atr@1` case above maps that cause to `no_risk`. One cause
    keeps one token whatever the rule, and D12's `skipped` line keeps its
    five reasons. *Rejected:* a new `atr_unready` token, which would split
    one cause by rule; a resolution error, since readiness depends on the
    data and not on the text.
  - With `invalidation.beyond_extreme@1`, a stop with
    σ · (reference − stop) ≤ 0 skips the decision as `stop_side`,
    equality included, since the stop needs > 0.
  - *The target checks follow `stop_side`,* because the target needs R:
    R outside the `i64` unit range, ⟨k·R⟩ rounding to 0, and a target
    outside the price range each skip the decision as `no_risk`. The
    price range is the `i64` unit range of ADR-055's barriers
    (`Barriers::around` checks only the addition and the subtraction), so
    a negative level is inside it. *Why:* this keeps one token per cause,
    ADR-055 D4's mapping, where an offset that rounds to 0 and a barrier
    outside the range both make the race `Unavailable`. *Rejected:*
    checking the target before `stop_side`, which needs an R that a stop
    on the wrong side does not have; and a new token, which would split
    one cause by level.
    (Refined by S4, #169.)
- *Offset rule:* the offset is ATR × m, rounded half to even once, the
  rule of `barrier_offset` (`crates/mie-domain/src/conditional/label.rs`).
  At m = `0.31333000` it equals the labels' 1h offset exactly, since
  31 333 000 / 10⁸ = 31 333 / 10⁵ (ADR-056 D4′).
- *All levels are fixed at the decision, from the reference, not from the
  fill.* Latency and slippage then move fills but never levels, so the
  direction of every cost assumption can be proved (S2), and the levels
  equal ADR-056's barriers (the S6 check). *Rejected:* levels from the
  entry fill, which would let R move with every cost assumption.

### D6. Fills, slippage, fees

- **Entry:** the first trade whose canonical key (ADR-028) is after the
  decision event and whose time is ≥ decision time + `latency`. It must
  come before the **deadline**, decision time + `max_hold_ms`; otherwise
  the decision ends `unfilled` and holds the position slot until the
  deadline (D8).
- **Exit monitoring** covers the trades from the entry fill trade
  (inclusive) with a time before the deadline.
  - A **touch** is a trade at or beyond a level (ADR-055 D5): for a long,
    a price ≤ stop or ≥ target; for a short, mirrored. The first touch in
    canonical order decides between stop and target. One trade cannot
    touch both levels, since the stop and the target lie on opposite sides
    of the reference.
  - The exit fills at the **first trade after the touching trade**, with
    no latency: stop and target are resting exchange-side orders placed
    with the entry, and a triggered order fills on the next print.
  - **Time exit:** with no touch before the deadline, the exit fills at
    the first trade with a time ≥ the deadline.
- *Why the fill trade is monitored:* a resting order placed at the fill is
  immediately marketable when the fill is already beyond it. With latency
  0 this also makes the monitored trades exactly ADR-055 D2's window.
- *Why the deadline counts from the decision:* it is the hypothesis's
  horizon, like the label window. Counted from the fill, latency would
  move the horizon too.
- *Latency applies to the entry only:* it is the alert-to-order delay of
  an informational system (ADR-010). Weak spot: the time exit is treated
  as pre-scheduled.
- **Slippage** is adverse: fill = ⟨trade price × (1 + σs)⟩ at entry and
  ⟨trade price × (1 − σs)⟩ at exit.
- **Fees:** taker on both legs (STOP 1 decision 5; the `docs/direction.md`
  fee tier), fee = ⟨taker × slipped fill⟩ per leg. `maker` is parsed and
  unused by registry v1, except by `target.r_multiple_maker@1`, whose
  target fills as a maker order (ADR-061 D6). (Extended by ADR-061, #172.)
- *Rejected:*
  - filling at the touching trade's own price: that print happened before
    any order could react to it;
  - filling at the level price: it ignores gaps through a level and is
    optimistic for stops;
  - latency on every leg: a resting order has no human delay.

### D7. Funding

- `funding.recorded@1` books every `FundingSettlement` ordered after the
  entry fill trade and before the exit fill trade. The cost per unit of
  base is ⟨σ × rate × p⟩, where p is the last trade price before the
  settlement (a settlement ranks after the trades of its millisecond,
  `crates/mie-domain/src/order.rs`). Positive means paid; the sign
  convention is the venue's (a positive rate makes longs pay).
- *Why the last trade price, not the mark price:* the archive imports no
  mark price (ADR-034 D2; `docs/data-availability.md`). The amount then
  errs by the basis as a fraction of itself: by 1 % of the funding amount
  at a 1 % basis.
- **Funding is never zero by omission:**
  - `funding.recorded@1` requires the sample to end at or before the
    chain's cutover, because live delivers no settlement event
    (`docs/data-availability.md`). This is checked before any drive
    (`FundingNotDelivered`, D13).
  - It also requires the chain's archive segment to replay `fundingRate`.
    *Why:* a chain configured without it (for example `aggTrades` +
    `metrics`) delivers neither a settlement nor a gap, so the cutover
    check alone would book zero funding by omission. Weak spot: the
    configuration is trusted to say what is replayed. Checked with the
    cutover, as the second cause of `FundingNotDelivered`. (Refined by S5,
    #170.)
  - A configured `fundingRate` with missing days yields a `MissingData`
    gap in one of two places (`crates/mie-adapter-binance/src/archive/replay.rs`,
    `crates/mie-adapter-binance/src/history.rs` module docs). Days followed
    by a later settlement before the cutover give a delivered gap. Days at
    the archive's tail, with no later settlement before the cutover, give
    only a trailing gap of the archive segment's own stream: the chain
    carries a series over the seam only into a live stream, and funding has
    none, so the chain's trailing gaps never hold it. The backtest's
    trailing gaps therefore add the archive segment's trailing funding
    gaps that start before the window's end, and D9's `funding_gap`
    covers both cases. The trades stream has the same tail when no live
    segment is read (no chain run, or a sample that ends before the live
    segment): the backtest then adds the archive segment's trailing
    trades gaps too, so an open position is censored `gap` at the gap's
    start instead of `end_of_data` (D9); they are observed after the
    sample's drive, so no decision changes. With a live segment the first
    run's seed gap already covers the hole, and adding them would count it
    twice. (Refined by S5's review, #170.)
  - Under `funding.recorded@1`, a `FeedGap` on `Stream::Funding` that
    meets the booking span censors the trade (`funding_gap`; the span,
    c and the trailing funding gaps are in D9).
- `funding.none@1` books no funding, and says so in the text. A funding
  gap then changes nothing, because nothing is booked.

### D8. Overlap

One position per spec (STOP 1 decision 3). It is busy from the decision
until the exit fill, the `unfilled` deadline or the censor. Every decision
in that time that passes checks 1–5 of D4 is skipped as `overlap`. When
one event emits the id more than once, its emissions go through D4's
checks in emission order. The first one that passes all of them opens the
position, and every later one is then an `overlap`. A skipped emission
does not take the slot.

*Why one position:* overlapping trades share one price path, so their
outcomes are not independent. A drawdown over them would count one move
several times, and the trade sequence would not be one equity path per
unit of base (D10). *Rejected:* independent overlapping trades, every
decision its own trade, for that reason. Their outcomes per decision are
what the labels already measure (ADR-055).

Part 2, moved unchanged: [D9. Censoring: ADR-055 D6's rules applied to the position; D10. Per-trade values; D11. Metrics and the regime split](060-backtest-semantics-on-spec-text-v1/02-d9-d11-censoring-values-metrics.md).

Part 3, moved unchanged: [D12. Outcome kind `backtest`; D13. Pipeline `research.backtest@1`; D14. `BacktestEngine` port; D15. Leakage guard; D16. Source, and what #33 inherits; D17. Where each number comes from](060-backtest-semantics-on-spec-text-v1/03-d12-d17-outcome-pipeline-guard-numbers.md).

### Out of scope

- Any code (S2–S5).
- Edits to existing ADRs; ADR-052 stays as it is.
- State-filter rules and `target.level@1` (#31).
- Spread and depth-walk slippage, maker legs and slippage calibration
  (#172).
- Walk-forward, the hold-out and an origin move (#33).
- Limit or maker entries, scale-outs, trailing stops and absolute sides.
- Reading any metric.
- The S6 check tool (#171).

## Consequences

- **What S2–S5 must pin**, as test obligations:
  - S2: D6, D7 and D9, including a touch by the fill trade, `unfilled`,
    finality and every censor reason; a funding gap inside a position's
    span, one that reaches back into a closed trade, a trailing funding
    gap and a funding gap under `funding.none@1` (no effect); an overflow
    at each event class; a chain restart; precedence at equal c;
  - S3: the D12 golden and the D10/D11 arithmetic; the golden covers
    every censor token, every `-` case, `regime=none` and a metric
    outside the range; tests pin the censor-token and event-kind name
    tables;
  - S4: the D2 errors, the D3 table and the golden spec not resolving;
    the `no_risk` skip of an unready ATR under
    `invalidation.beyond_extreme@1` and its order before `stop_side`
    (D5);
  - S5: the D13 order and errors, the first three checks opening
    nothing, and both causes of `FundingNotDelivered` (D7); the
    provenance lines equal to `research.replay_summary@2`'s; restarts,
    rejections, the unevaluated prefix and the trailing gaps reaching the
    simulator; and an end-to-end golden whose every value is derived by
    hand (refined by S5, #170);
  - #171: the check computes and asserts the overflow precondition
    (*Accept when* 4) before it compares anything.
- **The weak spots of spec text v1** (D1): exactly-once slots, the closed
  `fees` line and resolution after parsing. The first consumer that needs
  a repeated slot writes the v2 ADR.
- **The latency and time-exit weak spots** (D6): latency delays the entry
  only, and the time exit is treated as pre-scheduled, so a latency
  sensitivity understates the cost of a manual time exit.
- **The funding error bound** (D7): without a mark price, the funding
  amount errs by the basis as a fraction of itself.
- **S6 proves the engine, not a strategy.** Its check compares exits,
  times, levels and censors with independent labels; it reads no R value
  and no metric (#30 decision 6).
- **#33 inherits D16:** an origin-moving ADR and a `fundingRate` import
  (or `funding.none@1` with its bias) before any backtest reaches the
  calibration slice or the hold-out, and a settlement source before
  `funding.recorded@1` runs on live data.
- **The chain cutover dependency:** S6 needs #106's production cutover.
  ADR-052 is proposed, and the chain's dataset version includes the
  cutover (ADR-052 D5), so a run on a provisional cutover records a result
  tied to that chain.
- **Stream assumption of the S6 check:** the chain replays nine streams,
  the dataset was built from `aggTrades` + `metrics`. They are expected to
  yield the same trigger events: klines are a cross-check only and never a
  bar source (ADR-031, `docs/data-availability.md`), and no trigger rule
  reads a funding input (ADR-053 D2, D5–D7). The asserted 12 952 and the
  join catch a difference, and a fallback is a decision for the issue, not
  a tolerance.

## Alternatives considered

- **Spec text v2 first.** Orphans every stored result and fills no slot
  the backtest lacks (Approach, D1).
- **Levels from the entry fill.** R would move with every cost
  assumption, and the levels would no longer equal the barriers (D5).
- **Absolute sides** (`long|short`). Mirror-image setups would share one
  spec (D3).
- **A hand side mapping per family.** An interpretation no accepted ADR
  makes (D3).
- **Fill at the touching trade or at the level price.** The touching
  print happened before any order could react; the level price ignores
  gaps through a level and is optimistic for stops (D6).
- **Latency on every leg.** A resting order has no human delay (D6).
- **Unordered skip reasons, or `overlap` first.** The first lets two
  implementations of the text render different counts; the second makes
  every count depend on the exit path (D4).
- **Independent overlapping trades.** One price path counted several
  times in the drawdown (D8).
- **Dropping censored trades, or closing them as time exits at c.** The
  first hides the censor rate; the second books outcomes the data did not
  show (D9).
- **Archive or live as the source.** The research/live skew of ADR-052,
  and no settlements on live (D13).
- **No port, or an observer port.** The first fixes the service to one
  engine and leaves ADR-018's port unrealized; the second makes the drive
  loop part of the port surface (D14).
- **Floats.** The result text is the reproduction identity, and fixed
  point renders without a float-formatting rule (D10).
- **Quantile metrics.** Derivable from the stored trade lines, and a
  quantile choice would be a number without a source (D11).
- **A fresh labels build for the check.** A rebuild either reproduces the
  accepted content hash, and is then the same dataset at about 70 min
  more (ADR-057 *Acceptance*: 1:08:26 and 1:10:11), or does not, and then
  the check would compare against labels no accepted ADR measured. The
  accepted dataset is used, and a rebuild only stands in for it when it
  reproduces the hash (*Accept when*, item 4).

Part 4, moved unchanged: [Accept when](060-backtest-semantics-on-spec-text-v1/04-accept-when.md).
