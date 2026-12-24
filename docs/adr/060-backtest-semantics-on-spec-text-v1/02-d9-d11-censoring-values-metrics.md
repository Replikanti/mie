# [ADR-060](../060-backtest-semantics-on-spec-text-v1.md), part 2: D9. Censoring: ADR-055 D6's rules applied to the position; D10. Per-trade values; D11. Metrics and the regime split

### D9. Censoring: ADR-055 D6's rules applied to the position

- **Censor time c**, as for a label opened at the decision, with its
  reason token (D12):
  - a trades `FeedGap` (`gap`): max(gap start, decision time);
  - a rejected trades-stream event (`rejected`): ADR-055 D6's min rule;
  - end of data (`end_of_data`): max(decision time, the last accepted
    trades-stream event's time), the form of ADR-055 D6's end-of-data
    rule;
  - a chain restart (ADR-052 D4; `chain_restart`): the same max, taken
    over the trades-stream events accepted before the restart;
  - a funding gap (`funding_gap`, D7), under `funding.recorded@1` only:
    a `FeedGap` on `Stream::Funding` hits a trade when its closed interval
    `[start, end]` meets D7's booking span, that is, when `start` is
    before the exit fill trade's time (or the position is still open) and
    `end` is at or after the entry fill trade's time. c = max(gap start,
    entry fill time). The test is on times, not on canonical order: a gap
    is ordered at its end, before the trades of that millisecond
    (`crates/mie-domain/src/order.rs`), so a gap that ends in the entry
    fill's millisecond, observed before the fill trade and even before the
    decision, still hits. A settlement there would rank after the fill and
    be booked (D7). (Refined by S2, #167, review of the simulator PR.)
    *Why:* ADR-055 D6's uniform rule puts c where the
    unknown begins, bounded below by the start of the span the value
    reads. Funding is booked from the entry fill (D7), and a pending entry
    books nothing, so the bound is the fill and not the decision;
  - a rejected `Stream::Funding` event (`funding_gap`), under
    `funding.recorded@1` only: a rejected settlement hits a trade when
    D7's booking span holds the event's time, that is, when the time is at
    or after the entry fill trade's time and before the exit fill trade's
    time (or the position has no exit fill). c = max(event time, entry
    fill time). A rejected funding `FeedGap` hits by its declared interval
    `[start, end]`, with the rule and the c of an accepted funding gap
    above. A rejected funding `FeedGap` with `start > end` (the engine's
    `InvalidGap`) declares no interval, so it hits as the point at the
    event's time, its `end`, with a rejected settlement's rule and c.
    Under `funding.none@1` all of these are ignored, like a funding gap. *Why:* the engine
    can refuse a `FundingSettlement` (`OutOfOrder`, `Duplicate` or
    `Overflow`, `StateError` in `crates/mie-domain/src/state.rs`), and
    skipping it would book zero funding by omission, which D7 forbids. Its
    cause is a funding gap's, a settlement value missing from the span, so
    it takes that token and that c rule. *Rejected:* ignoring the event,
    which is zero by omission; the `rejected` token, which names a
    trades-stream cause, the class *Accept when* 4(b) compares with the
    labels; and a seventh token for one cause. Weak spot: a `Duplicate`
    rejection loses no value and still censors the trade. S6 asserts
    `rejections 0`, so it is unaffected. *Why the interval for a rejected
    gap:* the gap declares every instant of `[start, end]` possibly
    missing, and it is the same statement whether or not the engine took
    it. The event's time is the gap's end, so checking only that point
    would let a refused gap covering the whole span book zero funding,
    the omission D7 forbids, while an accepted copy censors. *Rejected:*
    the point at the gap's end, for that reason. *Why the point for an
    inverted gap:* its bounds name no instants, and read as an interval
    they would put c = max(start, entry fill time) after the event, so
    the slot would be freed before c, a later decision would open beside
    a live trade (D8), and that trade's censor would not be final in time
    and give way to `end_of_data`. The event's time is the one instant the
    feed gave, so censoring there keeps D7's no-omission rule. *Rejected:*
    ignoring it, which is zero by omission. (Refined by S2, #167, STOP 1
    decision 1; the gap cases by the review and the re-review of the
    simulator PR.)
  - an overflow (`overflow`, D10): the time of the event whose value
    overflowed, that is the entry fill trade (E′, the entry fee,
    displacement), a monitored trade (MFE, MAE), a settlement (funding)
    or the exit fill trade (X′, the exit fee, gross, net).
- `funding_gap` and `overflow` censor the trade outright, even when its
  exit would stand by the rule below: they make a value on the line
  unknown, not the path.
- **Precedence:** when one trade gets several censors, the earliest c
  wins, and at equal c the first one applied stays (ADR-055 D6;
  `crates/mie-domain/src/conditional/label.rs` replaces a censor only
  when the new c is strictly earlier).
- **When an outcome stands:** it is fixed by the trades **strictly before
  c**. A stop or target exit stands when its touch is before c. A time
  exit stands when its deadline is ≤ c, because the window
  `[entry, deadline)` is then complete. An `unfilled` decision stands
  under the same rule, deadline ≤ c: the window `[decision, deadline)`
  then holds every trade that could have filled the entry, so a pending
  entry whose deadline is ≤ c ends `unfilled`, not censored. Everything
  else is censored at c: open positions, pending entries, and exits
  decided at or after c. Every exit that stands has an observed fill: the
  provider opens a gap at the last delivered trade (ADR-055 D6,
  *Emission*). (The `unfilled` case refined by S2, #167: D6 and this list
  named the outcome and its slot, not the rule.)
- **Finality:** a trade is final once a trades-stream event is observed
  in a later millisecond than its touch, or at or after its deadline (a
  time exit or an `unfilled` decision). A censored trade is final once a
  trades-stream event at or after its c is observed. This is ADR-055 D6's
  emission rule: a label is emitted once the trades are known up to its
  censor time or window end, and a censored label once they are known up
  to c. A later gap reaching back into a final trade does not reopen it;
  it is counted in `reach-backs`. (The censored case refined by S2, #167:
  without it a censored trade would stay replaceable by every later
  reach-back, which the labels never are.)
- **A funding gap is never a reach-back.** It censors whenever it is
  delivered, including after the trade has closed, for two reasons:
  finality is trades-stream finality and does not cover funding, and the
  result is written only after `finish`, so nothing has been emitted that
  would need reopening. The slot history (D8) does not change.
- At the sample end the driver passes the trades-stream trailing gaps,
  then finishes (the ADR-055 D6 contract). Under `funding.recorded@1` it
  also passes the `Stream::Funding` entries of `trailing_gaps()`,
  together with the trades entries in canonical order, before `finish`.
  *Why:* a trailing gap is listed, not delivered (ADR-055 D6, *Trailing
  gaps*), and without it a missing last month would book zero funding,
  which D7 forbids. A funding gap moves no trades-stream time and closes
  nothing. Nothing runs past the sample, so a result depends only on
  `[origin, sample end)`.
- Censored trades keep their fields up to c and are counted, but they are
  excluded from every metric, because their outcome is unknown.
- *Why these rules:* they are what the trades stream can prove about
  coverage, and copying them makes the S6 check exact.
- *Rejected:* dropping censored trades from the result, which would hide
  the censor rate and leave S6 nothing to compare with the labels'
  censors; and closing a censored position as a time exit at c, which
  would book an outcome from trades the data did not show (ADR-055 D6
  keeps only what is resolved strictly before c).

### D10. Per-trade values

Values are per unit of base, so no position size enters a result (the
capital and the risk per trade stay out of this repository,
`docs/direction.md`). Symbols: e and x are the prices of the entry and
exit fill trades, E′ and X′ the slipped fills (D6), fees the sum of both
legs' fees, funding the D7 sum.

- gross R = σ(x − e) / R, on trade prices;
- net R = (σ(X′ − E′) − fees − funding) / R;
- displacement = σ(e − reference) / R; positive means adverse;
- MFE and MAE, in R: MFE = max(0, max σ(p − e)) / R and
  MAE = max(0, max σ(e − p)) / R, with p over the trades from the entry
  fill trade through the exit fill trade. Both are ≥ 0. *Why R:*
  `docs/direction.md` (*Net outcome*): "Every outcome is measured in R".
  A mean of price excursions over trades would mix volatility regimes
  and mostly restate the regime, ADR-055 D4's argument, and R is an ATR
  multiple. Price units can still be derived as value × `risk`.
  *Rejected:* price units.
- Each R value is (price units × 10⁸) / R units, rounded half to even
  once, to 8 decimals: the ADR-027 decimal form that result text v1
  already uses.
- Arithmetic is i128 integer, with no float. Overflow is checked and
  censors the trade as `overflow` (c in D9); it never wraps. Overflow
  means an i128 step overflowing, or a value leaving the i64 range of
  10⁻⁸ units, which is the range of `Price` and `Rate` (ADR-027,
  `crates/mie-domain/src/num.rs`). That keeps every rendered value
  readable by the existing decimal parser.
- *Rejected: floats*, which ADR-027 allows for derived statistics. The
  result text is the identity used for reproduction, and fixed point
  renders in the existing form without a float-formatting rule.

### D11. Metrics and the regime split

- **Counts:** `trades` (target, stop and time exits), `censored`,
  `unfilled`.
- **Over `trades`:**
  - expectancy (mean net R) and mean gross R;
  - profit factor = Σ positive net R ÷ |Σ negative net R|, `-` with no
    losing trade or no trade;
  - win rate = the share of trades with net R > 0;
  - max drawdown = the largest fall of cumulative net R from its running
    peak, which starts at 0, in exit order (equal to decision order under
    D8). It is the magnitude peak − trough, so it is ≥ 0 and rendered
    without a sign: "largest fall" alone fixes none, and a fall is the
    quantity a reader compares across results. (Refined by S3, #168.)
  - time to target = the mean of (touch − decision) over target exits,
    in integer ms: Σ(touch − decision) ÷ the number of target exits,
    rounded half to even once;
  - mean MFE, MAE and displacement.
- Sums are exact over the per-trade values, with one half-to-even rounding
  at each final division (`div_half_even`, which S2 moves to `num.rs`).
  Every mean and the win rate are one rounding of an exact sum divided by
  a count, and profit factor is one rounding of Σ positive net R divided
  by |Σ negative net R|, each scaled by 10⁸ for the 8-place values. Max
  drawdown takes no rounding: it is a difference of two exact cumulative
  sums of the trades' net R values. Why: anyone can re-derive every metric
  from the stored trade lines with integer arithmetic.
- *Why integer ms for time to target:* the ms is the resolution of event
  time (ADR-028) and the unit of every time in result text v1 (`origin`,
  `sample`, `latency`) and of ADR-057's `time_to_event_ms`. *Rejected:*
  8 decimals, which would put a second time form into one text.
- *Means only, no quantiles:* the trade lines hold every value, so any
  other statistic can be derived from the stored result, and a quantile
  choice would be a number without a source.
- **Regime split:** one metrics line per regime feature of the spec's set
  and per label, `LOW` … `EXTREME` and then `-` (unready). Every line is
  rendered even when its bucket is empty, so the set of lines does not
  depend on the data. A bucket's drawdown runs over that bucket's trades
  only.

