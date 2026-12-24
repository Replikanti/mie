# [ADR-060](../060-backtest-semantics-on-spec-text-v1.md), part 4: Accept when

## Accept when

S6 (#171). It runs under an 8 GB memory cap and a 400 % CPU cap, the caps
of the label runs it is checked against (D17).

1. **The spec:**
   - `sample 1759276800000 1790812800000`, with `data` as
     `mie replay --source history` prints it for that window;
   - `features`: the closure of `trigger.effort_result.5m@1`,
     `trade.last_price@1`, `volatility.atr.1h@1` and
     `volatility.regime.1h@1`;
   - `state-filter none`, `regime-filter none`,
     `location location.any@1`;
   - `trigger trigger.fires@1 feature=feature:trigger.effort_result.5m@1`;
   - `entry entry.next_trade@1 side=text:with`;
   - `invalidation invalidation.atr@1 atr=feature:volatility.atr.1h@1 multiple=rate:0.31333000`;
   - `target target.r_multiple@1 max_hold_ms=int:3600000 r=rate:1.00000000`;
   - `fees maker=0.00020000 taker=0.00050000`,
     `slippage slippage.fixed@1 rate=rate:0.00000000`,
     `funding funding.recorded@1`, `latency 0`.
2. **Reproduction:** the first run prints `recorded <key>` and the second
   `reproduced <key>`. The result file's SHA-256 is the same before and
   after the second run.
3. **Provenance (asserted):** `stream 604001515:<hex>`, `rejections 0`,
   `prefix-data -`, `effective-origin -`, `triggers 12952`.
4. **Independent check** against the year dataset of ADR-057's
   *Acceptance*, content hash
   `47d9cb621aff5d1c361308c9935d183a66ea91594102d269b437c8fce549a683`.
   `mie conditional verify` must PASS on it first, or a rebuild with
   ADR-057's recorded command must reproduce that hash.
   - **Overflow precondition, asserted before any comparison.** No record
     bounds R from below, so the text alone cannot derive the expected 0
     for `overflow` in (b). The check computes a sufficient condition
     instead. A FAIL is a decision for the issue, not a tolerance.
     - *Inputs:*
       - R_min is the smallest `upper` − `contexts.reference` over the
         compared decisions' 1h `outcomes` rows that are not
         `unavailable`, read from the ADR-057 dataset. By (c) and D5 this
         is exactly the smallest `risk` the backtest uses.
       - The year's trade-price range [P_lo, P_hi] =
         [57 758.6, 126 208.5] USDT was measured over every trade of the
         same window (ADR-036, *Measurements behind the numbers*). The
         later fold changes quantities only: the aggregate "keeps its id,
         price, `transact_time` and side" (ADR-050 D3), so the range
         still holds.
       - S = Σ|rate| over the sample's 1 095 settlements (D17), read from
         the year's 12 monthly `fundingRate` files.
     - *Bound:* the numerator of every R value (D10) is at most
       B = (P_hi − P_lo) + (2 · taker + S) · P_hi + 1 097 units:
       - every price the backtest reads is a trade price (reference, e,
         x, the monitored trades, the funding price p), so the price
         differences behind gross, displacement, MFE and MAE are at most
         P_hi − P_lo;
       - with slippage 0, E′ = e and X′ = x;
       - the two fees add at most 2 · taker · P_hi;
       - funding adds at most S · P_hi, because a trade books a subset of
         the sample's settlements;
       - the 1 097 units are one rounding unit per fee (2) and per
         settlement term (1 095).
     - *Assert:* B ≤ 2⁶³ − 1 units, so fees and funding stay in the i64
       range (D10); and B · 10⁸ < (2⁶³ − 1) · R_min, so every R value
       stays in range after its single rounding (D10). Together these rule
       out every `overflow` censor on the year, which derives (b)'s
       expected 0 from recorded and computed inputs. The check prints PASS
       or FAIL together with R_min and S; neither is an outcome value, so
       the blindness of item 5 holds.
     - *Rejected:* a lower bound on ATR_1h or on R that no record gives (a
       number without a source); excluding overflow-censored trades from
       the comparison, which would hide a wrongly flagged overflow.
   - (a) **Join:** every decision joins the dataset's trigger records of
     the id at the same `decision_time`, `event_kind` and `event_seq`.
     Their count is 12 952.
   - (b) **Outcomes:** each decision except an `overlap` skip is compared
     with its 1h `outcomes` row:
     - target ↔ `upper` for a long and `lower` for a short, stop the
       reverse, with `exit_at` = `race_at`;
     - time ↔ `neither`;
     - `unfilled` ↔ `neither` with `last` NULL;
     - censored ↔ `censored` with the same reason
       (`race_censor_reason`) and `race_censor_at` = c;
     - `stale_reference` ↔ a row whose window censor (`censor_reason`,
       `censor_at`) is `stale_reference` at the decision time, with race
       `censored` or `unavailable`. The labeler censors a label with a
       stale reference as a whole at the decision. The race is `censored`
       with `race_censor_reason` `stale_reference` when the label has
       barriers, and it stays `unavailable` when it has none (no
       reference, an unready ATR, an offset that rounds to 0 or a barrier
       outside the range), because an unavailable race stays unavailable
       under every censor (ADR-055 D6;
       `crates/mie-domain/src/conditional/label.rs`, pinned by the test
       `a_gap_since_the_last_trade_makes_the_reference_stale`). D4's order
       puts `stale_reference` before `no_risk`, so a stale decision
       without barriers is a `stale_reference` skip, never a `no_risk`
       one;
     - `no_risk` ↔ race `unavailable` with no `stale_reference` window
       censor at the decision;
     - `no_side` must be 0, because the aggressor is always set;
     - `chain_restart`, `funding_gap` and `overflow` have no label
       counterpart, so each counts as a mismatch. Expected count: 0.
       `effective-origin -` is asserted (item 3), so there is no restart,
       and the year has 0 missing `fundingRate` months
       (`docs/data-availability.md`), so there is no funding gap. The
       expected 0 for `overflow` comes from the overflow precondition
       below.
   - (c) **Levels:** (stop, target) = (`lower`, `upper`) for a long or
     (`upper`, `lower`) for a short, and `reference` =
     `contexts.reference`, exactly to the price unit.
   - **Expected mismatches: 0, derived and not tolerated:**
     - latency 0 makes the entry fill trade the first trade of ADR-055
       D2's window, and the monitored trades the window's (D6);
     - the offset rule is identical (D5), and ATR_1h = `state.atr`
       (ADR-056 *Measurement*: 0 scale mismatches at 560 796 records), so
       with k = 1 the levels are the barriers;
     - touch and tie follow ADR-055 D5;
     - the stale condition is ADR-055 D6's (D4), and D4's order splits
       stale decisions from decisions without barriers exactly as the
       labeler's window censor and race do (above);
     - the censor times and the strictly-before rule follow ADR-055 D6
       (D9).
   - The difference between entry and reference moves only fill prices,
     which the label does not hold, so it cannot cause a mismatch.
     Fill-to-fill gross R is not in the label. It is pinned by S2's
     hand-computed fixture and S5's end-to-end test.
5. **Blindness:** the check prints only the join count, the mismatches
   per class, the non-outcome counts (filtered, skipped by reason,
   censored, unfilled) and the overflow precondition (PASS or FAIL, R_min
   and S). It prints no exit-kind counts, no R values and no
   `metrics` line (#30 decision 6).
6. **Reachability, flagged now:**
   - The chain needs #106's production cutover (*Consequences*).
   - The dataset must exist, or must be rebuilt (about 70 min, ADR-057
     *Acceptance*).
   - The check is a tool written from this text that shares no backtest
     code. It belongs to #171.

Anything else fails: a `FAIL: …` line, a `Diverged` result, another count
or provenance value, a single mismatch, or a changed file.
