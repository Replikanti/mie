# [ADR-050](../050-aggtrades-fold-from-the-trades-archive.md), part 2: Accept when; Acceptance

## Accept when

The #102 M3 acceptance run on the PR branch, after `trades` is imported for
2025-10-01 … 2026-06-09 and the controls 2026-06-10 and 2026-10-09, passes
all five:

1. **Coverage (rule A).** `mie replay --source archive --from 2025-10-01
   --to 2026-06-09` (fold) reports 0 unchecked days in the window. On each
   of the 32 measured days, trades folded minus edge trades folded equals
   the M0 count (2109 in total), the folded quantity minus the edge
   quantity equals the M0 quantity exactly (541.622 BTC in total), and
   unattributed is 0. With no uncovered trade left, rule A's lost set is
   empty, so A1, A2 and A3 pass on all 32 days. Unresolved is 0 on every
   day after 2025-10-01. The edge folds of every day and the totals of the
   220 unsampled days are recorded, unattributed and unresolved trades
   included.
   - Why the inner part: M0 measured inner trades only (Context), so the
     edge folds that D3 adds (#109 review) are not part of its 2109 trades
     or 541.622 BTC. Subtracting them keeps M0's numbers an exact check of
     the inner fold. Edge folds are recorded, not compared, because nothing
     predicts them.
   - Why unattributed 0 includes edge ids: an edge trade is the same kind
     of trade, the tail of `P`. One that does not match `P` would falsify
     D3 at the edge, and acceptance stops to examine it instead of
     accepting it as a gap.
   - Why unresolved 0 after the first day: every later day has its
     previous day in the replay, so its head trades resolve against that
     day's last range (D3). A nonzero count there means the carry failed,
     or a trade filed on D belongs below D−1's last aggregate, a shape no
     measured day has shown. Either stops acceptance. 2025-10-01's count,
     whose previous day is outside the replay (Consequences), is recorded.
   - The lookahead day 2026-06-10 (D6): the replay reads its `aggTrades`
     and `trades`, which are in the store, so the tail of 2026-06-09's
     last aggregate is checked and no `fold unchecked tail` line appears.
     06-10's status is listed with the window's days but is not one of
     them. The `fold summary` line sums every reported day, 06-10
     included, so the 252-day totals are the summary minus 06-10's
     per-day `fold` line. An edge fold on it is
     06-09's last aggregate's tail and is recorded with the edge folds; an
     inner fold, unattributed or unresolved trade on it fails control 5.
     Before #109 re-review N1 this tail was not checked at all.
2. **Determinism.** The same replay a second time prints byte-identical
   output. With `--trade-correction none` the event count is the same (plus
   one gap per unattributed or unresolved run, if any) and the
   event-stream hash differs. Peak RSS is recorded.
3. **Kline check, February window.** `mie archive-kline-check --from
   2026-02-05 --to 2026-02-07` reproduces 1658 mismatches under `none` and
   gives exactly 1608 under `fold`, and the mismatch set under `fold` is a
   subset of the set under `none`.
4. **Kline check, the 32 days.** On each day, one 1-day check per mode:
   every bar in the mismatch set under `fold` and not under `none` is a
   cross-boundary bar. A cross-boundary bar, per timeframe, is the bar of
   `P.transact_time` for a lost trade `u` whose own time lies in another bar
   of that timeframe. The set is computed from the raw `trades` and
   `aggTrades` rows, independently of either kline check.
   - Why not a plain subset: a cross-boundary fold moves quantity out of
     the bar the kline counts it in and into `P`'s bar, which can then
     disagree with a kline that matched under `none`. The trade's own bar
     mismatches in both modes (the quantity is missing there either way).
     This follows from D3's placement and is not a defect of the fold.
   - Amended after observation: the plan and the first version of this
     ADR required a plain subset, which overlooked this shape. The #102 M3
     run found 2 new mismatches on 2026-06-08 (1m 13:32 `volume`; 1m 13:44
     `volume`, `taker_buy_volume`). Both bars match under `none`: trades by
     time, aggregates by `T` and the kline all give 617.675 and 184.202
     BTC. The independent computation over all 32 days gives 26 lost
     trades in another minute than `P` (all on 2026-06-08, the M0 count),
     5 cross-boundary bars, 3 of them already mismatched under `none`.
     The 2 new mismatches are both cross-boundary bars, and no day has a
     new mismatch outside the set. The amendment would not pass a fold
     that mismatches a bar for any other reason.
5. **Controls 2026-06-10 and 2026-10-09.** Precondition: the store holds
   the `trades` of D and the `aggTrades` and `klines` of D−1 and D (D6).
   Per control day D, a fold replay `--from D−1 --to D` reports D `clean`,
   with 0 unresolved, or `corrected` with only edge trades folded into
   D−1's last aggregate (0 inner folds, 0 unattributed, 0 unresolved). The
   kline-check mismatch lists of D are identical in both modes. The
   one-day replays of D in both modes have identical event-stream hashes
   and final states, unless the one-day fold reports unresolved head
   trades. In that case, the only difference is their one gap at the
   window start and the bars it marks.
   - Why D−1 in the window: D's first trades may lie in D−1's last
     aggregate (the 706/707 shape). A one-day replay cannot see that range,
     so it reports them unresolved by design (D3), which does not mean
     anything is lost. `clean` is judged where the range is in the
     replay. The kline check needs no wider window, because it already
     reads the minute before D (Consequences).
   - Why an edge fold into D−1's last aggregate passes: D7 counts it on
     D, the day of its `trades` file, but the aggregate it restores is
     D−1's (06-09 in the defect window, 10-08 unchecked), which lies
     outside the control's question: whether a loss-free day's own
     aggregates stay unchanged. AW1 sees the same fold on 06-10's
     lookahead status.
   - The `fold unchecked tail D` line and its trailing gap: the store has
     no `trades` of D+1 (2026-06-11, 10-10), so the tail of D's last
     aggregate cannot be checked (D4). It is expected and does not fail
     the control. Its gap is not delivered, so the hashes and final states
     above compare as before. Importing D+1 is not required: D7 counts
     such a trade on D+1, not on D, and D+1 would then be a checked last
     day whose own tail needs D+2, so the line would move by a day rather
     than go away.

## Acceptance

Accepted 2026-10-12 after the #102 M3 run on the PR branch (`c18ffa1`), with
item 4 amended as recorded there. The fold replay of 2025-10-01 …
2026-06-09 passed with 0 unchecked days, 0 gaps and 0 domain rejections.
All 32 measured days match M0 exactly (2109 inner trades, 541.622 BTC),
with 0 edge folds and 0 unattributed or unresolved trades on every day,
2025-10-01 included. Over the window the fold corrects 164 of 252 days:
4572 aggregates, 38 312 trades, 6002.815 BTC. The 220 unsampled days
contribute 132 corrected days, 36 203 trades and 5461.193 BTC, again with 0
unattributed and 0 unresolved. A second replay printed byte-identical
output (event-stream `466071660:dc99967b06f94ba9`). `none` delivers the
same 466 071 660 events under a different hash
(`466071660:6b9fbcee00530d30`). Peak RSS was 390 MiB and wall time 35–44
min. The kline check gives 1658 → 1608 on the February window. On the 32
days, every new mismatch is a cross-boundary bar: 2 bars on 2026-06-08.
Both controls are `clean`, with identical hashes, final states and kline
mismatch lists in both modes. Full results:
https://github.com/Replikanti/mie/issues/102#issuecomment-6120345486

References: ADR-003, ADR-022, ADR-028, ADR-030, ADR-031, ADR-034, ADR-038,
ADR-039, ADR-040, ADR-045, ADR-047, ADR-048. Issues: #88, #90, #102.
