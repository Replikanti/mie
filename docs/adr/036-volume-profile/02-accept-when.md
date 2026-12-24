# [ADR-036](../036-volume-profile.md), part 2: Accept when

## Accept when

The rules were pre-registered on #79 before any profile measurement was
read; changing one after the run would void it. Window W and the halves as
in *Context*. Profiles judged: `prior_day` and `composite_5d`, the two
`location.levels@1` consumes (ADR-044 D5); `utc_day` applies the same
definitions to a partial day. Every rule must hold in both halves.

- **A0, the run is valid.** 603 218 226 events and 0 domain rejections, and
  on every completed day the tool's own recomputation equals the engine's
  `prior_day` and `composite_5d` field by field. A failure voids the run as
  a tool or engine bug; it is never read as a result.
- **A1, the guard never binds.** No `OutOfRange` among the prior-day and
  composite profiles of W: `max_bins` bounds the cost of a corrupt print and
  must not filter real days.
- **A2, value edges within the consumer's tolerance.**
  `bin_size · 10 000 ≤ P_min · w`: VAL and VAH are placed to within one
  bin, and that error must not be coarser than the tolerance the auction
  classifier applies to them.
- **A3, LVNs exist on a typical day.** The median LVN count per profile is
  at least 1: an id empty on most days cannot be evaluated (ADR-013) and
  gives the registry nothing. No HVN bound (decision 6 makes one HVN
  certain) and no upper bound (A4 measures what it stood for).
- **A4, nodes are structure, not noise.** κ ≥ 0.5 for HVN and LVN, for the
  prior day and the composite, in each half (8 cells). Below 0.5 the nodes
  are closer to random placement than to reproducible structure; the
  threshold is a judgment, and it is conservative because κ is measured on
  half the volume.
- **A5, independent exact recomputation.** On the 15th of each month of W
  (12 days), `tools/reference/volume_profile_reference.py` reads the zips
  of D−1, D and D+1 (each sha256 checked against the #12 import ledger),
  keeps the rows whose `transact_time` falls in D, drops repeated rows as
  `ArchiveReplay` does, and must equal the engine's `prior_day` line for D
  exactly in total, low, high, POC, POC volume, VAL, VAH, value-area volume
  and every HVN and LVN. Pass: 12 of 12. Both sides are exact (decision 7),
  so a tolerance could only hide bugs; the script shares neither author,
  language nor binning path with the engine's own randomized test. One day
  per month exercises binning at every month's price level, chosen by
  calendar, not by outcome (the ADR-047 calendar rule).
- **C1, weekly cycle** (decides the composite length, not acceptance of
  `@1`): holds if Saturday's and Sunday's mean daily volumes are each below
  the lowest Monday–Friday mean in both halves. If it holds, the composite
  moves to 7 days (decision 2) and this ADR is accepted when that
  follow-up merges; if not, 5 days stays as a stated judgment.

Met 2026-10-11 for A0–A5 at `@1`, on main after #93:

- A0 PASS: 603 218 226 events, 0 rejections, prior_day 364 of 364 and
  composite_5d 360 of 360 days equal.
- A1 PASS: 0 `OutOfRange`.
- A2 PASS: 10 · 10 000 ≤ 57 758.6 · 6 (100 000 ≤ 346 551.6). 5, 20 and
  25 USDT would also pass; 50 USDT fails.
- A3 PASS: median LVN count prior_day 9 / 5, composite 14 / 11.
- A4 PASS: all 8 cells between 0.636 and 0.715 (*Context*).
- A5 PASS: 12 of 12 days exact. The engine's binning, day attribution
  and archive deduplication were checked once, by this run; CI does not
  repeat them. What CI pins is the level computation:
  `crates/mie-domain/tests/profile_reference.rs` runs `shape_levels` on the
  reference's 12 histograms and requires the reference's levels exactly,
  plus each node's edges and raw bin volume against the histogram.
- C1 HOLDS: weekend days below every weekday in both halves.

Full results of the `@1` run and the sha256 of the 36 archive zips:
<https://github.com/Replikanti/mie/issues/79#issuecomment-6106618884>.

Met 2026-10-11 for the 7-day composite (#96), on the #96 head before
merge, same window and rules:

- A0 PASS: 603 218 226 events, 0 rejections; the tool's recomputation
  equals the engine's `composite_7d` on 358 of 358 days (364 completed
  days less the 6 that close before a 7-day window exists), next to
  `prior_day` 364 of 364 and `composite_5d` 360 of 360, unchanged.
- A1, A3 and A4 hold for `composite_7d@1` on the composite-length table
  (*Context*), which this run reproduced exactly: 0 `OutOfRange`, LVN p50
  15 / 12, κ HVN, LVN 0.657, 0.665 / 0.714, 0.715. A2 does not depend on
  the composite length, and A5 concerns `prior_day` only.
- C1 HOLDS, so the composite location consumes is `composite_7d@1`
  (decision 2), shipped by #96 with `location.levels@2` and the ADR-044 M3
  re-run (ADR-044 *Measurements*). That was the follow-up C1 named; this
  ADR is accepted with it. Results:
  <https://github.com/Replikanti/mie/issues/96#issuecomment-6110025815>.

References: ADR-013, ADR-019, ADR-022, ADR-023, ADR-025, ADR-027, ADR-028,
ADR-029, ADR-031, ADR-033, ADR-034, ADR-035, ADR-044, ADR-047.
