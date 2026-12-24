# [ADR-060](../060-backtest-semantics-on-spec-text-v1.md), part 3: D12. Outcome kind `backtest`; D13. Pipeline `research.backtest@1`; D14. `BacktestEngine` port; D15. Leakage guard; D16. Source, and what #33 inherits; D17. Where each number comes from

### D12. Outcome kind `backtest`

A result text v1 outcome kind (ADR-040 D6), with a new `PIPELINE_KINDS`
entry `("research.backtest", 1, "backtest")`
(`crates/mie-domain/src/research/result.rs`). After `outcome backtest`, in
order:

1. the twelve provenance lines of `history-replay-summary`, with
   unchanged grammar (ADR-052 D10); `engine-features` and `state-encoding`
   give the result key's engine;
2. `triggers <n>`, `filtered <n>`,
   `skipped overlap=<n> stale_reference=<n> no_side=<n> no_risk=<n> stop_side=<n>`,
   `reach-backs <n>`;
3. one `trade` line per taken decision, in decision order;
4. the `metrics` lines (D11): `all` first, then the buckets.

`-` marks an undefined value. Parsing is strict and canonical-only
(ADR-040 D6).

- The metric lines are a function of the trade lines and the spec's
  regime features: the result stores the trade lines, and the metric lines
  are rendered from them. A text whose metric lines differ from what its
  trade lines give is not canonical, so a stored result cannot carry
  metrics that contradict its trades. *Rejected:* storing the metrics next
  to the records, a second copy of a derived value that parsing would have
  to cross-check. (Refined by S3, #168.)
- Strict parsing also refuses, as a malformed line: a `trade` line whose
  `-` fields are not its exit kind's shape (below), trade lines whose
  decision keys decrease (equal keys are allowed, since two decision
  events can share a `CanonicalKey`), counts that break D4's conservation
  (reported on the `triggers` line), and a `regime=` list whose length is
  not the number of regime features in the spec's set. Parsing checks the
  structure only; re-deriving a line's values from e, x and the costs is
  the acceptance check's job (#171). (Refined by S3, #168.)
- The outcome's fields are public, so a value can break these rules while
  its text still renders. `ExperimentResult::validate` runs the same
  checks on the value, with the error `parse` gives for its text, and the
  result store refuses a value that fails them before writing
  (`ResultStoreError::Invalid`). Stored, such a text would never read
  back, and since the store never overwrites, every later read and append
  of its experiment would fail. *Rejected:* a parse round trip inside the
  store, which repeats the spec resolution and leaves the rule outside the
  domain. (Refined by S3's review, #168.)

**The `trade` line:**

```
trade <decision ms> <event_kind> <seq> side=<long|short> regime=<labels> reference=<price> stop=<price> target=<price> risk=<price> entry=<ms>:<price>|- exit=<target|stop|time|unfilled|censored> exit_at=<ms> fill=<ms>:<price>|- funding=<price>|- gross=<R|-> net=<R|-> displacement=<R|-> mfe=<R|-> mae=<R|-> censor=<reason|->
```

- The decision key is positional: `CanonicalKey`'s (time, kind, seq)
  (`crates/mie-domain/src/order.rs`) in ADR-057's column order
  (`decision_time`, `event_kind`, `event_seq`). Time and seq are decimal
  integers. The kind uses the strings of ADR-057 D2's `event_kind_name`.
  That table lives in the parquet adapter, which the domain cannot
  import, so S3 adds a domain table with the same strings, pinned by a
  test. Every other field is `name=value`, in the fixed order shown.
  *Why the event key:* it is ADR-055 D1's join key (`decision_time`,
  `event_kind`, `event_seq` on ADR-057's `contexts`), so S6 joins without
  any mapping.
- `side` is σ as D2 names it (long +1, short −1).
- `regime` holds the label at the decision of each regime feature in the
  spec's set, comma-separated in feature-id order. Labels are `LOW` …
  `EXTREME` (spec text v1's upper-case form) or `-` when unready. The
  value is `none` when the set has no regime feature, which is spec text
  v1's `none` for an empty list.
- `reference`, `stop`, `target`, `risk` (R, in price units) and `funding`
  use the 8-place price form. `funding` is per unit of base, with
  positive meaning paid (D7). Under `funding.none@1` it is `0.00000000`
  on target, stop and time lines, and `-` on `unfilled` and `censored`
  lines as under `funding.recorded@1` (the `-` cases below). *Why:* the
  set of `-` fields then depends on the exit kind only, never on the
  funding rule, so a parser checks one shape per exit kind. *Rejected:*
  `0.00000000` on every line under `funding.none@1`, which would make the
  line shape depend on the rule.
- `entry` and `fill` hold the time and price of the fill **trades** (e,
  x), not the slipped fills. E′, X′ and both fees follow from e and x,
  the spec's `slippage` and `taker`, by D6, so every value on the line
  can be re-derived with integer arithmetic (D11's reason). *Rejected:*
  storing E′, which would lose e to rounding.
- `exit_at` is always set: the touch, the deadline or c.
- The `-` cases:
  - `entry`, `displacement`, `mfe` and `mae` are `-` when there is no
    entry fill, or on a censored line whose entry fill trade is not
    strictly before c;
  - `fill`, `funding`, `gross` and `net` are `-` on `unfilled` and
    `censored` lines;
  - any value whose computation overflowed is `-`;
  - `censor` is `-` exactly when `exit` is not `censored`.
- On a censored line, `mfe` and `mae` cover the trades strictly before c
  and are lower bounds (ADR-055 D6).
- Under a book slippage rule only, every `trade` line ends with
  `entry_slipped=<price|->` and `exit_slipped=<price|->` after `censor=`:
  E′ and X′ then depend on the book and cannot be re-derived from e, x and
  the spec. Under `slippage.fixed@1` the line is exactly as above
  (ADR-061 D5). (Extended by ADR-061, #172.)

**The censor reason tokens:** `censor=` takes exactly `gap`, `rejected`,
`end_of_data`, `chain_restart`, `funding_gap` and `overflow` (D9), and
`no_book`, a fill a book slippage rule cannot price (ADR-061 D4).
(Extended by ADR-061, #172.)

- The first three are the strings of `CensorReason::as_str`
  (`crates/mie-domain/src/conditional/label.rs`) and therefore ADR-057's
  `race_censor_reason`, so S6 compares the text directly. The backtest
  defines its own enum with these strings, because D15 keeps it off
  `label::`. S3 pins the name table with a test, as ADR-057 D2 pins its
  tables.
- `stale_reference` is a skip in the backtest (D4) and never a censor
  token.
- `chain_restart` is the name ADR-052 D6 already uses for the journal
  record of the same event.

**The `metrics` lines:**

```
metrics all <fields>
metrics <regime feature id@N> <LOW|MEDIUM|HIGH|EXTREME|-> <fields>
<fields> = trades=<n> censored=<n> unfilled=<n> expectancy=<R|-> mean_gross=<R|-> profit_factor=<x|-> win_rate=<x|-> max_drawdown=<R|-> time_to_target=<ms|-> mean_mfe=<R|-> mean_mae=<R|-> mean_displacement=<R|->
```

- The bucket form copies spec text v1's `regime-filter <id@N> <LABEL,…>`:
  the feature key, then one label. Buckets come in feature-id order (the
  canonical spec sorts features by id), with labels in the order `LOW`,
  `MEDIUM`, `HIGH`, `EXTREME`, then `-`. A spec set without a regime
  feature gives only the `all` line.
- Field names are the Research Lab brief's metric list (expectancy,
  profit factor, win rate, MFE / MAE, drawdown, entry displacement,
  time-to-target) in snake_case. That is the pair-name grammar of spec
  text v1 rule references (`[a-z][a-z0-9_]*`), which the `skipped` line
  and the `trade` line (`exit_at`) use too, so every pair name follows
  one grammar. Line keys stay kebab-case, as in result text v1
  (`effective-origin`) and in this kind's `reach-backs`. Fields come in
  D11's order.
- Value forms: `<n>` is a decimal integer. R values, `profit_factor` and
  `win_rate` use the signed 8-place form of `num.rs` (`-0.12345678`, with
  zero as `0.00000000`). `win_rate` is a fraction from 0 to 1, not a
  percent; that is `Rate`'s dimensionless form (ADR-027).
  `time_to_target` is in ms (D11).
- `-` appears in these cases: every mean and `win_rate` when `trades=0`;
  `time_to_target` with no target exit; `profit_factor` with no losing
  trade or no trade (D11); and any metric whose value leaves the i64 unit
  range (D10). Two metrics can leave it: `profit_factor`, an unbounded
  ratio, and `max_drawdown`, a sum over trades whose values are each in
  range. A mean of in-range values lies between their extremes, and
  `win_rate` lies in [0, 1], so neither can. `max_drawdown` is
  `0.00000000` with no trade, because the running peak starts at 0 (D11).

### D13. Pipeline `research.backtest@1`

- **Source:** the history chain only (STOP 1 decision 7; ADR-052 D10:
  every pipeline that reads Market State runs on the chain). *Rejected:*
  `--source archive` or `live`. Their engine starts at the window's first
  event, so the state at a decision would depend on where the sample
  begins, and it would differ from the state live holds at the same
  instant: the research/live skew that ADR-052 removes by driving both
  from one fixed origin (ADR-052 *Context*). Live also delivers no
  settlement event (D7).
- **Key:** (experiment id, `research.backtest@1`, engine key), for
  ADR-052 D10's reason: keyed without the engine, the store would block
  the experiment for good at the next catalog change or encoding bump.
- **CLI:** `mie experiment run <spec> --config <ingest config with
  [history]> --results <dir> --source history --pipeline backtest`.
  `--pipeline backtest` with any other source fails. `mie experiment
  validate` gains a second stage that prints resolution errors, without
  changing which texts parse.
- **Run order:**
  1. Before any drive, with nothing stored on failure, in this order: the
     feature set (ADR-040 D4), resolution of the rules (D2), funding
     coverage (D7), a sample before the origin (ADR-052 D10), then open
     the sample and check `data` (ADR-040 D5). *Why:* the first three are
     pure, so an unresolvable spec or a spec without funding coverage
     opens no file at all, which is stronger than "before any drive"; and
     D14's port takes a resolved plan, so the data check, which the engine
     makes when it opens the sample, cannot come before resolution.
     (Refined by S5, #170.)
  2. Then ADR-052 D10's order: the prefix drive (not evaluated), then the
     sample drive through `drive_chain_with`, so restarts reach the
     simulator; then the trailing trades gaps (and, under
     `funding.recorded@1`, the trailing funding gaps, D9) and finish.
  3. Compute the metrics and store the result as `Recorded`, `Reproduced`
     or `Diverged` (ADR-040 D7).
- **New `ResearchError` variants:** `Unresolved` (every resolution error)
  and `FundingNotDelivered` (the sample end and the cutover, or no cutover
  when the archive does not replay `fundingRate`, D7).

### D14. `BacktestEngine` port

- `mie_ports::outbound::BacktestEngine` has one method. It runs a
  resolved plan over the spec's sample and returns the domain's run
  output, before metrics: the chain provenance values, the trade records
  and the counts. Its errors are the provider, data, feature and sample
  variants of `ResearchError`.
- `mie_app::backtest` implements it on the chain, driving the domain
  `Simulator` and rule evaluator through `drive_chain_with`.
  `BacktestService`, next to `ExperimentService` and sharing its feature
  check and store logic, holds it and keeps resolution, the funding check,
  metrics, rendering and the store, and the port takes the
  `MarketStateEngine` the service built and checked for the spec's feature
  set, so that check runs once and in one place (refined by S5, #170).
  `mie-cli` wires it.
- *Why:* the Research Lab brief ("Concrete engines can be replaced
  without changing the research-domain rules"), and ADR-018 lists the
  port. Every engine is judged by the same metric code and store rules,
  and each takes a resolved plan, so no engine reinterprets spec text.
- *Rejected:*
  - no port, with the service calling the simulator directly: this fixes
    the service to one engine and leaves ADR-018's port unrealized;
  - an observer port (`observe`/`reject`/`restart`/`finish`): this makes
    the drive loop part of the port surface and ties every engine to it.

### D15. Leakage guard

- The simulator reads trades after the decision, the same path ADR-055
  D11 closes for labels. So no file under `crates/mie-domain/src`,
  `crates/mie-ports/src` or `crates/mie-app/src` may name `backtest::` on
  any line, or a `backtest` path segment in a `use` item (joined across
  lines), with the label guard's scan and self-probes in
  `tools/check-architecture.sh`.
- The guard also flags (refined by the review of the simulator PR, #167):
  - any `macro_rules!` in every core file, the allow-list and the
    labeler included, for both guards. *Why:* a macro pastes its
    arguments into a path, `m!(backtest)` into `crate::$x::Simulator` or
    `m!(crate, conditional, label, Race)` into the repetition
    `$($seg)::*`, and so names a module with neither the `::` token nor a
    `use` item on any line. A macro exported from an allowed file would
    reopen that for every caller. Without macro definitions, and with no
    dependencies in the core, the only macros are the standard library's,
    which build no path from their arguments, so a module is named only
    by a literal token, which the scans see. The core defines no macro,
    so the ban breaks nothing. `include!` and a `#[path = ...]` module
    attribute are banned with it: both splice in a file the scans, which
    read the `.rs` files under `src`, never see (third review of the
    simulator PR). The core uses neither. *Rejected:* banning the splice shapes
    (`$x::`, `::$x`, `$` in a `use` item), the first fix, which the
    repetition splice passed (re-review of the simulator PR): every new
    shape needs a new pattern;
  - the bare identifier `backtest` on any code line, comments and string
    literals dropped, except the `mod backtest;` declaration. *Why:* it
    came for macro arguments, which the ban above now rules out, and stays
    as a backstop. A path written with a space before `::`, which rustfmt
    leaves only inside a macro call it cannot parse, is matched by the
    line scan itself (`backtest[[:space:]]*::`, and the same for
    `label`). Unlike
    `label`, the word does not occur elsewhere in the core, so the scan
    costs no false positives today. Weak spot: its literal stripping is
    line-based and knows no raw strings, so a raw string ending in a
    backslash, or a string spanning lines, can hide a later token on the
    line from it; the other two scans strip no literals;
  - the port types `BacktestRun` and `BacktestEngine` and the outcome
    variant `Backtest`, as whole-word identifiers on any code line, by the
    same scan. *Why:* they carry the simulator's records, and a core file
    reaches them without naming the module. The pipeline's service and
    key (`BacktestService`, `BACKTEST_V1`) hand out no record and stay
    free (refined by S5's review, #170);
  - a `pub use` or `pub type` of a backtest item, or of one of those
    three identifiers (S5's review, #170), any visibility, in an allowed
    file outside the backtest module, each item joined up to the
    `;` that ends it, since rustfmt wraps a long alias. *Why:* a
    re-export lets every importer reach the item without a `backtest`
    token. *Rejected:* scanning for the re-exported names, which needs
    the guard to resolve Rust paths.
- *Known gap (S5's review, #170; open since S3, #168):* the guard sees
  tokens, not data. `ExperimentResult::canonical_text()` of a stored or
  returned backtest result renders every `trade` line, so a file outside
  the allow-list can read the records as text without naming any guarded
  identifier. No token pattern closes that path. It is kept closed by
  review, not by the script.
- Exceptions:
  - `crates/mie-domain/src/backtest.rs` and `crates/mie-domain/src/backtest/`;
  - `crates/mie-domain/src/research/result.rs` (the outcome kind);
  - `crates/mie-ports/src/outbound.rs` (the port) and
    `crates/mie-ports/src/inbound.rs` (`Unresolved`);
  - `crates/mie-app/src/backtest.rs` and `crates/mie-app/src/research.rs`.
- `evidence_prices` moves from `conditional/label.rs` to `trigger.rs`
  (S4), so the backtest never names `label::`.

### D16. Source, and what #33 inherits

- The chain's origin is 2025-10-01 (ADR-052 D1), so a chain backtest
  cannot reach the calibration slice (2024-10-01 … 2024-12-31) or the
  hold-out (2025-01-01 … 2025-09-30, `docs/direction.md`).
- Reaching them needs an ADR that moves the origin (ADR-052 D1), and
  either a `fundingRate` import for that year (today `aggTrades` and
  `metrics` only, `docs/data-availability.md`) or `funding.none@1` with
  the bias stated.
- The live segment has no settlement events, so a forward test on live
  data needs a settlement source in the chain before `funding.recorded@1`
  can run there.

### D17. Where each number comes from

| Number | Source | What breaks at another value |
|---|---|---|
| 8 decimals for R and metrics | ADR-027's unit, the 8-place form of result text v1 (ADR-040 D2) | fewer: a rounding that a hand re-derivation must also reproduce; more: no text form |
| One position per spec | STOP 1 decision 3 | independent trades: overlapping trades share one path, so the drawdown counts one move several times |
| Range bounds in D2 | the domain of definition (D2) | the boundary value is undefined (D2) |
| Taker on both legs | STOP 1 decision 5, the `docs/direction.md` fee tier | — |
| Fee and latency ranges | unchanged, ADR-040 D1 (grammar in the `mie_domain::research` module docs) | — (no new number) |
| S6 sample `1759276800000 1790812800000` | the #12 year: the only window with an accepted `conditional.labels@2` dataset (ADR-057 *Acceptance*) | any other window has no independent labels |
| S6 trigger `trigger.effort_result.5m@1` | the most fires of any id, 12 952 (ADR-053 *Acceptance*; next: `effort_result.15m` with 7 496), counted from trigger events only | fewer comparisons; a hand pick would be a choice made after #28 |
| S6 `side=text:with` | the identity mapping. The check is side-symmetric, and the evidence has both sides, so both mappings run | — |
| S6 `multiple=rate:0.31333000` | ADR-056 D4′: b = 31 333 / 10⁵ | the levels are no longer the barriers, and the check breaks |
| S6 `r=rate:1.00000000` | the symmetric barrier pair (ADR-055 D4, ADR-056 D4′) | the target is not the opposite barrier |
| S6 `max_hold_ms=int:3600000` | the 1h horizon, ADR-056's 1h identity (v1 = v2 = the engine's ATR(1h)) | other horizons depend on the per-horizon ATR |
| S6 `taker=0.00050000` | `docs/direction.md`: VIP 0, 10 bps round trip | — |
| S6 `maker=0.00020000` | `docs/direction.md`: one maker leg moves the round trip by about 3 bps (5 bps taker − 2 bps maker) | unused by registry v1, but part of the id |
| S6 slippage 0, latency 0 | #30 decision 6: nothing is calibrated or measured, so explicit zeros | latency > 0 breaks the window alignment (D6) |
| 604 001 515 events, 0 rejections | ADR-040 *Acceptance* (nine streams) = ADR-055's 603 323 345 (`aggTrades` + `metrics`) + 677 075 klines (365 days × 1 855 bars of the six intervals, 0 missing) + 1 095 settlements (365 days × 3); the fold changes quantities, not the count (ADR-050 *Acceptance*: 0 unattributed) | any other count: a day, a stream or a fold differs |
| Integer ms for time to target | ADR-028's event-time resolution; the time unit of result text v1 | 8 decimals: a second time form in one text |
| i64 range of 10⁻⁸ units for every rendered value | ADR-027 `Price`/`Rate` (`num.rs`): the range the existing decimal parser reads | wider: the text no longer parses with the existing parser |
| Year price range 57 758.6 … 126 208.5 USDT (the overflow precondition, *Accept when* 4) | ADR-036 *Measurements behind the numbers*, every trade of the S6 window; ADR-050 D3 keeps prices under the fold | a recorded range narrower than the true one would make the bound unsound |
| 1 097 rounding units in the precondition's B | 2 fee roundings + 1 095 settlement roundings (this table's 1 095) | fewer: B misses a rounding unit |
| 0 expected mismatches | the derivation in *Accept when* | — (a single mismatch is a bug) |
| ≈ 25 min, < 0.4 GB per run | the nearest measured analog, ADR-040 *Acceptance* (26.1 and 24.9 min, 361 MB, nine streams) | — (a forecast, not a criterion) |
| 8 GB memory and 400 % CPU cap for the S6 run | the caps of the label runs it is checked against: ADR-055 *Measurement* (8 GB, 400 %) and ADR-057 *Acceptance* (8 GB) | none on the result, which depends only on the events (ADR-040 D7); a memory cap below the run's peak (the row above) aborts the run |
| About 70 min per labels rebuild | ADR-057 *Acceptance*: 1:08:26 and 1:10:11 | — (a cost, not a criterion) |
| 560 796 records with 0 scale mismatches | ADR-056 *Measurement* | any mismatch: ATR_1h is not `state.atr` on that record, and the levels are not the barriers there |
| 12 monthly `fundingRate` files, 0 missing | `docs/data-availability.md`, the #12 year | fewer: the year's funding is incomplete, and the expected 0 `funding_gap` censors in 4(b) no longer follow |
| 1 % in D7's funding error example | an illustration of the stated relation (error = basis as a fraction of the amount) | — (an example, not a parameter) |
| 2025-10-01 origin; 2024-10-01 … 2024-12-31 and 2025-01-01 … 2025-09-30 (D16) | ADR-052 D1; `docs/direction.md` | — (cited facts, not choices of this ADR) |

Every other figure in the text is an identifier (an ADR, issue, id or
hash), a constant that follows from a row above (2⁶³ − 1 from the i64
range, 10⁸ from the 8 decimals, 1 095 settlements from the event count),
or a 0 or 1 that a rule defines.

