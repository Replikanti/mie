# [Changelog](../../../CHANGELOG.md), part 2: Added, from *Storage tiers, step 3* to *OI expansion followed by rejection*

- **Storage tiers, step 3: the copy protocol and `mie store replicate`
  (#189, ADR-062 D5, D9, D11, proposed).** `mie-adapter-parquet` gains
  `replica`, the copy primitives of the replication pass: the D5 copy of a
  sealed part under the writer's own temp names and step order (streamed,
  fsynced, read back and verified, the manifest published last), so a
  crashed copy is a crashed seal to ADR-030 recovery; the copy of an
  immutable import-ledger entry; the tail append of the journal and the
  copy ledger, which first compares the copy's last record with hot's; and
  the pass lock `.mie/replicate.lock`. `copy_ledger::extend_copy` extends a
  ledger copy to hot's verified prefix, never past a torn trailing record,
  and skips a copy that is up to date. `mie store replicate --config
  <ingest config> [--archive-config <archive config>]` runs one pass:
  sealed files, then import-ledger entries, then the copy-ledger tail with
  one `ledger-copy` record per target, then the journal tail up to its
  length before the listing. It writes only into copy targets that present
  their marker (a target without one is skipped and named), refuses hot
  and the marked targets unless they report distinct devices, copies an
  archive part only once an import entry on hot lists it with its
  manifest's SHA-256 and an entry only after its parts, never copies
  `PENDING`, names every file or entry left below k and exits 1, and never
  removes anything. It re-reads a target's marker before every write to it
  and every record about it, checks hot's manifest against the ledger's
  before copying, stops a target's journal copy before the first line that
  names a live file missing on that target, and treats a failure to read hot as a problem of that
  one file, not of the target. A second pass over unchanged state writes nothing.
  Copy-ledger appends now report a truncation of the trailing record as a
  structured `Truncation` (bytes, offset) in `AppendOutcome`, and in the
  new `AppendError` when the fsync of the truncation or the write after it
  fails; the pass prints it as a report line of its own.
  `IngestConfig::archive_config_at` checks an `--archive-config` as
  `[history] archive_config` is checked.
- **Storage tiers, step 1: copy ledger, root markers and `mie store init`
  (#187, ADR-062 D4, D7, proposed).** `mie-adapter-parquet` gains the
  on-disk formats of a tiered raw store under each root's `.mie/`: the root
  marker (`mie-root 1`, hot's id reserved as `hot`) with an atomic
  `.mie/` creation, and the copy ledger (`mie-copy-ledger 1`), an
  append-only text file with one hash-chained record per line for every
  record kind ADR-062 names, a strict parser, a chain check that names the
  first failing record, lock-free readers that ignore the one incomplete
  trailing record, and appenders serialized by a lock file that truncate at
  most that record and never a complete one before it and report every
  truncation to the caller (as structured fields since step 3), plus a
  whole-run hold. `[paths] cold_roots = [{ path, copy_target }, …]` is accepted in
  the ingest and the archive configuration (at least two copy targets, and
  the same list in both through `[history] archive_config`).
  `mie store init` writes hot's marker and an empty copy ledger and refuses
  a store whose cold roots show that hot was lost; `mie store init-root`
  writes a freshly mounted cold root's marker and refuses a non-empty root
  or one that is not a mount point (on hot's device or on its parent
  directory's). With `cold_roots` configured, `mie ingest` and
  `mie archive-import` refuse to start on a hot without its marker. ADR-062
  D7 now defines each record's chain hash as the SHA-256 of the previous
  chain hash and the record's own text. With `cold_roots` empty nothing
  changes and no `.mie/` is created.
- **Independent check of the ADR-054 sampler (#146).** A test-only module
  `mie_domain::independent_sampling` holds a second model of ADR-054 D1–D4,
  written from the ADR text without the sampler's source, and compares it
  record by record with `ContextSampler` on the candidate, location and
  book golden tapes and on a seeded generated corpus (0 mismatches). The
  generator produces each edge class at least once, checked by a coverage
  test: episode bridges through the engine, baseline anchors on a padded
  zone edge, out-of-order spans, events that close only empty minutes,
  divergences confirmed across a trades gap and openers starting at the
  first observed event. Synthetic trigger streams drive the public
  `EpisodeTracker` against the model's episode rule. No sampler, golden or
  ADR changes.
- **Backtest pipeline `research.backtest@1` (#170, ADR-060 D13, D14,
  proposed).** `mie experiment run <spec> --source history --pipeline
  backtest` simulates the spec's hypothesis on the history chain and
  records the trades and metrics through the append-only result store,
  keyed by experiment, pipeline and engine; a re-run prints `reproduced`.
  Before anything is opened the spec's feature set is checked, its rules
  are resolved under rule registry v1 (every error is printed) and
  `funding.recorded@1` is refused when the chain delivers no settlement
  for the sample: its archive does not replay `fundingRate`, or the sample
  ends after the cutover. The chain drive is the one of
  `research.replay_summary@2`, so the result's provenance lines are
  `@2`'s. The new `BacktestEngine` port and `BacktestService` hold the
  engine; `mie experiment validate` gains an informational second stage
  that prints the resolution (`backtest: …` lines) without changing which
  specs are valid or its exit code. A simulation only: there is no order
  or execution path (ADR-010).
- **Time of day and effective sample size in the context measurement
  (#147 M1).** The ignored tool `crates/mie-cli/tests/context_measure.rs`
  now also reports the baseline and trigger samples per UTC hour of the
  event time and per session (`asia` 00–08, `europe` 08–13, `us` 13–21,
  `late` 21–24 UTC), with shares, the trigger-to-baseline share ratio and
  per-family columns, and the effective sample size of the 1m log return
  and the four location-bin indicators on the baseline's minute grid
  (sample ACF with divisor n, Geyer's initial positive sequence, K =
  min(10 080, n/4), checkpoints up to one week). The hour and session
  counts are reconciled with the existing totals and asserted in both
  ignored runs and the CI twin; known-answer tests cover the session
  partition, the grid, the ACF and the ESS. Report-only: the engine, the
  sampler and the records are unchanged. The runs and the ADR-054
  addendum follow in M2.
- **ADR-054 justification addendum: effective sample size and time of day
  (#147 M2).** Records the year and live-store runs of the M1 tables. Over
  the #12 year a location-bin share rests on about 1 450–2 660 effective
  observations, not 525 599 (τ 197–363, dependence lasting 1.8–3.5 days),
  while the 1m return is close to uncorrelated (τ ≈ 0.96). Triggers
  concentrate in 13–16 UTC (share ratio to the baseline 1.43–1.77) and
  the `us` session holds 42.55 % of them against 33.33 % of the baseline.
  No value, criterion or decision changes.
- **Informational alerts: decision path, dry-run and measurement tool
  (#38 M1, ADR-059, proposed).** `mie_domain::alert` decides alerts after
  each accepted event under `alert.policy@1` (fingerprint pinned): zone
  entered and left for the prior day's POC, VAH and VAL (a leave only after
  an alerted enter; retired levels and chain restarts close silently), a
  side-neutral guide at a VAH or VAL with explicit thresholds from the
  auction classifier's own rules (each outcome the invalidation of the
  other), the failed-auction, failed-reclaim and breakout-acceptance
  triggers, regime label changes, and a market report at every UTC
  rollover; seeded from the engine's state so a warm and a cold start
  agree. `mie-ports` gains the outbound `AlertGateway` (best effort, never
  blocking) and the inbound `GenerateMarketReport`. `mie_app::alert`
  bundles one message per event, renders plain ASCII text under the D4
  wording rule and 4 096 characters, and drives replays and the history
  chain (`alert_window`, `alert_chain_window`, `ReportService`).
  `mie alerts replay` writes a byte-reproducible JSON Lines alert log of a
  window, `mie alerts report` prints the report as of a window's end. The
  ignored tool `crates/mie-cli/tests/alert_measure.rs` measures the volume
  (A1 wording, A2 seeding, messages per day per half and kind, bursts,
  FIFO delay, visits, regime dwell, silence and the option table) for the
  year run that precedes the gate decisions. No Telegram adapter yet;
  nothing is sent.
- **Order-flow study run and ADR-058 accepted (#28 M3).** The
  calibration slice (2024-10-01 … 2024-12-31 of the hold-out archive) was
  built in format 2 and verified, not queried (content `c20761ef…`). From
  main `b648545`, the #12 year was built once in format 2 (content
  `5e8e17b0…`), two builds of the R0 live store were byte-identical,
  `verify` passed on all three, and `measure_outcome_views` found 0 model
  mismatches and ADR-057's digests on the format-1 projection.
  `measure_order_flow_study` ran once with the `docs/direction.md` inputs
  (c = 0.95, μ = 0.10 R, n_min = 385, 10 bps taker round trip). The report
  `docs/research/028-order-flow-interactions.md` records every table, null
  results and `insufficient` cells included: 62 of 100 primary cells were
  read and 17 exclude 0 against 3.1 expected by chance, with P2, P1-sell
  and P1-trig well above chance and P4 at 0 of 11. Every effect is far
  below the taker round trip in R at its horizon, so no cell implies a net
  taker edge at μ = 0.10 R. Nothing is promoted; the cells go to the
  Research Lab (#30, #32) as hypotheses. ADR-058 is `accepted`. No code
  changes.
- **Order-flow conditional study, pre-registered and blind (#28 M1/M2,
  ADR-058, proposed).** ADR-058 fixes the whole study before any outcome
  is read: four hypothesis pairs on identical samples (absorption,
  continuation, no acceptance, failed breakout, plus the effort trigger as
  a secondary pair), the effect against a baseline standardized by New
  York hour of week × location bins, a paired circular block bootstrap
  over days (56-day blocks, 28-day sensitivity, 10 000 resamples, seed
  28), n_min from `docs/direction.md` T1 compared with independent units
  (episodes, then horizon thinning, per cell), the readings, the splits
  and the output. `docs/research/028-order-flow-interactions.sql` holds
  the study queries; `crates/mie-cli/tests/order_flow_study.rs` holds the
  ignored tool `measure_order_flow_study`, which asserts the dataset's
  provenance, the published counts and 0 mismatches against an independent
  twin before it prints the pre-registered tables, and its fixture tests.
  `mie-adapter-duckdb` gains `create_views` and `select_tsv` for a study's
  queries, and every connection now turns DuckDB's external access off
  after creating the views, with only the verified dataset's four tables
  allowed, so a study script can read no other dataset and write no file. `docs/research/README.md` sets the report conventions. The New
  York clock moves from `season_measure.rs` to `tests/common/clock.rs`
  unchanged. The study runs in M3; nothing was read here.

- **ADR-057 is measured and accepted (#27 M3).** The D9 acceptance on
  main `4ac1de8`: `mie conditional build` twice on the #12 year and twice
  on the ADR-051 R0 live store gave byte-identical files and equal content
  hashes per pair (year `47d9cb62…`, live `e14516f2…`), `verify` passed on
  all four, and `measure_outcome_views` found 0 model mismatches, equal
  view digests at DuckDB 1 and 4 threads, and the published counts
  (561 695 contexts, 2 808 475 outcomes, the per-horizon counts of
  ADR-056 *Measurement*). The run was blind: no outcome share, quantile or
  per-context outcome was printed. ADR-057 is `accepted`. No code changes.
- **DuckDB views over the conditional outcome dataset (#27 M2, ADR-057 D7,
  D8).** The new adapter `mie-adapter-duckdb` links DuckDB v2.0.0 from its
  bundled sources (`duckdb =1.20000.0`, only the Parquet reader, no
  `download-lib`), turns extension autoinstall and autoload off, and
  creates the views of `views.sql` over one dataset: the three tables,
  `labeled` (one row per record and horizon with the trigger group,
  ADR-051 R1 location bins, excursions in barrier offsets, time to the
  race, and the ADR-055 D8 compositions `level_within` and
  `extreme_vs_opposite`) and the table macro `outcome_summary(n_min)`
  (counts, race shares, nearest-rank five-number summaries and the
  minimum-clear-sample flag per horizon and per every combination of
  trigger, regime and location, plus a family branch with samples and
  distinct decisions only). Every aggregate is order-independent, so the
  output is the same at any thread count. `mie conditional query <dir>
  <view> [--n-min <n>]` verifies the dataset and prints a view as TSV;
  `mie conditional views` prints the SQL for other DuckDB clients.
  `crates/mie-cli/tests/outcome_views.rs` checks the views against an
  independent Rust model and the D7 case tables, at 1 and 4 threads, and
  holds the ignored `measure_outcome_views` tool for the M3 acceptance.
  `deny.toml` admits `foldhash` (Zlib); ADR-057 D8 lists the licenses of
  the vendored C++ code and the measured build cost.
- **Conditional outcome dataset writer and ADR-057 (proposed; #27 M1).**
  `mie conditional build --config … --from … --to … --out <dir>` labels a
  live or archive replay under the current labeling (v2) and writes the
  context records and their forward labels as three long-format Parquet
  tables (`contexts`, `outcomes` per horizon, `passages`) with the run's
  provenance on every row, prices as exact `Decimal128(18, 8)`, row groups
  of 122 880 rows (DuckDB's own), and a `dataset.manifest` written last:
  source, windows, data version, engine, sampling and labeling, each
  file's rows and SHA-256, a content hash over all of that, and the code
  version (`git:<commit>[-dirty]` from the new `mie-cli` build script)
  outside the hash, so a rebuild from the same inputs reproduces the hash.
  `--replay-from`/`--replay-to` widen the replay for warm-up and
  lookahead; the history chain is refused. `mie conditional verify <dir>`
  re-checks a dataset. The writer is the `outcome` module of
  `mie-adapter-parquet`; `mie_app::conditional::label_window_started`
  hands it the provenance before the first record. ADR-057 also fixes the
  DuckDB views, the pinned bundled engine and the blind acceptance that
  M2 and M3 deliver.
- **Seasonal volatility measurement for labeling v3 (#155 M1).**
  `crates/mie-cli/tests/season_measure.rs` measures, report-only, the
  seasonal volatility profile of the #12 design year before any v3 design
  choice: `measure_seasonal_vol` replays the archive as `measure_labels`
  does, through the engine and a labeler under labeling v2 (whose design-
  year counts ADR-056 published, asserted as the replay identity), and
  reads the engine's complete 1m bars per UTC 5-minute slot and v2's
  `Neither` and races per UTC hour. It prints hour-of-week, hour-of-day,
  weekday and 5-minute profiles by four estimators (pooled, 28-day
  deflated, geometric, Parkinson), the variance shares, bootstrap SEs
  (56-day blocks, 10 000 resamples, seed 155), a half-year stability
  check, a US-DST diagnostic, the size of the mechanism per horizon
  (F_H ÷ L_H, with L_H a Wilder(14) twin of ATR_H's bars), the v3 N(H)
  that ADR-056's lognormal-ρ model predicts from it against the go/no-go
  gate, and the correlation of v2's `Neither` share by hour-of-week with
  the mechanism; integer candidate tables go to a file. `_from` reruns the
  analysis from a rows file, `_klines` cross-checks against the archive's
  1m klines. It computes no labeling v3 label and refuses any window that
  overlaps the evaluation year (2024-10-01 … 2025-09-30). SplitMix64 and
  the block resampler move to `tests/common/bootstrap.rs`, shared with
  `label_measure` (no behaviour change).
- **ADR-056 is measured and accepted (#151).** The *Accept when*
  measurement of `conditional.labels@2` (fingerprint `6f90bff079e746f2`) on
  the #12 year and the ADR-051 R0 live store met T0 (0 mismatches in 44 855
  of 561 695 labels checked in the year, 2 185 of 2 185 on the live store),
  completeness, the ATR_1h scale cross-check and the 1h identity (56 372
  and 899 on the year, 49 and 847 live). The prediction is not missed: N(H)
  spread max ÷ min is 1.5811 (4h over 5m), within the 1.62 bound, though
  outside the 2-SE band (SE 0.0582); a miss needs both. N(H) is not flat
  (steps FUUD, 7.821 % at 5m, 12.366 % at 4h, 10.471 % at 1d against the
  predicted 10.05 %); v2 removes 53 % of v1's log-spread. The shape matches
  the 24 h seasonality reading, which the ADR pre-registers for misses
  only, so it is recorded as an observation and the next version's
  candidate. ADR-056 is `accepted`. No code changes.
- **Labeling v2 and ADR-056 (proposed; part of #151).**
  `conditional.labels@2` keeps every rule of ADR-055 except the barrier
  scale: each horizon's band is `reference ± b · ATR_H`, with ATR_H the
  ATR(14) of ADR-033 over the closed ADR-031 bars of the horizon's own
  timeframe and `b = √(π/32)` (31 333 per 10⁵) at every horizon, so the
  1h band is v1's. ADR-056 states the mechanism behind v1's horizon-
  dependent `Neither` miss (a fixed 1h bar length and 14 h memory scaled by
  √H), derives every number, and pre-registers the prediction (N(H) =
  10.05 % of the races that ran at every H, v1's measured 1h share) and the
  miss criterion before any v2 run on real data: max ÷ min N(H) > 1.62 and
  a log-spread outside two standard errors of a circular 56-day block
  bootstrap over the year's UTC days (10 000 resamples, seed 151, at most
  2.3 % of them undefined), with a reading for every shape of a miss, each
  step of N between horizons a rise or a fall only outside two bootstrap
  SEs of its own and flat otherwise;
  ADR-055 is `superseded by ADR-056`. `ForwardLabeler::new` takes a
  `Labeling` (`V1`, `V2`; `CURRENT` = `V2`); under v2 it builds its own
  `BarSet` and five ATR(14) scales from the accepted events up to and
  including the decision event, and counts bar errors in
  `LabelStats.scale_breaks`. `labeling_text`, `labeling_fingerprint`,
  `LabelProvenance::new` and `mie_app::conditional::label_window` take the
  labeling; `barrier_offset` takes the scale and the multiple. v1 stays
  executable with its fingerprint `604b624cc2522df9` and label goldens.
  `volatility::AtrSeries` is ATR(14) on any timeframe; `AtrRegimeSeries` is
  built on it with bit-identical output. The `label_measure` model builds
  its own bars and Wilder ATR from the ADR-031/033 text, cross-checks its
  ATR_1h against every record's `state.atr`, and reports N(H) next to the
  prediction, the max ÷ min spread, the bootstrap's SE, the miss, the
  steps against their bands and the shape's reading. The noise numbers
  ADR-056 cites (step SEs, the 2-SE noise floor of 1.26, the shape-reading
  rates) and its 56-day block, a whole number of weeks that keeps daily
  volatility's weekly cycle inside a block and cuts the dependence left
  without it (autocorrelation 0.12 at 28 days, none at 56), are measured
  from the engine's bars and labeling v1's per-day counts on the year
  (`measure_label_noise`, `measure_label_noise_from`). No v2 measurement
  on real data yet.
- **ADR-055 is measured and not accepted (#26 M3).** The *Accept when*
  measurement on the #12 year and the ADR-051 R0 live store met T0 (0
  mismatches in 44 855 of 561 695 labels checked in the year, 2 185 of 2 185
  on the live store) and completeness (one label per record, 561 695 and
  2 185). The `Neither` share misses D4's 0.92 % Brownian-null prediction by
  7 to 18 times (16.338 % at 5m down to 6.191 % at 1d) and exceeds the
  10.8 % "what breaks" level at 5m and 15m, so per the ADR's Consequences
  the ADR stays `proposed` and a new labeling version follows (#151); no
  refit. The ADR records the per-horizon tables, the censored shares, the
  clear counts and the cost. No code changes.
- **The labeling driver and the measurement tool (ADR-055 D6, D11,
  proposed; part of #26).** `mie_app::conditional::label_contexts` adds
  the `ForwardLabeler` to the guarded sampling drive in the D11 order: an
  accepted event goes to the labeler first, then to the sampler, whose
  records are opened as labels before they reach their sink; a rejected
  event goes to `ForwardLabeler::reject` only, so it never opens or feeds
  a label, and on the trades stream it censors. The engine, the sampler
  and the labeler are the caller's, so one drive per event equals one over
  the stream. `finish_labels` ends a replay as D6 states the driver
  contract: the provider's trades-stream trailing gaps to `observe`, in
  canonical order, no other stream's, then `finish`; it fails closed with
  `ProviderError::Contract`, labeler untouched, on a trades entry that is
  inverted, starts after the trades known up to then or ends before them
  (the entries skip the engine's checks). `label_window` opens
  a replay window with its `LabelProvenance` (data version, engine key,
  both policy fingerprints), takes the provider's trailing gaps through a
  closure (they are reported out of band, not through the port), and
  labels only the records of a record window while every event up to the
  window's end still feeds the labels, so the last records get their
  lookahead. New ignored tests `measure_labels` (the archive, checking
  every trigger record's label and the hourly baselines') and
  `measure_labels_live` (each cleanly ended live run, every label) in
  `crates/mie-cli/tests/label_measure.rs` check the labels against an
  independent streaming model of ADR-055 D1–D9, including each label's
  emission point, assert completeness, and report the per-horizon
  `Neither` share next to the 0.92 % null prediction, the censored shares
  per reason, the unavailable and `same_ms` races, the clear counts, the
  reach-backs, the wall time and the peak RSS for M3; their CI twin runs
  on the seeded three-week tape with a same-millisecond burst, a late
  trades gap and three kinds of rejected trade. No engine, catalog,
  state-hash or record change; the labeler only gains the read-only
  `ForwardLabeler::trades_known_until`.
- **Forward outcome labels (ADR-055, proposed; part of #26).** The new
  domain module `mie_domain::conditional::label` labels every ADR-054
  context record from the trades strictly after its decision event, in
  canonical order, with the record's `trade.last_price@1` as the reference
  and its `volatility.atr.1h@1` as the scale. `ForwardLabeler` emits one
  `ForwardLabel` per record, in record order, keyed `(event, ordinal)`: per
  horizon (5m, 15m, 1h, 4h, 1d) a race between barriers at reference ±
  b_H · ATR with b_H = √(π · H / 32 h) (`BARRIER_MULTIPLE_E5`, a null mean
  exit time of H/4), ties to the earlier trade id with a `same_ms` flag, the
  up and down excursions with the time of the earliest trade at each, the
  last trade, and a `clear` flag that thins each stream to disjoint
  windows; for trigger records, first passages within 1d to the evidence's
  level and extreme (`evidence_prices`). Trades gaps, a stale reference,
  rejected trades-stream events and the end of data censor what was not
  resolved strictly before the censor time, closed windows of a label not
  yet emitted included (a trades outage is silent until trades resume, so
  a complete label is emitted only after a trades-stream event at or after
  its 1d end or 1d censor); no label is dropped, and an emitted label is never reopened (late gaps are
  counted in `LabelStats.reach_backs`). A rejected trades-stream event
  never extends the known trades coverage but may shorten it: it censors
  at the earlier of its own time and the last accepted trades-stream
  event (`Rejected`), closes no window and counts for no emission, so a
  time jump at the end of the data no longer reports the windows before
  it as fully covered, and an out-of-order trade still cuts the races won
  after its time. The end of the data censors at
  the last accepted trades-stream event, not at the last event of any
  stream, so every label comes out once, in record order, however the data
  ends; the M2 replay driver passes only the trades-stream trailing gaps to
  the labeler, then `finish`.
  `LabelProvenance` adds the labeling
  `conditional.labels@1` and its fingerprint to the records' provenance.
  `tools/check-architecture.sh` now rejects any core file outside the
  labeler and its replay driver that names a label, also through a renamed,
  grouped or `super`/`self` import, and probes its own scan first. No engine, catalog,
  state-hash or record change. The replay driver and the measurement tool
  follow in M2.
- **ADR-054 is `accepted` (#25 M3).** The *Accept when* measurement on the
  #12 year and the ADR-051 R0 live store passed: 603 323 345 events, 0
  mismatches against the independent model, 0 grid violations, every
  archive-reachable trigger id with an episode, and the absorption ids with
  15 / 10 / 2 episodes on the live store. The year yields 525 599 baseline
  samples and 36 096 trigger samples in 25 714 episodes, with no bridge and
  no truncated episode; the ADR records the per-id tables, the cross-id
  co-emissions, the baseline split and the cost, and why absorption has no
  sample in the archive (no book stream). No code changes.
- **The context-sampling driver and the measurement tool (ADR-054 D5, D6,
  proposed; part of #25).** `mie_app::conditional::sample_contexts` runs a
  `ContextSampler` through `drive_tolerant_observed` and feeds it accepted
  events only: after a rejected event the engine still shows the previous
  event's bars and triggers, so an unguarded sampler would repeat its
  records. The engine and the sampler are the caller's, so a drive can
  continue warm ones. `sample_window` opens a replay window, builds the
  run's `ContextProvenance` from `Replay::dataset` and a fresh engine, and
  streams the records, with an optional `emit_from` for a warm prefix.
  New ignored tests `measure_contexts` (the archive) and
  `measure_contexts_live` (each cleanly ended live run) in
  `crates/mie-cli/tests/context_measure.rs` check every record against an
  independent model of ADR-054 D1–D4, assert the grid invariant and the
  reachability of every trigger id, and report the per-id episode tables,
  the cross-id co-emissions, the baseline split per regime label and
  location bin, the wall time and the peak RSS for M3; their
  synthetic-tape twin runs in CI. The seeded tapes of `trigger_measure.rs`
  moved to `crates/mie-cli/tests/common/tapes.rs` unchanged. No engine,
  catalog or state-hash change.
- **Direction criteria ([`docs/direction.md`](../../direction.md)).** The
  three directions the project can take after milestone 1 (trade it, sell
  the intelligence, sell the research machine), the criteria that select
  each, the methods that compute their statistical thresholds on a reserved
  calibration slice, and the personal inputs the owner sets before the
  first Research Lab result is read. No code changes.
- **Context records and their sampling policy (ADR-054, proposed; part of
  #25).** The new domain module `mie_domain::conditional` turns the
  engine's output after each accepted event into `ContextRecord`s: a
  trigger sample for every ADR-053 trigger event, carried unchanged with
  its context and bias, and an unconditional baseline sample at every
  event that closes a 1m bar, anchored at the last 1m close with trades
  like the candidate contexts. Each record carries the event key (the
  decision time), the location context, the bias and a declared
  `StateSnapshot` of 13 features (`SNAPSHOT_FEATURES`). Overlap control has
  no time constant: within one trigger id, a trigger joins the open
  episode when its evidence span (`evidence_span`, read from the
  evidence's own fields; a divergence's runs through the bars that confirm
  its later swing) overlaps the episode's data; every sample is kept with
  an `Episode { id, opener, truncated, bridge }`, and `SamplingStats`
  counts samples, episodes, bridges and truncated episodes per trigger id.
  Location zone events are not sampled. `ContextSampler` is pure, streams
  its records, and can emit from a window start after a warm prefix;
  `ContextProvenance` carries the data version, the engine key and the
  policy `conditional.sampling@1` with its fingerprint. Records are not
  Market State: no feature, catalog, lock or state hash changes. The app
  driver and the measurement tool follow in M2.
- **ADR-053 is `accepted` (#24 M4).** The *Accept when* measurement on the
  #12 year and the ADR-051 R0 live store passed: 603 323 345 events, 0
  mismatches, every archive-reachable trigger id fired. The measured gate
  pass rates (88.9–94.8 %) and shared-boundary shares (17.9 / 3.2 / 1.2 % of
  15m / 1h / 4h SFPs) are recorded in the ADR. No code changes.
- **OI expansion followed by rejection and the trigger measurement tool
  (ADR-053 D7, part of #24).** `trigger.oi_expansion_rejection.<15m|1h|4h|1d>@1`
  fire on the SFP of their timeframe and
  `trigger.oi_expansion_rejection.prior_day@1` on the failed auction, when
  the `derivatives.oi.5m@1` point at the rejection lies on a later
  boundary than the point at the excursion's start (the sweeping trade, or
  the close where the failed probe started or retargeted), with the same
  resolution and strictly higher open interest; no magnitude threshold.
  The point at an event is the ready point of the boundary 25 s before it
  (`oi_lag_ms`), so the archive and a continuous live feed select the same
  boundaries; this replaces the 360 000 ms age bound ADR-053 first stated.
  Each OI trigger directly follows its rejection's trigger with the same
  anchor, context and bias, and carries the rejection, both points and the
  change (`OiExpansion`, `OiRejection`, `TriggerEvidence::OiExpansion`).
  The OI values are compared by `Triggers::equal_but_registry`. ADR-053 is
  amended (D1, D7, D8, Consequences, *Accept when*) and stays `proposed`.
  New ignored tests `measure_triggers` and `measure_triggers_live` in
  `crates/mie-cli/tests/trigger_measure.rs` check the engine's triggers
  against an independent model of ADR-053 D3–D7 and report the M4
  measurements; their synthetic-tape twins run in CI. Every state hash and
  the feature-set version change again; the pre-#22, pre-#24 and pre-#96
  pins hold.
