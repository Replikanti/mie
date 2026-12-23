# [Changelog](../../../CHANGELOG.md), part 4: Changed, Fixed, Security

### Changed

- **Journal readers fail closed on a damaged line (#229, ADR-068).** The
  readers that recompute from the capture journal (`mie replay`, `mie
  equivalence`, `mie experiment run`, `mie conditional`, `mie alerts`,
  the history chain and the ingest warm start, and the cost of `mie store
  resolve`'s replace) no longer read a line whose check fails (ADR-066)
  when its kind may be one they consume: they stop and name the line, its
  byte and both repairs (`mie store repair-hot --scope journal`, or `mie
  store repair --record-lost-lines`). A line a lost-line record matches is
  read without its bytes: a lost `run_end`, `state_checkpoint` or
  `chain_restart` marks its run (an equivalence of a run without its
  `run_end` or a checkpoint is NOT COMPARABLE), a lost `run_start`,
  `warm_start` or `warm_ready` excludes it, and a line whose run cannot be
  told excludes the runs on either side, each with a `journal:` note. A
  single-root store reads such a line the same way without a record,
  since it cannot record one, and never stops; a line damaged in its check
  member between two intact lines of its run excludes that run. In a
  tiered store an unrecorded failed line makes every ingest warm start
  cold (`warm-up-failed` naming the line) until it is repaired or
  recorded; the capture keeps running. A journal without a failed line
  reads, replays and compares byte-identically, and `mie capture-report`
  and the rebuild are not gated.

- **`mie store repair` R7: hot needs a strict majority at every byte the
  rebuild writes (#217, ADR-065 D8).** The rebuild of a journal copy that
  differs from hot at d writes hot's bytes into it from the start of d's
  line to hot's end (the closing pass extends it). It is done only when,
  at every one of those bytes where a journal contradicts hot, more than
  half of the journals that hold a byte there (hot, this copy and every
  other target's copy, as they were before the run) hold hot's byte; a
  byte only hot and this copy hold, where they differ, is one against one
  and refuses, and so does a copy byte past hot's end. Before, one other
  copy equal to hot over `[0, d]` sufficed, and with hot damaged past d
  the rebuild copied hot's damage into this copy. Two damaged copies on an
  intact hot are both rebuilt. The refusal names the byte and `mie store
  repair-hot --scope journal`; repair-hot's *copy-damaged* stop applies
  the same rule.

- **The journal lock (#217, review of #226).** `mie ingest` holds
  `<paths.journal>.lock` from the journal's open until its last line
  (`run_end`, the final pass's `replication`); `mie store repair-hot
  --scope journal` and `mie store restore` take it without waiting, so
  neither writes the journal under a capture that is shutting down, after
  the source's writer lock is already released. `mie ingest` now refuses
  to start when the lock file cannot be created (the journal's directory
  is not writable) or is held, also by a second `mie ingest` of another
  source that shares `paths.journal` (intended: two writers appending to
  one file can interleave a line). A filesystem without `flock` support,
  such as some NFS setups, fails the same way (not run).

- **The replication pass guard (#217, ADR-065 D9).** A pass no longer
  extends a journal copy over a byte that a longer copy holds differently
  from hot: the copy stops before that byte's line, and the pass names the
  byte, both sides and the next step (`mie store verify`, `mie store
  repair`, then `mie store repair-hot --scope journal` where the repair
  refuses). Before, a lagging copy took hot's damaged byte from hot, and
  the next repair counted it as a second witness and rebuilt the last good
  copy with the damage. Copies of one length compare nothing; a lagging
  copy reads its overlap with each longer copy twice, a new target about
  twice the journal once per longer copy, and a copy whose last line is
  not hot's, which the pass refuses anyway, reads nothing for the guard.
  A damaged copy holds a healthy lagging one back until it is healed.

- **Import-ledger generations and current entries (#210, ADR-062 D11,
  proposed; ADR-034 D4 superseded at one point).** An import entry is
  still never edited, but a later one can supersede it: next to
  `F.import`, the import ledger holds `F.<n>.import` and
  `F.<n>.supersede.import` (strict names, `n` from 1 to 4 294 967 295,
  every other `.import` name an error). The current entry of an archive
  file is the highest entry generation at or above the highest supersede
  generation; every reader goes through it: the importer (a file whose
  entries are all superseded is imported fresh), `mie archive-verify`,
  replication (supersede records are copied like entries, superseded
  entries never, and an archive file with a malformed file fails closed),
  verification (supersede records checked like entries, superseded ones
  not), repair, the adoption (refuses a source holding generations) and
  the rebuild. Existing entries keep their names and bytes.
- **The rebuild clears a leftover start hold on positive evidence (#210,
  ADR-062 D7 B7′).** A start hold the sources no longer derive is cleared
  with `hold-cleared <path> readmit` when its archive file has a current
  entry listing it with its manifest's SHA-256 and the hold is `unlisted`,
  or `entry-conflict` with an entry written by a resolve; every other one
  stays held and named, so a full, a stale and an empty start agree after
  a re-admit. The writer's source lock is now taken through
  `removal::take_source_lock`, shared with `mie store resolve`.

- **Breaking: `LiveReplay::run_replay` streams (#140, ADR-063).** It no longer collects and sorts a whole run before the
  recompute. A first pass reads each of the run's files once and checks
  the run with one bit per record, raising every integrity error, with
  the same texts as before, before any event. The recompute then merges
  the files by `receive_seq`, opening each only when its first record can
  be next, so it holds about one seal interval of records instead of the
  whole run (6.1 GB on a 34 h run before, ADR-053). The output is
  unchanged. `RunReplay` becomes `RunReplay<'a>`, borrowing the store
  through a `&dyn RawRecordSource`, so it is no longer `Send`;
  its pipeline counters in `stats()` are final once `next_event` returned
  `Ok(None)` (the record counts stay final at construction); a storage
  fault between the passes now fails `next_event` with
  `ProviderError::Source`. New `RunReplay::peak_buffered_records()`.
  `LiveReplay::replay` and the history chain keep holding one run
  (ADR-052 decision 13).
- **Breaking: conditional outcome dataset format 2 (#28 M1, ADR-058 D2).**
  A new table `effort.parquet` holds each record's three effort-vs-result
  evaluations (5m, 15m, 1h: state, aggressor, effort, `effort_high`,
  progress, the median and high moves, coverage, `active`), and `contexts`
  gains `auction_side`, `cvd_utc_day`, `cvd_partial_start` and
  `cvd_feed_gap`. The manifest reads `mie-outcome-dataset 2` with a
  `file effort.parquet` line, `verify` checks three effort rows per record,
  and the DuckDB views gain an `effort` view. Format-1 datasets are refused
  and must be rebuilt with `mie conditional build`; `measure_outcome_views`
  checks a rebuilt year against ADR-057's published digests on the
  format-1 columns.
- **Breaking: archive replays, experiments and the aggTrades kline check
  fold by default (ADR-050, #102).** Trades the `aggTrades` archive omits
  (2025-10-01 … 2026-06-09, ADR-047) are restored from imported `trades`
  files: each is added to the quantity of the aggregate right below it,
  also across a day boundary, or becomes a `MissingData` gap when its price
  or side differs, when an earlier trade of the same gap did not fold, or
  when the aggregate below lies in a day the replay does not have
  (`unresolved`); a gap the window ends inside is a trailing gap. The day
  after the window is read for the tail of the window's last aggregate and
  never delivered, so a folded quantity does not depend on where the window
  ends; when the store lacks that day's `trades` or `aggTrades`, the tail is
  a trailing gap and a `fold unchecked tail` report line. Where
  `trades` files exist for a window, its archive dataset version and
  event-stream hash change; experiment specs pinned to an earlier version
  run with `--trade-correction none`, and a mismatch under the fold prints
  that hint. `ArchiveReplay::new`, `with_defaults` and `open_requests` take
  an explicit `TradeCorrection`. Reports of `mie replay --source archive`
  and `archive-kline-check` name the correction in their first line.
- **Breaking: the order-book checkpoint audit has a per-side level floor
  and an exact window width (ADR-049, #98).** A checkpoint without a
  mismatch whose bid or ask side compared fewer than `MIN_SIDE_LEVELS` (1)
  levels is now `inconclusive` instead of `matched`; a mismatch still takes
  precedence. `capture-report` counts `inconclusive` on the order-book row,
  does not fail on it, and does not count it as `matched` for the presence
  rule. The window width is measured per side from the fresh best to the
  window edge, in hundredths of a bp, rounded up, and is 0 when the edge
  lies beyond the best price (before: the absolute distance, truncated to
  whole bps). In `book_checkpoint` journal lines, `window_bid_bps` and
  `window_ask_bps` are replaced by `window_bid_cbps` and `window_ask_cbps`,
  and `levels_bid` and `levels_ask` are added (`inconclusive` lines also
  carry `min_side_levels`). Older lines are judged by their `result`, and
  their whole-bp widths stay out of the window statistic. Over the #10 soak
  the audit now gives 809 `matched` and 3 `inconclusive` (an empty side
  after the price outran the previous window), still PASS.

- **The default level registry reads the 7-day composite (ADR-044 D5).**
  `location.levels@2` replaces `@1` in the default feature set, and
  `profile.volume.composite_7d@1` joins it; `composite_5d@1` stays computed.
  The feature-set version and the state-hash goldens move; no
  `STATE_HASH_ENCODING` bump (ADR-041 D2). Runs recorded before this change
  compare events only (ADR-041 D2).

- **`archive-kline-check` reports coverage and an INCONCLUSIVE verdict
  (ADR-045).** A coverage line (window bars compared, bars skipped as
  incomplete, klines without a bar) precedes the verdict. A run with no
  mismatch prints `INCONCLUSIVE` and exits 3 instead of passing when it
  compared fewer bars than the window
  holds (1855 per day), for example because trade or kline days are
  missing at the window's edges, or when it skipped more than the six
  partial-start bars (one per timeframe). Exit 0 (`PASS`) and 1 (`FAIL`)
  keep their meaning.

### Fixed

- **`mie ingest` ends a torn last line of the journal before it appends
  (#225).** The journal writer flushes when its buffer is full, not on line
  boundaries, so a crash could leave the journal's last line without its
  `\n`. The next run's `run_start` was then glued onto it, `read_runs`
  skipped the glued line, and the run's later lines failed the whole
  journal with "... without run_start", which blocked replay and every
  other reader for all runs. `Journal::open` now appends one `\n` to a
  non-empty journal whose last byte is not one, after it takes the journal
  lock and before the run's first line. The torn bytes stay, nothing is
  truncated, and nothing is reported: the crashed run already shows as a
  run without `run_end`. `read_runs` now reads bytes and skips a line that
  is not valid UTF-8 like one that is not JSON, so a tail torn inside a
  multibyte character no longer blocks the journal either; `mie
  capture-report` counts such a line as an unparsable journal line instead
  of failing to read the journal. Behaviour change: a journal with invalid
  UTF-8 in the middle used to fail every reader with a read error; that
  line is now skipped (counted by `capture-report`) and the runs around it
  are listed.
- **`mie store repair` clears an unrecorded damaged copy of a hot file on
  a copy target (#219).** A copy target could hold a form of a file hot
  holds that the copy ledger records no copy of there (a manifest without
  its data, data of the wrong size or SHA-256, a manifest beside a data
  temp file, a manifest that does not parse, unverifiable data without a
  manifest), left by a pass that crashed after publishing, by
  `mie store rebuild --replace-hot-ledger` or by outside damage. Every
  pass refused it, verify only saw a missing copy, and the repair left it
  to its closing pass, so the target stayed one copy short and the
  partition stayed on hot. The new rule R2b judges such a form by the test
  the pass applies (the one the hot restore already used, now shared),
  moves what the pass refuses into `<root>/.mie/damaged/<time>/`, never
  deleting it, and the closing pass copies the file from hot and records
  it, so the next pass and verify are clean. An unreadable form is moved
  too, with a `FAIL:` line. Nothing moves while hot's own copy is bad
  (the run names it, R4 repairs hot, a second run completes) or for an
  archive part no current import entry lists. A copy the pass accepts
  stays and is recorded; another self-consistent file under the path is
  refused and never moved (#227 decides it); read-only roots are never
  written. A temp name of the file the pass cannot remove (a directory),
  which would stop that target in every pass, is moved aside alone with a
  `FAIL:` line, whatever hot's copy is, a lost file's included, and so is
  one in a partition whose hot removal crashed before deleting it.
- **Store locks are released explicitly (#220).** Dropping a pass,
  verify, writer or copy-ledger lock now unlocks it instead of only closing
  its descriptor, so a child process started by another thread can no
  longer keep it held until its exec. The `mie` binary starts no
  processes; the test suite does and saw spurious `locked` refusals.
  `clippy.toml` bans the direct `File` lock calls outside the new guard.
- **`archive-kline-check --trade-source trades` compared almost no bars
  (#85, ADR-045).** The archive `trades` id space is sparse by design (the
  exchange skips ids its klines do not count), so an id jump in that
  dataset is no longer a `SequenceBreak` gap. Live capture and archive
  `aggTrades` keep the strict rule.
- **Open-interest polling backs off from rate limits (ADR-046, #84).** On a
  418 or 429 the poller honours `Retry-After` (seconds, capped at 3 days);
  without the header it pauses 60 s after a 429 (one `REQUEST_WEIGHT`
  window) and 120 s after a 418 (the shortest ban). Before, the reconnect
  backoff was swallowed by the 10 s poll slot and polling went on into the
  rate limit. Successful polls stay on the 10 s grid.

### Security

- **`zip` 8.6 → 9.0 (RUSTSEC-2026-0367, -0368, -0369).** The three
  advisories concern `extract()` (SUID/SGID bits, symlink targets and
  permissions through symlinks outside the destination), which mie never
  calls: the archive reader opens the one CSV entry with `by_index(0)` and
  streams it. `cargo deny check` fails on them all the same. In 9.0 an
  entry's `name()` returns a `Result`; a name that does not decode is now a
  `FetchError::Zip` like any other unreadable archive.
