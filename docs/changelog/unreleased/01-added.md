# [Changelog](../../../CHANGELOG.md), part 1: Added, from *`mie capture-lag`* to *Storage tiers, step 4*

### Added

- **`mie capture-lag`: the receive lag of a capture window per minute and
  stream (part of #236).** Host receive time minus the exchange's push time
  `E`, over the messages received in `[--from, --to)`: count, p50, p99, max,
  messages over 400 ms, payload bytes. Stalled minutes (depth p99 of 1 s or
  more, or a whole minute of a run without a depth record) are grouped into
  episodes. In a run without a clean `run_end` (killed, failed, or still
  running) a minute whose records may never have reached the store is
  printed as `unknown`, not as a stall. The output is TSV without a path in
  it, the command only reads, and it works on every stored live run. An
  addendum to ADR-032 corrects two statements about the October sessions of
  #99. The streams were not all late alike: in the 480 stalled minutes with
  depth data the depth median was 1 s or more in 237, while the medians of
  `markPrice` and `kline_1m` stayed normal in 477, although in 305 at least
  one other stream also had a p99 of 1 s or more (80 of the 1,140 other
  minutes). And the US sessions covered about 33.5 h, not
  34.9 h. The 2000 ms hold-back is unchanged.

- **Host-side evidence for delivery stalls, and their class (part of #236,
  ADR-069, proposed).** `tools/capture-evidence.sh --pid <pid> --out <file>`
  runs beside a `mie ingest` and samples its sockets, its threads, the
  host's drops and pressure, the uplink's type and state, and two pings,
  once a second; it needs `ss`, `ping`, `ip`, `getent` and `grep`, and
  Linux 5.4 or newer. `mie capture-lag --evidence <file>` (repeatable)
  joins it with the raw store: `EVIDENCE` rows per minute, one `COVERAGE`
  row, and for every episode a `CLASS` row: `host`, `network` (with the
  place on it), `exchange` or `undetermined`, with the reasons, and with a
  note where a network class does not say whether the uplink is the cause.
  Missing,
  partial or contradicting evidence is always `undetermined`, as is every
  episode of a run stored before this change. Without `--evidence` the
  output is unchanged. The journal's `connected` lines gain `local_port`,
  the local TCP port of the connection or null; no recompute reads it.

- **A per-line check in the capture journal (part of #224, ADR-066).** Every line `mie ingest` writes ends with one more member,
  `"crc32c":"<8 lowercase hex>"`: the CRC-32C of the line's own
  serialization without it, so a damaged line identifies itself with no
  other copy. The check is std-only (no new crate), adds 20 bytes a line
  (+5.8–10.4 % of the journal at the means measured on three host soaks),
  and is never added to lines that already exist. Readers ignore it:
  `read_runs`, replay and `mie equivalence` give byte-identical output for
  a journal with the check, without it, and mixed. `journal::check_line`
  classifies a line as intact, failed or unchecked (a line from before
  ADR-066, a torn line, one over 1 MiB). `verify`, `repair` and
  `repair-hot` start using the verdicts in the follow-up PRs of #224.

- **Journal damage attributed by the line check (part of #224, ADR-066
  D4–D6).** `mie store repair` (R7) and `mie store repair-hot`
  judge each contradicted journal line by its check before they count
  bytes: a hot line that verifies against copy lines that fail is settled
  for hot with no majority, so one damaged copy against hot is rebuilt;
  a hot line that fails its check is never written over a copy, even with
  a majority; a copy line that verifies is never overwritten. `repair-hot
  --scope journal` gains the state `line-damaged`: where every line of hot
  that differs from the longest copy fails its check and that copy holds
  it intact with the same span, hot is repaired from one copy (hot's bytes
  past the copy are kept); a hot line that verifies is never overwritten,
  so a fork the byte rules took for damage now stops as `diverged`.
  `mie store verify` names the damaged side of a journal `prefix` finding
  (the copy, hot, or a fork). Lines without the check keep ADR-065's
  byte rules unchanged.

- **A self-consistent other file on a copy target is cleared (#227,
  ADR-067).** A copy target that holds, under a path hot holds or the
  copy ledger records, a sealed file whose manifest differs from the
  path's recorded text while its data matches that manifest (an earlier
  D5 violation: a path sealed twice) stayed one copy short for good.
  `mie store repair` still refuses it by default, now naming the other
  file's rows and SHA-256 and the new flag `--move-other-files`. With the
  flag it appends a new copy-ledger record `displaced <at_ms> <root>
  <dir> <text>`, carrying the other file's manifest text verbatim, then
  moves the file into that root's `.mie/damaged/<at_ms>/` (never
  deleted), and the path's recorded file is copied there and recorded:
  k − 1 copies become k. A held path's other file stays refused, naming
  `mie store resolve`, and so does a target's file while hot's own copy
  of the path is not good (hot holding an other file itself is left
  alone). A crash between the record and the move is completed by the
  next repair, which matches only a byte-equal manifest text, so the
  recorded file placed there afterwards is never moved; for a held path
  it waits for `mie store resolve`. `mie store verify` lists each record
  as a note, and fails while the recorded move has not completed, naming
  the command that completes it (a lost path, which no repair visits,
  stays a note). No selection changes: the tiered
  `select` never lists a cold root's manifest. **Downgrade:** the copy
  ledger's parser of an earlier binary refuses a ledger that holds a
  `displaced` record, so after the first record such a binary fails every
  tiered `select`, verify and repair on that store. No record exists
  until an operator passes the flag.

- **Hot's own failed journal lines and the lost-line record (#224,
  ADR-066 D6 V3 and D8; ADR-066 accepted).** `mie store verify` streams
  hot's journal and fails on every complete line that fails its check,
  naming both remedies: `mie store repair-hot --scope journal` when a copy
  holds the line intact, otherwise `mie store repair --record-lost-lines`;
  a last line without its line end, which may be in the middle of being
  written, is not checked. So hot's newest lines, past every copy, are
  verified with no copy. `mie store repair` names each such line, and with
  `--record-lost-lines` appends a `lost-line` record to the copy ledger for
  a line no copy target holds intact (every copy target must present its
  marker and its journal copy must read); it writes no journal byte, so
  `mie ingest` keeps running. A recorded line is a note in `verify` from
  then on, and R7 rebuilds a copy whose line fails differently over the
  same span to hot's accepted bytes; `repair-hot --scope journal` reads the same records. A
  line damaged further or restored after its record fails again or leaves
  a stale note. **Downgrade:** the copy ledger's parser of an earlier
  binary refuses a ledger that holds a `lost-line` record, so after the
  first record such a binary fails every tiered `select`, verify and
  repair on that store.

- **Storage tiers: `mie store repair-hot` (#217, ADR-065).** Repairs hot's
  own journal (`--scope journal`, with `mie ingest` stopped) or
  import-ledger files (`--scope import-ledger`, beside a running capture)
  on an intact hot from the copy targets, the case `mie store repair` and
  `mie store restore` left open. The journal is replaced by the copies only
  where two copies of hot's full length agree against it at every
  differing byte and a fork guard finds no fork's shape (a torn line glued
  to the next run's anywhere in the differing region); a hot journal the
  copies are longer than is extended, and ended with its `\n` also when an
  earlier run's extension stopped before it; so is one that is behind
  while a copy is damaged, where hot holds a strict majority at every byte
  it holds: it takes the bytes past its end only from copies with no
  difference with hot below it, and only where no copy holds another byte
  there and no differing copy has a fork's shape, and the damaged copy is
  named for `mie store repair`; every
  other state (damaged copies,
  two faults, hot ahead of the copies, a fork, one copy against hot) stops
  with nothing written, naming both sides and the next step.
  `--keep-hot-journal` keeps hot's journal and rebuilds the copies that
  are no prefix of it, for a fork or a state no copy can attribute; every
  stop that offers it names the copy bytes it would drop. An
  import-ledger file of hot's that does not read, does not parse, lists a
  file with another SHA-256 than the copy ledger (R8's test, now shared)
  or is missing is written from the single good copy on the targets; a
  malformed `.import` name on hot moves into the evidence directory; with
  no good copy anywhere the stop names the closure by hand. A replaced
  file is first hard-linked to `<file>.damaged-<time>` (the journal) or
  `<import-ledger dir>.damaged-<time>/`, never deleted, so a crash never
  leaves hot without the file. The restore's, the repair's and resolve's
  texts that pointed at #217 name the command. ADR-062's status line
  points to ADR-065.

- **ADR-062 accepted: the tiered model documented (#196, #184 T10).** The
  copy-ledger growth is now estimated from measured records (the #190
  adoption ledger and the #191 tiered capture): about 1.65 MB per day of
  capture plus 0.012 MB per imported day, 0.61 GB after a year, replacing
  the earlier estimate in D1, D6, D7, D10 and D11 and in the Numbers table
  (J: 2.65 and 6.12 GB per year on hot; the copy-device sizes are
  unchanged). D4 lists what a cold root must provide as the POSIX behaviour
  mie relies on, each entry tied to the code that relies on it. D11 *What
  mie can check* is corrected: `st_dev` identifies a filesystem, not a disk,
  so two filesystems on one disk pass the device check. CLAUDE.md invariant
  4 and `docs/data-availability.md` describe the tiered model, and ADR-062
  gains its `## Acceptance` section, status `accepted`. Docs only.
- **Storage tiers, step 9: the hot restore (#195, ADR-062 D7, D11,
  proposed).** `mie store restore --config <ingest config>
  [--archive-config <path>] [--record-lost] [--skip-unreadable-journal]`
  restores a lost hot disk from
  the copy targets before `mie ingest` or the importer may start. It
  refuses an intact hot (damage on an intact hot is #217), a missing
  `raw_root`, a root without its marker and roots on one device, and takes
  the copy-ledger, pass and verify locks and every source's writer lock
  without waiting. It restores the journal from the longest copy (copies
  that differ beyond their common prefix stop it; a cut last line gets its
  `\n`; a journal copy that cannot be read and is longer than every
  readable one stops it; `--skip-unreadable-journal` leaves that copy
  out, moved aside and never deleted, with a `FAIL:` line), the import
  ledger from the targets (differing entries decided by
  the manifests, else held; a surviving hot copy of another variant moved
  into `.mie/damaged/`), and the copy ledger by the rebuild's derivation,
  with hot's surviving ledger as the first start candidate and `unlisted`
  holds written without a flag. It then copies back every hot-window
  partition and every partition not recorded removed, then each path of a
  removed partition that no copy target recorded, verifying each file: a
  damaged copy is passed over and named (for `mie store verify`, then
  `mie store repair` when it is a recorded copy on a copy target), and a
  file with no good copy stays recorded so every read of it fails. A file a record names that no root holds stops
  the restore before any write unless `--record-lost`. A path that no
  record names and that cold roots hold in any form is counted: a sealed
  copy (a read-only root's too) or the verified pending manifest and data
  a crashed copy leaves is recorded and copied back from those forms, and
  debris with no text (data or a data temp file alone, a manifest or
  pending manifest that does not parse or cannot be read, a pending
  manifest whose data fails, a repair's evidence) is a lost candidate
  behind `--record-lost`; after a path's copy-back, an unrecorded copy on
  a copy target that the next pass would refuse, and temp names that are
  no verifiable copy, are moved into `.mie/damaged/`, never deleted, so
  the next pass copies the path from hot. A file that cannot be read never
  stops it: it is a damaged copy, named with a `FAIL:` line. So a new
  capture never reuses a path a cold root holds.
  `mie store rebuild` applies the same rule to every path hot lacks, so a
  rebuild after a restore keeps it counted, a recorded path whose roots
  hold only unverified debris stays a lost candidate, and a path recorded
  lost whose roots hold only debris is a report line, no longer a failure
  on every rebuild. Hot's marker is written last, so running the command
  again completes a restore that stopped or crashed; `mie ingest`, the
  importer and `mie store init` name that re-run when `.mie/` exists
  without a marker. Data of a cold copy is
  read only when the ledger does not record it. `mie store repair` and
  `mie store resolve` no longer offer the restore for damage on an intact
  hot and name #217 instead.

- **Storage tiers, step 8b: the replace into quarantine (#211, ADR-062
  D5, D7, D11, proposed).** `mie store resolve --file <archive path>
  --replace` resolves held archive parts whose rows differ from the
  published file, or that the operator decides to replace, without any
  download. It prints the cost first (every moved path with its stream,
  date, event range, rows and SHA-256, and every journaled warm run whose
  prefix covers one, by run id and `prefix_dataset`), then writes a
  supersede record naming the quarantine id `q-<time>` and the moved
  paths, records each path `quarantined` (with its `manifest` when the
  copy ledger has none), renames it on every root into
  `.quarantine/<id>/<path>` (cold roots first, hot last, nothing ever
  deleted) and clears the holds. The moved set is the whole superseded
  generation: the held parts and every other part of the entry they
  supersede that a root holds; a `manifest-conflict` part can be
  replaced. Until the re-import's entry exists every selection covering
  a moved path fails. `mie archive-import` refuses while a replace is
  incomplete, reads the store through an import view that skips the
  quarantined parts no longer on hot, numbers the re-imported parts above
  them, and appends one `replaced` record per moved path once its new
  entry and every part it lists are sealed on hot (also at its next
  start, after a crash). A replace that stopped is completed by `mie
  store resolve --file <archive path>`; without `--file` the command names
  every incomplete replace. A re-admit that finds a difference prints the
  replace's cost and command and still writes nothing. `mie store
  rebuild` reads every root's `.quarantine/` and re-derives the
  `quarantined`, `hold-cleared … replace` and `replaced` records, so a
  rebuild from a full, a stale or an empty start gives the same
  selections (AW12). A read-only cold root does not count toward a
  replace's completion: one whose layout still holds a moved path, for
  example a disk configured after the replace, halts no import, and `mie
  store resolve` and `mie store rebuild` name it in an info line. A new
  replace no longer refuses when a read-only root holds the file, unless
  only read-only roots hold a moved path's data file; the resume refuses,
  and `mie store resolve` and `mie store rebuild` fail, when only
  read-only roots would keep a moved path's data, outside every
  quarantine (a copy in a read-only root's quarantine counts; `mie store
  resolve` counts an unmounted read-only root as a possible holder)
  (#216).
- **Storage tiers, step 8a: `mie store resolve` (#210, ADR-062 D11,
  proposed).** `mie store resolve --config <ingest config>
  [--archive-config <path>] [--file <archive path>]` resolves held
  archive parts by re-admitting them. Without `--file` it prints the
  archive file each open hold proposes, by the catalog's period rules
  (the `metrics` 23:55 row belongs to the previous day's file,
  `fundingRate` files are monthly), and writes nothing. With `--file` it
  downloads that file once and compares every row, positionally per UTC
  day, with the held parts that propose it, through the importer's own
  row validation and reading each part through the tiered store. Equal:
  it writes the missing import entry, or a supersede record naming every
  variant of a conflicting entry and a superseding entry, then one
  `hold-cleared <path> readmit` record per part; bytes, paths and dataset
  versions stay as they were and the importer runs again. A part held as
  `entry-conflict` always gets a superseding entry, so a rebuild from any
  start clears it; a superseded entry copy on a copy target that no
  longer reads and a malformed name on a copy target only are named and
  block nothing (on hot both are still refused). A
  difference names the first differing row and writes nothing; a
  `manifest-conflict`
  hold, a part without a manifest, a `PENDING` naming the file and a
  superseded entry that would leave a listed part orphaned are refused.
  It takes the archive source's writer lock without waiting (creating it
  when absent), so it excludes the importer, the rebuild and a second
  resolve; a re-run completes an interrupted one. The replace path is
  #211.

- **Storage tiers, step 7: `mie store rebuild` (#193, ADR-062 D7,
  proposed).** `mie store rebuild --config <ingest config>
  [--archive-config <path>] [--record-lost] [--record-unlisted]
  [--replace-hot-ledger]`
  restores a lost or damaged copy ledger while `mie ingest` keeps
  capturing. It requires every root's marker, takes the copy-ledger, pass,
  verify and archive-writer locks without waiting, starts from the longest
  ledger copy on a copy target whose hash chain verifies (or empty, and
  says so), lists every manifest on every root and checks each cold copy's
  data, and cross-checks hot's journal and the import ledger. It records
  every verified copy, every partition with cold copies and no directory
  on hot as removed, and re-derives the archive holds (`entry-conflict`
  and `manifest-conflict` always, `unlisted` only with
  `--record-unlisted`, after a run without it named the parts, the import
  ledger's entry count and the target entries hot lacks; the parts of the
  import `PENDING` names are left for its resume). A file a record names that no
  root holds is reported lost and nothing is written; `--record-lost`
  records it. A live manifest conflict, a missing marker or an I/O error
  on a listing stops the run with nothing written. A readable hot ledger
  is replaced only with `--replace-hot-ledger`; the old ledger and every
  ledger copy that is no prefix of the new one go to `.mie/damaged/<time>/`,
  never deleted, which also decides the copies `mie store repair` refuses
  as divergent. The new ledger is installed by temp name and rename after
  the gate `.mie/rebuilt`: the hot removal then waits until a `mie store
  verify` of every copy target covers the rebuilt ledger, and the
  `replication` journal line names why in `removal_waiting`; the remover
  drops a plan made before the rebuild. A missing hot import-ledger
  directory, links followed, stops the rebuild while archive parts or
  target entries exist, since it would read as empty. The importer now refuses, dry runs
  included, while any hold is open.
- **Storage tiers, step 6: `mie store verify` and `mie store repair` (#192,
  ADR-062 D11, proposed).** `mie store verify --config <ingest config>
  [--archive-config <path>] --period-hours <P>` checks every copy of a
  tiered store: hot's sealed files against the copy ledger's manifests;
  on every copy target with its marker, every recorded copy (present,
  manifest identical to the ledger's, size, SHA-256), the files short of a
  copy, the import-ledger entries byte for byte, the copy-ledger copy (its
  hash chain, naming the first failing record, and a byte prefix of hot's)
  and the journal copy (naming the first differing byte); on read-only
  roots, the copies they hold. It appends each finding on a copy target to
  the ledger, then one `verify` record per target, names targets that did
  not present a marker with their copies whose last good verification is
  older than P, writes nothing to any root, and exits 1 on any finding. It
  takes the new `.mie/verify.lock` and runs beside `mie ingest`. `mie store
  repair [--record-lost]` re-checks every copy the ledger records as
  damaged or missing, records again what came back, replaces the rest
  from the first good copy (hot, then the cold roots in order) after
  moving the damaged bytes aside into `<root>/.mie/damaged/<time>/`, ends
  each with a fresh `copy` record so the partition becomes removable
  again, refills a target added or replaced after files left hot, rebuilds
  ledger and journal copies from hot where that is safe (a ledger copy
  whose only damage is an unterminated tail, such as NULs left by a crash,
  is cut back to its last complete record), refuses divergent ledger
  copies, unattributable journal copies and entry conflicts, reports a
  file with no good copy left as lost and writes nothing (the `lost`
  record only with `--record-lost`; a root that fails to read or no
  longer carries its marker makes the file "not repairable in this run"
  instead), skips a hot copy whose partition a concurrent removal
  recorded removed, and ends with one replication pass. The hot removal
  and the replication pass now treat a copy-ledger finding as voiding that
  target's ledger copy until it is repaired, including a finding a
  verification records while the pass runs.
- **P1 replication on 2020-01 … 2024-09, measured: not replicated (#206,
  ADR-064 accepted).** `docs/research/205-p1-replication.md` holds the one
  pre-registered run of `measure_p1_replication` from #207's merge commit
  and its whole output: 46 of 48 contexts measurable, all 46 read `no
  effect` (no context rejected by Benjamini–Hochberg at q = 0.05), so
  `replicated: 0 of 48` and stop rule S3 applies; nothing is promoted and
  the hold-out stays unread. ADR-064 gains its `## Acceptance` section and
  status `accepted`. Docs only.
- **P1 replication on 2020-01 … 2024-09, pre-registered and blind (#205,
  ADR-064, proposed).** ADR-064 fixes the replication of #28's P1-buy and
  P1-sell before any outcome of the window is read: records = replay =
  2020-01-01 … 2024-09-30 from `aggTrades` only, 48 contexts (side ×
  effort window × regime × 4h and 1d), E exactly as ADR-058 D4, a
  per-label taker fee, T1 on ADR-058 D6 units (n_min 385), T2 on the
  units' representatives, a `neither` exit marked to market at H, with a
  56-day block bootstrap (28 and 112 days for sensitivity, seed 205), T3 as a rotation null by whole weeks within
  8-week blocks (4 weeks for sensitivity, 10⁶ draws, two-sided),
  Benjamini–Hochberg over all 48 at q = 0.05, the readings and stop
  rules, and a freeze of its own text, the queries and the tool's
  decision code (one hashed region, printed by both entries; #206 runs
  from #207's merge commit exactly). `docs/research/205-p1-replication.sql`
  holds a coverage chain that restates P1 without the outcome-carrying
  views and a measurement chain; `crates/mie-cli/tests/order_flow_study/replication.rs`
  holds the ignored entries `coverage_p1_replication` (reads no outcome:
  its input types have no outcome field, and a twin recounts its units)
  and `measure_p1_replication` (runs only on the pinned dataset), both behind a window and provenance guard that refuses the
  calibration slice, another stream set or engine, and a dirty build. The
  fixture tests pin BH on the 1995 example, the rotation null by
  exhaustive enumeration and against a free shuffle on clustered
  synthetic data, the guard, the coverage blindness (column lists and
  outcome-swapping datasets), the frozen hashes and that a changed
  decision moves the code hash, the mark to market, and the ADR-058 report
  byte for byte. The ADR-058 path is unchanged. The window was then
  imported into its own store (1 735 of 1 735 files, `archive-verify`
  PASS, 2 327 594 366 rows, 66.0 GB), built once from that commit
  (content `e985ea3e…`, 2 638 166 records) and covered without reading an
  outcome, again after the review amendment with identical counts: 46 of
  48 contexts are measurable, and P1-buy w=1h high and
  extreme at 1d (354 and 288 units) are not.
  `docs/research/205-p1-replication-coverage.md` holds the coverage
  output, ADR-064's pre-registration record the command log, the tool the
  dataset pins, and `docs/data-availability.md` the imported window. No
  outcome of the window was read.
- **Storage tiers, step 5: hot removal, recall and union part numbering
  in `mie ingest` (#191, ADR-062 D6, D11, proposed).** A tiered store's
  writer (`ParquetRawStore::tiered_writer`, with a `TierContext`: the
  first hot date, a clock and a recall observer; `writer()` refuses a
  tiered store) numbers a new part from the union of hot and the copy
  ledger, lost, held and quarantined entries included, so a path is never
  reused. An append to a partition the ledger records as removed from hot
  first recalls it: every recorded file is copied back from the first
  cold root holding a verified copy (`replica::copy_back`; a damaged copy
  is reported and the next root tried, a differing manifest is
  `Integrity`), then `returned` is appended. Without a readable ledger
  the writer opens only hot-window dates. The new `removal` module plans
  the hot removal from one ledger read and one walk of hot (the date
  before the window, every configured target present, every file with a
  `manifest` record equal to hot's manifest and k `copy` records without a
  later `finding`, inside the prefix both ledger copies hold, no lost,
  held or pending path; a D5 conflict is reported and never removed) and removes under the source lock
  and a non-waiting ledger lock, re-checking the ledger's tail and the
  directory: the `removed` record and fsync, then the rename to
  `.removed-date=…`, then the deletion; a crash is finished by the next
  pass. `mie ingest` on a tiered store runs a replication pass at the
  start and after each seal pass on a `mie-replicate` thread, which plans
  the removal; the remover runs in the seal path for the live source and,
  when the plan names it, the archive source (skipped while an import
  holds its lock). Shutdown writes `run_end` first, then waits at most one
  seal interval for the final pass. New journal lines: `replication`,
  `removal`, `recall` and `copy_ledger_truncated`. `mie archive-import`
  recalls a removed partition and prints a recall line. The replication
  pass holds a target's journal copy on the ledger's live paths as well
  as hot's listing (a target added after a removal), matching lines by
  token. Offline tests cover AW3 with the real remover and recall, AW10
  (a late import under a running replay, the locked archive source, the
  removal again), each eligibility rule, a crash at every removal and
  recall step, a hung copy target and the AW2 regression with one target
  unmounted.
- **Storage tiers, step 4: adoption, `mie store adopt` (#190, ADR-062
  D10, D8, D6 interim guard, proposed).** `mie store adopt --config
  <ingest config> [--archive-config <archive config>] --from <store root>
  [--journal <path>] [--import-ledger <dir>]` adopts a closed single-root
  store into an initialized tiered store without passing its data through
  hot: every partition before the first hot date is recorded `removed`
  first, then the `manifest` record of every source file, both before any
  copy; then every sealed file goes straight to every copy target by the
  D5 copy and gets its `copy` records; the
  hot-window partitions, the import entries and the journal (only into an
  absent journal or a byte prefix of the source's) go to hot; then one
  replication pass runs under the held pass lock. The source is only read.
  The path rule: a path held with identical bytes is skipped, with other
  bytes it is `Integrity` and nothing is written, a new path is adopted,
  so a re-run resumes a crashed adoption and a later run adopts another
  store. It refuses, before writing, a source with `.mie/`, seal debris,
  a part whose data is missing or does not match its manifest, a recorded
  file the source does not list that is not complete (on hot unless its
  partition is removed, and recorded on every copy target; the same
  predicate a PASS asserts at its end; a file that only lacks a copy on
  a target added after its adoption, or only recorded on targets since
  replaced, does not block the run, which fails at its end naming it with
  its remedy: `mie store repair`, #192, when a configured target holds a
  copy, otherwise a re-adoption of each original store), a pending
  import, an orphan archive part or an active writer, a
  `--from` overlapping hot or a cold root, and a copy target without its
  marker. The hot window's first date is `mie_cli::ingest::first_hot_date`
  (today − 7, derived from the seed lookback, never configured). Until the
  recall (#191), a tiered store's writer refuses, with `Integrity` and
  before creating anything, a part in a partition the copy ledger records
  as removed from hot or below a part number the ledger already knows; an
  import refused this way leaves its `PENDING` in place (replaced by
  step 5).
  `replica::list_unsealed` lists a root's seal debris and
  `replica::verify_sealed` checks a part's data against its manifest.
  `tools/tier-reports.sh` prints the AW1 reports (`mie replay --source
  live`, `mie replay --source archive`, `mie equivalence`) for the given
  windows with local paths stripped, so host runs diff against one
  baseline. Offline tests cover AC1, AW1, AW2 (both copy targets gone, the
  ledger deleted, a short hot window), AW4 and a crash at every step.
