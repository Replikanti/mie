# [ADR-062](../062-raw-data-retention-and-storage-tiers.md), part 5: D8. The hot window, derived; D9. Pre-cutover stores; D10. Sizing formula

### D8. The hot window, derived

What each consumer reads, and the bound that puts on hot:

| Consumer | Reads | Bound on hot |
|---|---|---|
| The live writer | the current date and the next, with the 60 s date grace (ADR-030 D4) | today and tomorrow |
| The archive import | day D-1, plus the 23:55 `metrics` row filed under D (ADR-034 D3) | yesterday and today on a daily cadence; a late or catch-up import of an older day recalls its partition (D6), so it sets no bound |
| The capture's seed scan | 7 days back, 1 day ahead (`SEED_LOOKBACK_MS`, `ingest.rs`), manifests only (D7 *Seeds*) | **today − 7 … tomorrow: the binding bound**, for the degraded start (below) |
| ADR-052 warm-up, `mie equivalence` | the whole chain from the origin, through the union | none. Cold reads lengthen `ready_after_ms`, which ADR-052 D12's 90 min trigger and D13's queue budget see |
| Absorption (#22, ADR-051) | a run of at least 25 h from its start, through the union | none |
| The slippage calibration (ADR-061) | the depth stores, through the union | none |
| #99 | see below | none |

- **Result: hot holds every date from today − 7 (UTC) onward.** The seed
  window starts at `now − 7 d`, which falls on date today − 7 at any time
  of day, so that whole date must be on hot. Its end, `now + 1 d`, covers
  tomorrow, whose partitions are new and never eligible. In bytes, hot
  holds 7 full dates (today − 7 … today − 1, where today − 7 is only
  partly inside the window but a partition is the unit, D6), today's
  partial date (at most one day) and tomorrow's open-kline records (about
  nothing). D6 runs after each seal pass, so the cadence adds at most 300 s.
  H = 8 days of bytes (D10).
- **Why 7 days.** The 7 d is ADR-032's seed lookback, an "engineering
  default, not measured" there. This ADR's own reason is the coupling:
  hot ≥ lookback, so the seed scan's result never depends on the copy
  ledger. A normal start lists hot and the ledger, never a cold root, and
  gets the same seeds at any hot window (D7 *Seeds*). The window matters
  in the degraded start, a lost ledger on an intact hot (D7), where the
  capture must still start and the seed scan can list hot only.
  - Below it, the degraded start's hot listing misses the partitions
    already removed from hot inside the lookback. A stream whose newest
    event lies in one of them gets no seed, its resume no `Disconnected`
    gap, and the delivered events then depend on the tier state, which
    changes ADR-032 D5's semantics. The alternative of refusing the
    degraded start loses raw data until the rebuild.
  - Above it, the only cost is hot storage (D10) and a longer hot restore
    (D11).
  - If a later ADR changes `SEED_LOOKBACK_MS`, the hot window follows.
- **In code** (#190): `mie_cli::ingest::first_hot_date(now)` is the UTC
  date of `max(now − SEED_LOOKBACK_MS, 0)`, the first day of the seed
  window, computed by the same function that opens that window. Nothing
  configures it. `mie store adopt` passes it, from the system clock, to
  the adoption, whose library call takes the first hot date as a
  parameter: that parameter is the seam of the short-window test
  configuration of Accept-when item 2, and the only way to adopt with
  another window.
- **Rejected, a 2-date hot window** (the writer's and the daily import's
  own bound). With a readable ledger it would give the same seeds, but in
  the degraded start a stream quiet for longer than the window would get
  no seed, with the consequence above.
- **#99 contributes no number** (accepted by the operator at STOP 1), so
  #99 still moving does not reopen this decision:
  - its harness is pinned to main `6ff73d1` and reads one `raw_root`; its
    store is a pre-cutover separate root and stays in one root, unmoved,
    until #99 closes (D9);
  - its pending FOMC session adds a run to that store and changes no rate
    class used here (M1-6 is already its rate);
  - a superseded hold-back (ADR-032 D6) changes no raw byte and no seed
    window.

### D9. Pre-cutover stores

Each pre-cutover store (the soak and session stores, 3.7 GB together, M1
live table) is kept whole, root and journal. If one ever moves, it moves
as a whole store that keeps its relative layout. None is merged into the
production root: they have their own journals and multi-day holes
(ADR-052 D2). They are live-only data, so D11 applies: each store gets
whole-store copies on k independent devices, verified against the store's
own manifests and journal. Copying moves nothing, so #99's store stays
where its harness reads it (D8).

### D10. Sizing formula

Inputs:

- r_s: bytes per day of live stream s. Initial values from M1; on the
  server, the trailing rate measured from manifests (Σ `bytes` of the
  parts sealed in the last N days over N days, the M1 method).
- a: archive bytes per imported day, 0 when imports stop. M1-13:
  43.2 MB/day for the default datasets, plus 81.5 MB/day for opt-in
  `trades`.
- H: the hot window in days of bytes, 8 (D8).
- O: the cold-outage days the hot tier must absorb (operator input at
  provisioning, below).
- k: copies of every live-only file on the copy targets, each on an
  independent device, k ≥ 2 (D11). The hot copy never counts towards k.
- k_A: copies of the archive bytes on the copy targets, 2 (D11).
- A: the archive bytes, 51.0 GB on the host today (M1-12).
- S: the pre-cutover stores, 3.7 GB (D9).
- J: the daily growth of the journal, the import ledger and the copy
  ledger: 5.1–15.1 MB (M1-11) + 0.006 MB (M1-15) + about 1.65 MB per day
  of capture + 0.012 MB per imported day (copy ledger, estimated from
  measured records, Numbers table).
- P: the verification period (D11, operator input).
- Z: the import staging, one archive zip at a time (ADR-034: one request
  at a time, each zip deleted once imported), so the largest zip the
  importer fetches; the operator reads it from the import log at
  provisioning.
- B: the bytes of the largest single import run on hot. The run holds the
  archive source lock for its whole duration, so D6 cannot remove any of
  its partitions before it ends (D6 *The source lock*). A daily import
  is about one day of a; a 12-month backfill like #12 is the whole year,
  365 × a = 15.8 GB for the default datasets, 45.5 GB with `trades`
  (+ 365 × 81.5 MB = 29.7 GB; M1-13).

Formulas (days counted from the start of production capture, t in days):

- hot ≥ (Σ_s r_s + a) × (H + O) + J × t + Z + B + the filesystem
  reserve. The journal and the ledgers never leave hot, so they grow with
  t.
- each copy device ≥ Σ_s r_s × t + J × t + S, plus A + a × t on the k_A
  archive copy devices. Every one of the k devices holds a full copy; a
  device shared by live and archive copies holds both terms.
- yearly growth over all devices = k × 365 × (Σ_s r_s + J) + k_A × 365 × a.
- O is also the longest time a newly sealed file can sit with a single
  copy (D11).

Initial values at k = k_A = 2 (Numbers table for the arithmetic):

| | Week-weighted (M1-5) | Busiest hours (M1-6) |
|---|---|---|
| hot, without the reserve | 6.35 GB + 0.79 GB × O + 2.65 GB per year | 9.36 GB + 1.17 GB × O + 6.12 GB per year |
| each copy device, year 1 (live + J + S + archive) | 347 GB | 488 GB |
| each copy device, every later year | +292 GB | +433 GB |

The initial values cover the default archive datasets only. Importing
the opt-in `trades` too adds 81.5 MB per imported day (M1-13), so about
+30 GB per year on each archive copy device and 0.65 GB on hot (81.5 × 8).
They also leave out Z and B: a daily import adds about one day of a, and
a large backfill is placed by the bootstrap below instead of through hot.

The busiest-hours column is an upper bound by construction for the hours
on record, not for a crash day: the archive's busiest `aggTrades` day was
5.5 times its mean (M1-14). Provisioning sizes from the busiest column; the
server's trailing rate replaces both once it exists.

**Bootstrap: existing data never passes through hot.** A (51.0 GB) is 5–8
times the initial hot size, so copying it onto hot first would fill it.
After `mie store init` and `mie store init-root`, `mie store adopt
--config <ingest config> [--archive-config <archive config>] --from
<store root> [--journal <path>] [--import-ledger <dir>]` (#190)
therefore *adopts* an existing store: it copies every sealed file from
the store's current location straight to every copy target by the D5
protocol, verifies it, appends the manifest and copy records to the copy
ledger, and records every partition older than the hot window as removed
from hot; the hot-window partitions, the store's import ledger entries
and its journal are copied to hot. The production archive store is
adopted into the production store. The protocol (#190):

- **The source is only read.** Its `.lock` files are opened read-only and
  tried, never created, so an active writer is refused and the source
  stays byte-identical.
- **Refusals before anything is written:** no `cold_roots`; hot without
  its marker; an archive configuration of another store; `--import-ledger`
  without an archive configuration (it names hot's import ledger); a
  `--from` that is missing, is not a directory, holds `.mie/` (a tiered
  hot is partial by construction), or equals, contains or lies inside hot
  or a cold root; a writer on the source.
- **Locks, never waiting, held for the run:** the pass lock, then hot's
  writer of every source the run writes. Why a writer and not a bare
  lock: opening it runs ADR-030 recovery first, which rolls a crashed seal
  on hot forward. Without it the copy onto hot would delete that seal's
  pending files as copy debris and lose a file. A crashed adoption's own
  hot copies are crashed seals by construction (D5), so the next run's
  recovery handles them too.
- **Checks under the locks, still writing nothing:** hot's copy ledger is
  readable; every copy target presents its marker, which is refused, not
  skipped as in the pass, because an adoption must leave every file with
  k copies; ids and devices are distinct (D11); the source holds no seal
  debris (`replica::list_unsealed`), which the adoption cannot recover
  because it never writes the source; every source part's data exists
  and matches its manifest (size, then SHA-256, streamed), so a damaged
  source is refused with nothing written instead of stopping the run
  after records and copies (review of #200); every file the copy ledger
  records and the source does not list is *complete*. Complete is one
  predicate, the end state a passed adoption guarantees: the file is on
  hot unless its partition is recorded removed (counting the `removed`
  records this run will write), and the ledger records a copy of it on
  every copy target. A file published on a target without its `copy`
  record does not count, since nothing would ever record it. Why: write
  (2) below records every manifest before the first copy, so a run that
  stopped and is re-run against another store (a backup lacking a file,
  another `--from`) would otherwise pass and leave a record that keeps
  a recorded file that no root completes for good (its partition's
  recall then fails on it), or a removed file below k, while naming a
  re-run that already passed (review of #200). The refusal names each path and what it
  lacks, and writes nothing. A file on hot that a replication pass left
  short is refused the same way; `mie store replicate` completes it. The
  same predicate is asserted over every recorded file once the closing
  pass has run, and a gap fails the run, so a PASS always leaves every
  adopted partition hot holds whole there and every file at k copies.
  **A target added or replaced after files left hot** (resolved by `mie
  store repair`, #192): a copy target added after an adoption, or a failed
  one replaced under a new id, holds no copy of the files that already
  left hot, and the replication pass copies from hot only. Those files fail the predicate.
  The class is: not on hot (its partition is recorded removed), short of
  a copy on a configured target, and with at least one `copy` record in
  the ledger on any root id, configured or not. Unlike the other gaps it
  does not block the writes: such a file lies in a partition recorded
  removed (so an append recalls it, from a target that holds it) and the
  run never writes its path, so no path is reused and no other bytes get
  in.
  The run adopts what it reads, then fails at the end, naming each such
  path, the targets holding its recorded copy, the targets lacking one,
  and the remedy:
  - when a configured target holds a recorded copy: `mie store repair`,
    which copies it from that target (D11 *As implemented*, R2), after
    which the next adoption passes. The message names both causes, a
    target added or replaced, or an adoption that stopped before it
    reached every target;
  - when its copies are recorded only on roots no longer configured
    (every target replaced or lost, review of #200 finding 7): the
    repair cannot help, since no configured target has a good copy, and
    the message names the only remedy, re-adopting each original store
    in turn, which copies its own files to every configured target.

  A recorded file with no `copy` record at all is the ghost of a stopped
  adoption and still refuses up front (finding 3). Why not refuse up front: with two adopted
  stores (the #22 store and the archive, the production shape), each
  re-adoption would be refused for the other store's files, a deadlock
  that only the repair breaks. Re-adopting every earlier store in turn
  ends with PASS, and so does one repair. Why
  not pass: files would stay below k on the new target with no step that
  ever fills them. A file on hot that only lacks copies still refuses up
  front, with `mie store replicate` as its remedy. The source's import
  ledger holds no `PENDING`; every source archive part is listed by a source entry with
  its manifest's SHA-256 (D11 *Archive parts wait for their import
  entry*), every part an entry lists is in the source or already in the
  store, and an archive part without `--import-ledger` is refused.
- **The path rule** (D5). Each source path's manifest is compared with
  the copy ledger's `manifest` record, hot's manifest and each copy
  target's manifest, wherever they exist; the target check catches a
  published copy that has no record yet. Equal everywhere is an identical
  path, resumed or skipped. Anything else, and a path the ledger records
  as lost, held, quarantined or replaced, is `Integrity` naming the path
  and where it differs, and the run ends with nothing written. Each source
  entry must be absent from hot's import ledger or byte-identical to it,
  and hot's journal absent or a byte prefix of the source journal (the
  empty file included). Why a prefix and not only "absent or empty": a
  re-run then resumes an interrupted journal copy.
- **The write order:** (1) `removed` for every source partition older
  than the hot window that has no directory on hot and is not recorded
  removed yet; (2) the `manifest` record of every source file the ledger
  does not know yet, before any copy; (3) per file in path order, every
  copy target without its `copy` record (the marker re-read before and
  after the copy, then the `copy` record), then hot when the partition is
  on hot's side (a hot-window date, or a directory already on hot, and
  not recorded removed); (4) the source's entries to hot's import ledger,
  after all their parts; (5) the journal, extended as a byte prefix; (6)
  one replication pass under the held pass lock, so the ledger, the
  journal and the entries have k copies before the run returns. Why
  `removed` first: from the first byte on, an append into those dates
  recalls the partition instead of numbering from hot's empty listing
  (D6), so no path can be reused while the adoption runs or after it
  crashed. A `removed` record of an adopted
  partition asserts only that hot holds no copy; adoption deletes
  nothing, and a run that leaves a file below k fails. Why the
  `manifest` records before any copy: from the first publish on, the
  writer's union numbering then numbers a new part of every adopted
  partition above every part the adoption will copy (D6). This is the one place where a `manifest` record
  precedes its first verified copy. Until the re-run completes, a
  selection that covers such a file lists it and its read fails with
  `Integrity` (missing on every root), never a shorter selection. Why
  targets before hot: a crash then leaves extra copies on the targets,
  never a hot file that the ledger does not list.
- **Resuming and failure.** A re-run with the same arguments resumes,
  because identical paths are only completed. A re-run must read the
  store the stopped run read, or one holding at least its recorded
  files: a store without one of them is refused (the check above), and
  its message names the re-run with the store it read. The writes stop at the
  first failure, which is named: a store cannot be half adopted on
  purpose, and going on would only copy more bytes before the same
  failure. The source data is verified twice: in the check phase, so a
  damaged source is refused before anything is written, and again while
  it is streamed (D5), which catches a source that changed in between.
  The cost is reading the source twice (51.0 GB of archive plus the
  live store, D10), once per adoption, which is a one-time bootstrap.
- **Rejected,** writing the adoption into `mie store init` (the wording
  before #190): adopting several stores (the #22 store, then the archive)
  and later backfills needs a verb that runs more than once on an
  initialized store. The hold-out store and the pre-cutover
stores stay separate stores and get whole-store copies (D9), so they never
enter the production hot either. A future backfill of the same size takes
the same path: import into a scratch store elsewhere, then adopt (for days
the store does not hold yet; a path the store already holds with other
bytes is `Integrity`, D5). Why: B for a whole-year import is larger than
hot, while adoption bounds hot by the formula above.

What breaks:

- hot too small: `ENOSPC`, a writer error, the capture stops (ADR-032 D10)
  and raw data is lost;
- a copy device too small or full: copies stop, files stay below k, hot
  removal waits (D6), hot fills, and the same failure follows.

