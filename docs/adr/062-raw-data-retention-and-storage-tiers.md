# ADR-062: Raw-data retention and storage tiers

- Status: accepted; the intact-hot remedy that D11 leaves to #217 (H0,
  RA5, R7) is decided by ADR-065, which supersedes R7's reason "preferring
  the copies over hot's live journal is the guess step 5 rejects" where two
  copies contradict hot over its whole length, and R7's agreement
  condition, replaced by hot's strict byte-wise majority over every byte
  the rebuild writes (ADR-065 D8); ADR-066 supersedes R7's reason "the
  journal has no chain" for journal lines that carry its per-line check
  (a line's own check attributes one copy against hot, ADR-066 D5), and
  adds the copy-ledger kind `lost-line` (ADR-066 D8), which D7's fold
  counts among the kinds that do not change the file list, beside
  `finding` and `verify`; ADR-067 adds D5's second exception (a copy
  target's self-consistent other file under a recorded path, moved by
  `mie store repair --move-other-files` into that root's
  `.mie/damaged/<at_ms>/`), supersedes R1's and R2b's "a self-consistent
  other file is refused and never moved" (D11 *As implemented (#192)*
  and the #219 addendum) and the *Consequences* and H7 sentences that
  leave such a file one copy short for good, and adds the copy-ledger
  kind `displaced`, which D7's fold counts among the kinds that do not
  change the file list
- Date: 2026-11-05
- Amended: 2026-11-15 (#219)

Relation to earlier ADRs: this ADR supersedes one point of ADR-034 D4:
an archive file's import entry can be superseded by a later one (D11,
*Held archive parts and their resolution*), where ADR-034 D4 has exactly
one immutable entry per archive file. ADR-034's status line records it
since #210, the PR that changed the importer, as ADR-052 does for the ADRs
it supersedes. It builds on ADR-030 (the immutable raw
store and its dataset version), ADR-032 D5 and D10 (the seed lookback,
the seal cadence), ADR-039 (replay over the raw store) and ADR-052 (the
history chain from a fixed origin). #196 restated the CLAUDE.md
invariant 4 and `docs/data-availability.md` for the tiered model; the
other accepted ADRs are unchanged.

The decisions record the #134 plan
(<https://github.com/Replikanti/mie/issues/134#issuecomment-6660674077>)
and its STOP 1 operator decisions. Every rate and share below comes from
the M1 measurement
(<https://github.com/Replikanti/mie/issues/134#issuecomment-6662697818>),
cited as M1-n.

| Part | Holds |
|---|---|
| [2](062-raw-data-retention-and-storage-tiers/02-d6-hot-removal.md) | D6. Hot removal: the unit and when a partition may leave hot |
| [3](062-raw-data-retention-and-storage-tiers/03-d7-stores-and-copy-ledger.md) | D7. Resolution: how replay and `mie equivalence` find moved data |
| [4](062-raw-data-retention-and-storage-tiers/04-d7-ledger-rebuild-and-seeds.md) | D7, continued: The copy ledger is rebuilt from manifests when it is lost; Seeds |
| [5](062-raw-data-retention-and-storage-tiers/05-d8-d10-hot-window-and-sizing.md) | D8. The hot window, derived; D9. Pre-cutover stores; D10. Sizing formula |
| [6](062-raw-data-retention-and-storage-tiers/06-d11-replication.md) | D11. Copies of live-only data and their verification |
| [7](062-raw-data-retention-and-storage-tiers/07-d11-hot-restore.md) | D11, continued: The hot restore after a hot-disk loss |
| [8](062-raw-data-retention-and-storage-tiers/08-d11-held-archive-parts.md) | D11, continued: Held archive parts and their resolution |
| [9](062-raw-data-retention-and-storage-tiers/09-d11-replace-commit.md) | D11, continued: As amended (#216): read-only roots leave the replace's commit point, and RQ2 refuses only a path they alone hold |
| [10](062-raw-data-retention-and-storage-tiers/10-d11-verify-and-repair.md) | D11, continued: Periodic verification; P, the verification period; On a finding; As implemented (#192): `mie store verify` and `mie store repair` |
| [11](062-raw-data-retention-and-storage-tiers/11-numbers.md) | Numbers and where they come from |
| [12](062-raw-data-retention-and-storage-tiers/12-alternatives-and-acceptance.md) | Alternatives considered; Accept when; Acceptance |
| [13](062-raw-data-retention-and-storage-tiers/13-addendum-2026-11-15.md) | Justification addendum (2026-11-15) |

## Context

Continuous live capture grows the raw store without bound, and nothing
decides what stays on the capture host, what moves, and what is dropped.
ADR-030 made sealed files immutable, so any move or deletion rule needs a
decision. Production capture will run on a server that is not provisioned
yet, so its disk is an input of this ADR, not a fact.

**Measured growth (M1).** Over the 14 live runs on record (8 journals,
October 2026), all seven default streams together grow the store by
19.2–46.9 MB per captured hour, depending on the session (M1-8). The
all-hours runs give 35.6 MB/h on weekdays and 20.6 MB/h on weekends
(M1-3, M1-4), so 750.5 MB per day weighted over a week, about 274 GB per
year (M1-5). The busiest sessions on record, #99's US-session windows,
give 46.9 MB/h, so 1 126.3 MB per day if every hour were that busy, about
411 GB per year (M1-6). `depth` is 87.1–89.1 % of every store (M1-1). A
full live day seals 3 670 files, data and manifests (M1-9). The archive
store on the host holds 51.0 GB (M1-12).

**What constrains retention.**

- A live replay recomputes a whole run from all of its records in
  `receive_seq` order, because the hold-back watermark depends on every
  stream (ADR-039 D1, D2). A clean run with a missing record, or with a
  record count other than its `run_end` count, is an error.
- Every warm start, every `mie equivalence` pass and every
  `--source history` request replays the whole chain from the 2025-10-01
  origin (ADR-052 D1, D2). The origin is fixed, and moving it needs a new
  ADR.
- Research reads live depth: `book.*` (ADR-043), absorption (ADR-051),
  the slippage calibration (ADR-061 D7), the book audit (ADR-038) and #99's
  per-diff lateness.
- Mie does not monitor mount liveness, and an unmounted mount point is an
  ordinary empty directory.

**The issue's premise, corrected.** #134 lists `trades`/`aggTrades`,
`klines`, open interest and `markPrice` as republished in the archive.
Per `docs/data-availability.md` and the ADR-034 Context:

- `forceOrder` has no USD-M archive dataset.
- `markPrice@1s` (mark, index, indicative funding) has only 1m mark-price
  klines in the archive, and mie does not import them.
- Archive open interest is the 5-minute `metrics` sample, while live polls
  every 10 s, which is another `resolution_ms` (ADR-042).
- `depth` and `depthSnapshot` have only the `bookDepth` percentage bands.

So only `aggTrade` and `kline_1m` have an archive counterpart at their own
resolution, and they are 6.2–9.6 % of the bytes (M1-2).

## Decision

Retention is "keep every sealed file". The policy decides only *where* a
file lives: a writable hot tier and read-only cold roots. A file's identity
(relative path plus SHA-256) does not depend on its location, so moving
data changes no dataset version.

### D1. Retention per stream: everything is kept

| Data | Archive counterpart (at its real resolution) | Consumers | M1 rate | Verdict |
|---|---|---|---|---|
| `aggTrade` (live) | `aggTrades`, per aggregate; the event sets differ (ADR-047, ADR-048, ADR-050) | bars, CVD, every trade feature, candidates, triggers; the run's watermark | 19.1–91.9 MB/24 h | keep |
| `markPrice` (live) | none imported (1m mark-price klines exist, not imported) | `derivatives.mark@1` (live only); the run's watermark | 5.2–5.6 MB/24 h | keep |
| `forceOrder` (live) | none (no USD-M dataset) | `derivatives.liq.window.*` (live only); the run's watermark | 0.3–0.6 MB/24 h | keep |
| `kline_1m` (live) | `klines_1m` | kline cross-check (ADR-031); the run's watermark | 9.6–16.1 MB/24 h | keep |
| `openInterest` (live) | `metrics`, 5 min instead of 10 s (ADR-042) | `derivatives.oi.*`, OI candidates and triggers; the run's watermark | 0.9–1.1 MB/24 h | keep |
| `depth` (live) | only `bookDepth` bands | `book.*`, absorption, slippage calibration, book audit, #99; the run's watermark | 406.5–980.8 MB/24 h | keep |
| `depthSnapshot` (live) | only `bookDepth` bands | the book sequencer (ADR-038); the run's watermark | 18.2–30.5 MB/24 h | keep |
| `aggTrades` (archive) | — | the chain's archive segment (ADR-052 D2); archive research | 41.99 MB/day | keep |
| `klines_1m` … `klines_1d` (archive) | — | the kline cross-check (ADR-031, ADR-045) | 0.17 MB/day together | keep |
| `fundingRate` (archive) | — | `derivatives.funding.settled@1`, the chain | 0.7 MB/year | keep |
| `metrics` (archive) | — | archive open interest, the chain | 0.03 MB/day | keep |
| `bookDepth` (archive) | — | raw DuckDB research only | 0.98 MB/day | keep |
| `trades` (archive, opt-in) | — | the `aggTrades` fold (ADR-050), the kline cross-check | 81.5 MB/day mean, when imported | keep |
| capture journal | — | every live replay (ADR-039 D1), the chain | 5.1–5.6 MB/24 h; 15.1 for #99 (M1-11) | keep, on hot |
| import ledger | — | the exactly-once import (ADR-034 D4) | ≈ 6 KB per imported day (M1-15) | keep, on hot |
| copy ledger (new, D7) | — | `select` for moved partitions, D6, D11 | ≈ 1.65 MB per day of capture + 0.012 MB per imported day, estimated from measured records (Numbers table) | keep, on hot |

Rates: live ranges are across the stores with depth (M1 live table);
archive rates are the mean per imported day (M1 archive table).

- **Why the archive is kept although it can be downloaded again.** A
  re-import under a newer `parquet` writes other bytes (ADR-030
  Consequences). That changes the chain's prefix dataset, which turns every
  recorded warm run into `DIVERGED (warm prefix)` (ADR-052 Consequences),
  and it breaks the archive dataset versions that accepted ADRs cite
  (`fa73cb88…`, ADR-030 and ADR-039 Acceptance). Upstream files can also
  change (the `changed` conflict, ADR-034 D4).
- **Why `bookDepth` is kept although nothing in the chain reads it.** It
  is 1.0 % of the archive (M1 archive table). A per-dataset exception
  would need its own deletion path, while the rule "a sealed file is never
  removed from the union of roots" (D5) is what makes immutability
  checkable at all.
- **The hold-out year** (#124) is kept whole. It is a hold-out: re-creating
  it with other bytes would make its single final measurement
  unreproducible.

### D2. Option 3 (drop archive-republished live copies) is rejected, with no exception

- Dropping a stream's live records leaves `receive_seq` holes and a record
  count other than `run_end.records`. ADR-039 D2 makes that an error for
  every clean run, so the run becomes unreplayable as a whole, depth
  included.
- Archive rows cannot replace them. ADR-039 D6 and ADR-052 D2 ("holes stay
  holes", one source per stream) forbid it, and the events would differ:
  97 live aggregates differ from the archive in `q` and `l` (ADR-048),
  archive aggregates omit trades that the fold restores (ADR-047,
  ADR-050), and the `trades` id space differs (ADR-045). Live/replay
  equivalence (ADR-041) compares a live run with its own recompute, so it
  needs the run's own records, never archive rows.
- **Pre-cutover runs are no exception.** They are the acceptance evidence
  of accepted ADRs (the ADR-030 and ADR-039 dataset versions, ADR-038,
  ADR-041, the ADR-051 R0 runs, ADR-061) and the corpus of the still-open
  #99.
- **The rejected saving** is the share of the streams with an archive
  counterpart: 6.2–9.6 % (M1-2), so 47–72 MB per day at the week-weighted
  rate (750.5 × 0.062 … 0.096). It is small because `depth` dominates
  (M1-1), and it would cost every run it touches.

### D3. Option 4 (depth as snapshots or checkpoints only) is rejected

Baseline ADR-022 requires raw order-book events to be preserved. Snapshots
alone remove the book replay that `book.*` (ADR-043), absorption (ADR-051),
the slippage calibration (ADR-061 D7), the book audit (ADR-038) and #99's
per-diff lateness read. They would also change a run's record set, with
the D2 consequence.

### D4. Two tiers: hot and cold

- **Hot** is the writer's `raw_root` on a local filesystem. It must be
  local because the writer lock is `flock` (ADR-030 Consequences).
- **Cold** is an ordered list of filesystem roots with the same relative
  layout, mounted outside mie (operator, STOP 1). Every reader and the
  writer treat them as read-only; only the replicator (D11) writes into
  them. Each root carries a marker file with its root id, written once when
  the root is provisioned.
- **Root markers.** Every root of a tiered store, hot included, carries
  `<root>/.mie/root` (grammar in D7 *Formats and layout*). Hot's marker is
  written by `mie store init` (D7) and always carries the reserved id
  `hot`. A cold root's marker is written by `mie store init-root --config
  <ingest config> --root <path> --id <id>`, once, on a freshly provisioned
  root. It refuses, in this order:
  1. a `--root` that is not lexically one of the configured `cold_roots`;
  2. an id that fails `validate_segment` (1 to 64 characters from
     `[A-Za-z0-9_-]`, the raw store's segment rule, so an id is safe as a
     path segment) or is `hot`;
  3. a hot without its marker: `mie store init` comes first, because the
     device check below compares against hot, and `init`'s cold-marker
     rule (D7) relies on this order;
  4. a root that is missing, is not a directory, or is not empty. The root
     is never created: a created directory lands on the parent's
     filesystem, which is the unmounted-mount-point trap. The only entries
     an empty root may hold are the staging directories of an earlier
     attempt that crashed or failed (the atomic `.mie/` creation, D7);
     the successful attempt removes them. Why: otherwise every retry after
     such an attempt would be refused as "not empty", which names the
     wrong cause;
  5. a root that is not a mount point: its device id (`st_dev`) equals
     hot's, or equals its parent directory's. Why: an unmounted mount
     point is an ordinary empty directory on its parent's filesystem, and
     a marker written there would make it look mounted, so the replicator
     would fill the parent's disk and the real mount, once back, would
     hide the marker and the copies. The parent's filesystem is hot's only
     when the mount points lie on hot's filesystem, so the hot comparison
     alone misses mount points on another filesystem (the system disk's,
     say). The consequence: a cold root is the mount point itself, never
     a subdirectory of a mounted volume. Every device check goes through one
     probe; only the production host can show distinct devices, so this
     acceptance is verified at provisioning, where the command runs
     against the real mounts;
  6. an id that another configured root's marker already carries (a root
     without a marker is skipped; any other read error refuses).

  The `mie store` command group holds `init`, `init-root`,
  `replicate` (one replication pass, D11; #189) and `adopt` (the
  bootstrap of an existing store, D10; #190); the later steps of the
  follow-up add their verbs to it.
- **What a cold root must provide** (#196). The POSIX behaviour mie relies
  on, stated without naming a filesystem, product or host: the production
  host is not chosen yet, and the host runs of #190–#195 used plain
  directories on a development machine (#184 STOP 1 decision 1). Each
  entry names the operations that rely on it and what fails without it.
  Every entry was checked against the code of #187–#195.
  - *Every cold root* (copy targets and read-only roots):
    - **R1, byte-exact reads, coherent after a write on the same host.**
      `select`'s ordered read hashes each file against its manifest (D7);
      the verification reads every copy (`replica::verify_sealed`,
      `check_sealed_copy`); `replica::copy_sealed` reads both temp files
      back before it publishes them, and `replica::extend_prefix` compares
      the copy's last record and reads its appends back. Without it the
      read-back proves nothing, and the verification misses damage or
      reports damage that is not there.
    - **R2, names kept byte for byte.** Names are stored, listed and
      looked up exactly as written, case included, and names that differ
      only in case stay distinct (`validate_segment` allows such pairs,
      and the D5 identity is the byte-exact relative path). Dot-prefixed
      names are allowed: the seal temp names `.part-NNNNN.parquet.tmp` and
      `.part-NNNNN.manifest.tmp`, `.<name>.tmp`
      (`replica::copy_immutable`), `.<name>.rebuild.tmp`
      (`replica::rebuild_prefix`), `.mie/`, `.mie-init-<pid>-<n>.tmp`
      (`root_marker::create_meta`) and `.quarantine/`. The layout's
      characters are `[A-Za-z0-9._=-]`. Without it two paths share one
      file, or a copy is not found under its own path.
    - **R3, complete directory listings** of a directory nothing writes
      during the walk: `mie store rebuild` and `mie store restore` walk
      every cold root (`replica::list_sealed`, `list_evidence`,
      `list_temps`) under the pass and verification locks. A dropped entry
      turns a present file into a lost candidate.
    - **R4, read access for every reader:** `mie replay`, `mie
      equivalence`, the importer's recall and every `mie store` command
      can read and list every root.
  - *A copy target in addition:*
    - **T1, one filesystem per root, with no mount point inside it.**
      Every rename mie does on a copy target stays within the root: the D5
      publish (`copy_sealed`, `copy_immutable`), `replica::move_aside`
      into `.quarantine/<id>/…` (the replace) and into
      `.mie/damaged/<at_ms>/…` (the repair and the hot restore),
      `replica::move_file_aside` and `rebuild_prefix` (the repair's and
      the rebuild's moves of a damaged or non-prefix tail copy), and
      `create_meta`. A rename across filesystems fails (`EXDEV`).
    - **T2, atomic rename** of a file or a directory within the root,
      where a directory rename onto an existing non-empty directory fails:
      D5 publishes the data, then the manifest ("sealed iff its manifest
      exists", ADR-030); `copy_immutable` and `rebuild_prefix` publish
      their temp names the same way; and in `create_meta` the first of two
      `init-root` calls wins. Without it a crash can leave a partial file
      under its final name, which every reader takes for a sealed one.
    - **T3, `fsync` that makes data and entries durable before it
      returns,** for files and for directory descriptors: `write_new`,
      `stream_copy`, `extend_prefix`, and `sync_dir` (`lib.rs`: it opens
      the directory and fsyncs it; an error stops the copy), used by
      `copy_sealed` and `ensure_dir`. The `copy` record is appended only
      after these (D5), so a medium that acknowledges `fsync` early can
      leave a copy record without its copy after a power loss.
    - **T4, appends to an existing file followed by `fsync`, one writer at
      a time:** `extend_prefix` for `.mie/copy-ledger` and
      `.mie/journal/<file name>` (D11), single-writer through
      `.mie/replicate.lock` on hot. Without it the tail copies cannot grow
      and every pass fails.
    - **T5, files larger than 4 GiB.** The journal copy only grows, by
      5.1–15.1 MB a day (M1-11), and passes 4 294 967 296 B after 284 days
      at 15.1 MB a day (842 at 5.1); the ledger copy grows about 0.61 GB a
      year (Numbers table). Below that limit the journal's tail append
      fails within the first year at #99's rate.
    - **T6, permissions:** the user that runs `mie ingest` and `mie store`
      can create, write, rename, fsync and remove files and directories in
      every copy target, and can clear a file's write bits
      (`recovery::mark_read_only`; its error stops the copy). A file whose
      write bits are cleared can still be renamed or removed while its
      directory is writable: the publish renames the read-only temp,
      `move_aside` moves read-only copies, and `remove_if_present` removes
      the debris of a crashed copy.
    - **T7, a device id (`st_dev`)** distinct from hot's and from every
      other copy target's (`store::check_devices`, on every replication
      pass and in every other `mie store` command that uses the copy
      targets), and from its parent directory's (`init-root` refusal 5,
      for every root it marks). On the provisioned host, `mie store
      init-root` and the first replication pass verify it for real,
      without any override. Mie stores no device id, so ids need not be
      stable across remounts. Independence of the devices behind distinct
      ids stays a provisioning duty (D11).
    - **T8, no locking on cold roots:** every `flock` mie takes is on hot
      (`.mie/copy-ledger.lock`, `.mie/replicate.lock`, `.mie/verify.lock`,
      the writer locks `source=<s>/.lock`), so hot stays a local
      filesystem (*Hot* above) and a cold root needs no lock support.
    - **T9, capacity** per D10.
  - Checked and not listed: hard links (`copy_ledger::link_aside`, on hot
    only), modification times (V8's `within_grace` reads hot only) and
    exclusive create (`create_new` in `write_new`, `stream_copy`,
    `extend_prefix` and `rebuild_prefix` is used, but the pass lock on
    hot already excludes a second writer; in the root marker's staging
    directory, T2's directory rename decides between two `init-root`
    calls).
- **Option 1 (everything on the local disk)** is the configuration with
  no cold root, and it stays valid while the hot formula (D10) fits the
  disk. It loses as the policy because the fast local disk would have to
  grow with the whole history (D10: hundreds of GB per year), and because
  one disk is one copy (D11).
- **Option 2 (tiered storage)** is this decision. The cold medium (a disk,
  a NAS, an object store behind a filesystem mount) is a provisioning
  choice outside mie.

### D5. Immutability under tiers

This is how the raw-store immutability invariant reads once files can
live in more than one root (approved as written at STOP 1).

- A sealed file is identified by its relative path and SHA-256, as in its
  manifest and in every dataset version (ADR-030, the `file <path> <rows>
  <sha256>` lines). Its bytes, its manifest and its relative path never
  change, and it is never removed from the union of the roots. The one
  exception is the *replace* resolution of a held archive part (D11): the
  held part and every other part of the import entry it supersedes (the
  whole superseded generation, #211 RQ2) move to a quarantine directory
  within each root, are never deleted, and every selection that covers
  them fails until the re-import's entry replaces them, so no selection
  silently loses them.
- **The copy protocol.** A copy writes the data and the manifest to the
  destination under hidden temp names, fsyncs them and verifies the
  SHA-256 against the manifest. It publishes the manifest last, because "a
  file is sealed iff its manifest exists" (ADR-030), and then records the
  copy in the copy ledger (D7). The hot copy is removed only by D6, after k
  verified copies exist. So at every instant each sealed file is complete
  in at least one root.
  - **Temp names and steps are the seal's** (#189). The copy writes the
    data to `.part-NNNNN.parquet.tmp` and fsyncs it, writes the manifest
    text verbatim to `.part-NNNNN.manifest.tmp` and fsyncs it and the
    directory, reads both back and verifies them against the manifest,
    marks both read-only, renames the data, then the manifest, and fsyncs
    the directory. The data is streamed through a bounded buffer. Why: a
    crashed copy on any root then passes through exactly the intermediate
    states of a crashed seal, which ADR-030 recovery already defines (a
    data temp file alone is discarded, a temp file or published data with
    its pending manifest is rolled forward). That matters once the recall
    and the hot restore copy onto hot, where the writer's recovery runs.
    Rejected, copy temp names of their own (`.copy.tmp`): writer recovery
    ignores names it does not own, so a crashed copy on hot would leave
    debris that blocks D6's "no `.tmp` file" eligibility for good, and the
    copy's states would need a second recovery definition.
  - **A destination that already holds the path.** Its manifest must equal
    the source's byte for byte and its data must verify: the copy then
    only records itself. Data without a manifest (a copy that crashed
    between the two renames) is verified against the source manifest and
    completed by publishing the manifest; data that fails is `Integrity`
    and is never overwritten. A copy's temp debris is removed.
  - **The D5 guard runs before the copy** (#199 review). Hot's manifest
    text is compared with the copy ledger's `manifest` record for the path,
    and a path with two recorded texts is refused, before any byte is
    written to a target. Why: checked after the copy, a hot manifest that
    differs from the recorded one would already sit on the new target, and
    two targets would hold two versions of one path.
  - **The marker is re-read before every write to a target and every
    record about it** (D11 *Replication*; operator, #199 review).
- The same relative path in two roots must be byte-identical, data and
  manifest; anything else is `Integrity`.
- A copy never recompresses, merges parts or re-encodes: any of these
  changes the hashes and so every recorded dataset version.
- Why this reading: the invariant exists so that every derived result
  reproduces from versioned raw data (ADR-003, ADR-022). The dataset
  version names paths and hashes, never a location, so a file that moves
  but keeps its bytes, manifest and path reproduces every result that
  cited it. Rejected, reading immutability as "never moves": it would force
  option 1.

Part 2, moved unchanged: [D6. Hot removal: the unit and when a partition may leave hot](062-raw-data-retention-and-storage-tiers/02-d6-hot-removal.md).

Part 3, moved unchanged: [D7. Resolution: how replay and `mie equivalence` find moved data](062-raw-data-retention-and-storage-tiers/03-d7-stores-and-copy-ledger.md).

Part 4, moved unchanged: [D7, continued: The copy ledger is rebuilt from manifests when it is lost; Seeds](062-raw-data-retention-and-storage-tiers/04-d7-ledger-rebuild-and-seeds.md).

Part 5, moved unchanged: [D8. The hot window, derived; D9. Pre-cutover stores; D10. Sizing formula](062-raw-data-retention-and-storage-tiers/05-d8-d10-hot-window-and-sizing.md).

Part 6, moved unchanged: [D11. Copies of live-only data and their verification](062-raw-data-retention-and-storage-tiers/06-d11-replication.md).

Part 7, moved unchanged: [D11, continued: The hot restore after a hot-disk loss](062-raw-data-retention-and-storage-tiers/07-d11-hot-restore.md).

Part 8, moved unchanged: [D11, continued: Held archive parts and their resolution](062-raw-data-retention-and-storage-tiers/08-d11-held-archive-parts.md).

Part 9, moved unchanged: [D11, continued: As amended (#216): read-only roots leave the replace's commit point, and RQ2 refuses only a path they alone hold](062-raw-data-retention-and-storage-tiers/09-d11-replace-commit.md).

Part 10, moved unchanged: [D11, continued: Periodic verification; P, the verification period; On a finding; As implemented (#192): `mie store verify` and `mie store repair`](062-raw-data-retention-and-storage-tiers/10-d11-verify-and-repair.md).

Part 11, moved unchanged: [Numbers and where they come from](062-raw-data-retention-and-storage-tiers/11-numbers.md).

### Out of scope

- Implementing the multi-root store, the copy ledger, the replicator,
  hot removal, the verification, repair and rebuild commands, the
  `cold_roots` keys and the writer refusal (the follow-up).
- Scheduling the verification, monitoring mount liveness and choosing the
  devices (host-ops).
- Provisioning or choosing the server, its disks or the cold medium.
- Changing the stream set, the depth cadence, `SEED_LOOKBACK_MS` or the
  hold-back (#99).
- The ADR-052 engine snapshot (D12) and #140.
- Moving or deleting any existing store.

## Consequences

- Growth is linear and unbounded: nothing can be deleted while ADR-052's
  origin holds, and moving the origin needs a new ADR. At k = 2 the copy
  devices grow by 585–866 GB per year together (D10: 2 × 292.35 … 2 ×
  433.02).
- Each day's 3 670 files (M1-9) are copied to every copy target and
  verified within P. Merging parts to reduce that is rejected (D5).
  `select` lists no cold root (D7), so the listing cost falls on the
  verification and the rebuild only.
- A known open gap (#219, <https://github.com/Replikanti/mie/issues/219>):
  a copy target can stay one copy short of a path hot holds, and no mie
  command clears it. Case 1, an unrecorded damaged copy, is a repair rule.
  Case 2, a self-consistent other file under the path, needs an ADR. If
  that ADR adds a second exception to D5's single exception (the *replace*
  resolution's quarantine), D5 and CLAUDE.md invariant 4 are amended with
  it.
- The warm-up is slower when its prefix is on cold: after the cutover's
  first week the whole archive segment is. ADR-052 D12's trigger and D13's
  queue budget fire on measured values, so they still fire correctly. The
  cost with a live segment on cold can be measured only once #106's
  cutover exists; it is recorded here for #106 and production, not as an
  acceptance criterion.
- Verification reads compete with warm-up reads; P's lower bound states
  the cost of a pass.
- A cold outage or a full copy device keeps new files at one copy. O
  bounds that window, the verification reports every file below k, and
  hot removal waits (D6).
- A lost copy ledger on an intact hot stops replication, hot removal and
  imports and turns every warm-up cold until the rebuild; the capture
  continues (D6, D7). The operator's rebuild time counts against O.
- A lost hot disk stops the capture until the hot restore ends (D11). The
  restore time is a hole in the live data, marked by the resume's seed gap.
  This is the price of never reusing a path or splitting the journal.
- A late archive import into a removed day recalls the partition to hot
  first (D6), so hot briefly holds that day again.
- After a hot loss, an archive file whose entry copy the loss interrupted
  leaves held parts: selections covering them fail with `Integrity` and
  the importer halts until the operator's resolution step (re-admit, or
  replace with its dataset-version cost); the live capture is not
  affected (D11).
- The follow-up work: the multi-root store (listing order, the
  disappearing-partition rule, `Integrity` on held files), the copy ledger
  with its hash chain and lock, the init step with adoption and markers,
  the replicator (root markers, the device-id check, the copy order,
  archive parts held until their import entry, tail appends), hot removal
  under the source lock, the recall, union part numbering, the
  verification, repair, rebuild and hot-restore commands, the hold with
  its re-admit and replace resolution, superseding import entries (ADR-034
  D4), the start refusal on a hot without marker, the `cold_roots` keys,
  and tests.

Part 12, moved unchanged: [Alternatives considered; Accept when; Acceptance](062-raw-data-retention-and-storage-tiers/12-alternatives-and-acceptance.md).

Part 13, moved unchanged: [Justification addendum (2026-11-15)](062-raw-data-retention-and-storage-tiers/13-addendum-2026-11-15.md).
