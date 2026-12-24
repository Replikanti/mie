# [ADR-062](../062-raw-data-retention-and-storage-tiers.md), part 12: Alternatives considered; Accept when; Acceptance

## Alternatives considered

- **Option 1, everything on the local disk.** Valid as the configuration
  without cold roots; rejected as the policy (D4).
- **Option 3, drop live copies of archive-republished streams.** Rejected
  for every run (D2).
- **Option 4, depth as snapshots only.** Rejected (D3).
- **A per-stream deletion schedule.** Rejected: no live stream can be
  dropped (D2), and the archive cannot be re-created as the same bytes
  (D1).
- **A per-file move.** Rejected: part numbers are per partition (D6).
- **Recompressing or merging on a move.** Rejected: it changes every hash
  and dataset version (D5); ZSTD is rejected in ADR-030 too.
- **A native object-storage client in mie.** Rejected: new dependencies,
  credentials and `deny.toml` changes, against a filesystem mount outside
  mie. The operator chose the mount at STOP 1.
- **Deletion after N years.** Rejected: it needs a new ADR-052 origin.
- **A hot-only seed scan.** Rejected (D8).
- **A union built from cold listings.** Rejected: an empty mount point
  reads as no data (D7).
- **One copy (k = 1), or two copies on one disk or NAS.** Rejected (D11).
- **A local mirror for hot instead of early replication.** Rejected: mie
  cannot read a mirror's halves separately, so the per-copy SHA-256 check
  cannot reach them.
- **A read that falls back past a bad copy.** Rejected: it would hide a
  lost copy (D7).
- **Automatic repair.** Rejected (D11).
- **Copying the journal and the copy ledger whole on every pass.**
  Rejected for tail appends: the per-pass cost would grow with the file
  (D11).
- **A copy ledger without a hash chain.** Rejected: with k = 2 a prefix
  mismatch cannot say which copy is damaged (D7).
- **A chain hash over the whole ledger prefix.** Rejected for the chained
  hash (operator, #187 STOP 1): it covers no hash of the last record,
  reports damage one record late, and re-hashes the whole ledger on every
  append (D7).
- **Rebuilding the copy ledger from root listings alone.** Rejected: it
  cannot tell a lost file from one that never existed, and an unmounted
  root would read as empty; the rebuild requires markers and cross-checks
  the journals and the import ledger (D7).
- **An implicitly created copy ledger.** Rejected: a missing ledger would
  read as "nothing was ever moved" (D7).
- **Refusing writes to a removed partition.** Rejected for the recall: a
  late archive file would become a permanent hole (D6).
- **Gating removal of archive partitions on an import window.** Rejected:
  a catch-up after an outage has no bound (D6).
- **Reading the copy ledger before listing hot, or caching it.** Rejected:
  a concurrent removal would shrink the selection silently (D7).
- **A single copy-ledger writer process.** Rejected for a lock: the
  verification, repair and import run without a capture (D7).
- **Capturing on an empty hot after a hot loss.** Rejected for the hot
  restore: reused part paths, a split journal and missing seeds (D11).
- **Refusing the degraded start when only the ledger is lost.** Rejected:
  it loses raw data although hot still holds every part and the journal
  (D7, D8).
- **Bootstrapping existing stores through hot.** Rejected for adoption:
  A is 5–8 times the hot size (D10).
- **Union `select` over removed partitions only.** Rejected: a recall or
  restore in progress shows a partial partition on hot (D7).
- **Replicating the importer's `PENDING` marker.** Rejected for holding
  archive parts until their entry exists: a cold copy of the marker can
  be stale or name the next file (D11).
- **A restore that writes `PENDING` for unlisted archive parts.** Rejected
  for the hold and an explicit resolution: it maps parts to files by date,
  which is wrong for `metrics` and `fundingRate`, needs a network fetch
  that can stop the restore and so the live capture, and dead-ends when
  the upstream file was republished (D11).
- **Any archive finding that stops the hot restore.** Rejected: the live
  capture waits for the restore, and archive data can be downloaded again
  while live data cannot (D11).
- **Quarantining held parts at the restore and skipping them in
  `select`.** Rejected: they belong to a completed import, so selections
  would shrink silently and cited runs would diverge (D11).
- **Only a fresh re-import as the resolution.** Rejected for re-admit
  first: a re-import writes new parts and turns every run that cited the
  old ones `DIVERGED (warm prefix)`, even when the upstream file never
  changed (D11).

## Accept when

Reachable on the capture host, without the production server. The
follow-up implementation:

1. takes copies of the #22 r2 store and of the archive store, moves every
   eligible partition to a cold root, and `mie replay --source live`,
   `mie replay --source archive` and `mie equivalence` print byte-identical
   reports (dataset version, event-stream hash) before and after the move;
2. after moving every eligible partition of a copy of the #22 r2 store to
   a cold root, starts `mie ingest` (a) with the cold root unreadable and
   (b) with the copy ledger deleted on the intact hot (the degraded
   start), and journals in both the same seeds as a single-root start
   while the capture runs. In a test configuration whose hot window is
   shorter than the lookback, (b) misses the seed of a stream quiet since
   a removed date, which shows that the bound is the binding one;
3. passes the copy, hot-removal, crash and race tests, including a
   removal that lands between a `select`'s hot listing and its ledger
   read (the selection keeps every file and its dataset version), a
   partition renamed while its files are listed (no empty partition), and
   a `select` that lists hot while a recall or the hot restore has copied
   back only some of a partition's files (the selection still holds every
   file and the same dataset version);
4. with one copy target replaced by an empty directory, prints the
   byte-identical item 1 reports from the other copy. With both copy
   targets empty, `mie replay` and `mie equivalence` fail with `Integrity`
   naming a removed file, and never print a report with fewer files, a
   hole or another dataset version;
5. with one byte flipped in one data copy, the verification exits non-zero
   and names the file, the root and the SHA-256 mismatch. The repair
   restores the copy, the next verification passes, and the item 1 reports
   stay byte-identical;
6. refuses a configuration whose two copy targets are on one filesystem,
   and the replicator refuses a copy target without its marker;
7. with one byte flipped in one copy of the copy ledger, the verification
   names the ledger, the root and the first record whose hash chain fails;
8. with the hot copy ledger deleted, `mie ingest` keeps capturing, the
   warm-up fails into a cold run naming the missing ledger, and `mie
   replay` fails with `Integrity`. The rebuild then restores a ledger under
   which the item 1 reports are byte-identical. With one data file also
   deleted from every root before the rebuild, the rebuild reports it as
   lost (named by its journal `sealed` record), and a replay covering it
   fails with `Integrity` naming it;
9. after a capture and its replication, with hot replaced by an empty
   directory: `mie ingest` and the importer refuse to start and name the
   hot restore. After the restore, a new capture continues each
   partition's part numbers without reusing a path, `mie replay --source
   live` lists every replicated pre-loss run, the new run's seeds equal
   those of a single-root start over the same data, and the item 1
   reports for windows before the loss are byte-identical. With hot lost
   between a multi-part archive file's replicated parts and its entry, and
   with the network unavailable, the restore still completes and `mie
   ingest` starts; the unlisted parts are held, a `mie replay --source
   archive` covering them fails with `Integrity` naming them (never a
   shorter report), and the importer refuses. Re-admit then writes their
   entry and the item 1 archive report is byte-identical to the pre-loss
   one. In a variant whose held parts do not match the file, replace
   quarantines them, supersedes the entry, the replay keeps failing until
   the re-import's entry exists, and the quarantined bytes remain. With one
   copy of an archive part damaged before the restore, the restore uses
   the matching copy and reports the damaged one for repair, holding
   nothing;
10. an archive import into a stream-date removed from hot recalls the
    partition, appends the next part number, and the partition is removed
    again once its new part has k copies; the remover skips the archive
    source while an import holds its lock; a `mie replay --source archive`
    running during the recall prints the item 1 report byte-identical;
11. the replicator and a verification appending to the copy ledger at the
    same time leave its hash chain valid on hot and on every copy;
12. after a *replace* resolution, the copy ledger is rebuilt three times,
    from a full copy, from a stale copy and from empty (no copy
    verifies). Each time a `select` of that day equals the post-replace
    result: `Integrity` naming the quarantined paths before the
    re-import's entry exists, and after it the new parts with the same
    dataset version as before the rebuild, never a lost file and never
    a quarantined part listed. The same three rebuilds with an unresolved
    hold leave the held parts held, never ordinary files. The same holds
    with a read-only root whose layout holds a moved path, whether it held
    it at the replace or was added after (#216).

Flagged now: the warm-up cost with a live segment on cold cannot be
reached until #106's cutover exists (Consequences).

## Acceptance

Accepted by #196 on 2026-11-14, closing #184. Every *Accept when* item is
evidenced on #184 (each AW line there links its evidence):

| *Accept when* item | Evidence |
|---|---|
| 1, 2, 4 | the #190 host run on copies of the #22 r2 and archive stores: <https://github.com/Replikanti/mie/issues/190#issuecomment-6713452647> |
| 3, 6, 7, 11, 12 | offline tests on `main` `a08234a`, 25 of 25 named tests `ok` in CI run <https://github.com/Replikanti/mie/actions/runs/43618885841>: <https://github.com/Replikanti/mie/issues/184#issuecomment-6881819905> |
| 5 | the #192 host run: <https://github.com/Replikanti/mie/issues/192#issuecomment-6765872868> |
| 8 | the #193 host run: <https://github.com/Replikanti/mie/issues/193#issuecomment-6784917255> |
| 9 | the #195 host run: <https://github.com/Replikanti/mie/issues/195#issuecomment-6862439634> |
| 10 | the #191 host run: <https://github.com/Replikanti/mie/issues/191#issuecomment-6720124934> |

- The copy-ledger estimate now comes from measured records (#190, #191;
  Numbers table), and D1, D6, D7, D10 and D11 use it.
- D4 gained *What a cold root must provide*, each entry checked against
  the code of #187–#195.
- D11 *What mie can check* is corrected: `st_dev` identifies a filesystem,
  not a disk, and D4 refusal 5 says filesystem where it said disk.
- Known open gap: #219 (Consequences).
- The warm-up cost with a live segment on cold stays with #106
  (Consequences).

