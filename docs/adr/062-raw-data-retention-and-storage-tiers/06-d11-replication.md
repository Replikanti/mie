# [ADR-062](../062-raw-data-retention-and-storage-tiers.md), part 6: D11. Copies of live-only data and their verification

### D11. Copies of live-only data and their verification

- **Scope:** every sealed live file (all seven streams, since no live
  stream has a replacement, D1 and D2), the D9 stores, the capture
  journal, the import ledger and the copy ledger. The archive follows k_A.
- **k ≥ 2 on independent devices** (operator, STOP 1). k counts copies
  on the copy targets; the hot copy never counts, so a file removed from
  hot still has k copies and the D10 per-device sizing holds. Why 2: one
  device failure destroys a single copy. Nothing can re-create a live file
  (D1, D2), and every run and dataset version that contains it would
  become unreplayable. With two copies, a file that has been replicated
  survives any single device failure, hot's included. What a hot failure
  still loses is the single-copy exposure below (the parts sealed since
  the last replication pass, the open parts, and the journal and ledger
  tails since then), and the capture is down until the hot restore below
  ends. Each further
  copy adds a full copy of the live growth (D10: +274 to +411 GB per
  year). "Independent" means a separate disk and, for network storage, a
  separate server, because two copies on one disk or one NAS fail
  together (operator).
- **k_A = 2.** k is the number of copy targets, and every copy target
  receives every file, archive parts included (#189), so k_A = k; at the
  operator's k = 2 that is the k_A = 2 decided here. The operator's k
  covers live-only data. The archive can be
  downloaded again, but not as the same bytes once the writer changed
  (D1), so a lost archive file changes the chain's prefix dataset and the
  versions accepted ADRs cite, the same harm as a lost live file for the
  chain. It is also cheap: A + a × 365 is about 67 GB in year 1 against
  274–411 GB of live growth. Rejected, k_A = 1 with re-download as the
  repair: the re-download would need a new ADR under the lost-file rule
  below, and every warm run since the loss would read `DIVERGED (warm
  prefix)`.
- **What mie can check.** Mie cannot see the devices behind a mount, for
  the same reason that it does not monitor liveness, so independence is a
  provisioning duty. Mie refuses a configuration in which two copy
  targets, or a copy target and hot, report the same device id
  (`st_dev`). `st_dev` identifies a mounted filesystem, not a physical
  disk: the check catches two roots on one filesystem, including a copy
  target left on hot's filesystem by an unmounted mount point (`mie store
  init-root`, D4 refusal 5), but not two filesystems on one disk (two
  partitions, logical volumes or subvolumes report distinct ids) and not
  two exports of one NAS.
- **Replication.** After each seal pass (300 s, ADR-032 D10), the
  replicator copies every sealed file with fewer than k copies to the copy
  targets by the D5 protocol and records each verified copy in the copy
  ledger. Within a pass it copies the data files first, then the
  import-ledger entries, then the tails of the copy ledger and the journal.
  Why the order: a `sealed` line on a cold journal copy then always names
  a file that is already on cold, so a hot loss drops whole files together
  with their journal lines, and the lost tail never leaves a cold journal
  naming a missing file. To keep that true when a file fails on a target,
  **a target's journal copy advances only up to the first journal line
  that names a live file with no copy record for that target, never
  through that line**, where the live files are those of the pass's hot
  listing and those of the ledger's `manifest` and `copy` records; every
  line before it is still appended, and the pass names the stop as a
  failure (operator, #199 review). Why bounded at that line and not the
  whole tail: one unreadable live part on hot (a bad sector, a part
  failing its manifest) would otherwise keep every later journal line at
  a single copy on every target, with no limit. Why the ledger's paths
  too (#199 review carry-over, #191): once D6 removes partitions, a
  target added after a removal never gets the removed files from hot,
  because the pass copies from hot only, and a hold keyed on hot's
  listing alone would let their `sealed` lines through to that target.
  The cost: that target's journal copy stops at the first removed file's
  line until `mie store repair` fills the target, and every pass names
  the stop and fails. `lost` paths are not counted, since no copy of them
  can ever reach a target (the repair records them only with
  `--record-lost`, the rebuild #193 at its step 4). Archive parts are never
  checked: only the capture writes `sealed` lines. The cost is that the
  lines from that line on stay at one copy until the missing file
  reaches the target (the single-copy exposure below). A line names a
  file by token, not by a substring scan per path: for each occurrence of
  `source=` in the line, the longest run of layout-path bytes
  (`[A-Za-z0-9._=/-]`) from there, and every prefix of it that ends with
  `.parquet`, is looked up among the files. It finds the lines the
  substring rule finds for every path the layout can write, since a data
  path consists of those bytes and starts with `source=`. Why: with the
  ledger's paths a new target's set holds every recorded live file (about
  670 000 after a year, 1 835 a day, M1-9), and a scan per path would
  take minutes per pass; the token match is O(line length · log n).
- **Scheduling in `mie ingest`** (#191). On a tiered store a
  `mie-replicate` thread runs one pass when the capture starts (it
  resumes what the previous run left) and one after each seal pass, woken
  by a trigger channel with one pending slot, so a pass that outlasts a
  seal interval leaves one wake-up behind, never a queue. The pass gets
  the device probe of the build (*What mie can check*) and `[history]
  archive_config`; without it `mie ingest` replicates no archive parts,
  as the standalone pass does not. The seal path never does cold I/O: a
  hung or unmounted cold root blocks the thread only, never the capture.
  The remover (D6) runs in the seal path, through the writer that holds
  the live source's lock, before it wakes the thread, with the plan the
  previous pass left. Without a readable ledger the pass refuses and
  gives no plan, so both stop (D7). The journal gets one `replication`
  line per pass (counts, the first problem, the planned candidates),
  `removal` and `recall` lines when something happened, and a
  `copy_ledger_truncated` line per truncation; `read_runs` and the
  capture report ignore all four. On shutdown the capture is joined, the
  writer closed and `run_end` written and synced as before; only then is
  the final pass woken and waited for, at most one seal interval, its
  `replication` line landing after `run_end`. A pass still running then
  is abandoned with a line on stderr, and the process exit ends it.
  Why `run_end` first: a hung mount must not delay the capture's own
  record, or a service manager's stop timeout could kill the process
  before it and the run would replay as crashed (ADR-039 D2). Why
  abandoning is safe: every pass step is crash-safe (a crashed copy is a
  crashed seal, a torn tail a shorter prefix, #189), and the next start's
  first pass resumes it. A failure
  to read hot (one part, its manifest, an entry, the journal) is about
  that source and is named; the other files and targets go on, so one bad
  sector on hot cannot stop the replication of everything else. It writes
  only into a root whose marker it finds. Why: an unmounted mount point is
  a writable empty directory on the hot disk, and a copy written there
  would share hot's device and disappear under the mount when the mount
  returns. **The marker is re-read before every write to a target** (a
  sealed file, an entry, the ledger tail, the journal tail) **and before
  every record about it** (`copy`, `ledger-copy`); a target whose marker
  is gone or carries another id stops for the rest of the pass (operator,
  #199 review). The cost is a few small reads per copied file. Residual:
  a mount lost between a re-read and the write that follows it still
  receives that one write on the parent's filesystem, and a mount lost and
  restored between two re-reads is not seen at all. The device check
  (`st_dev`, *What mie can check*) runs once at the start of the pass, not
  per write: probing the device before each write would leave the same
  window open. Both residual cases are found by the verification (#192),
  which compares every copy with its manifest and every recorded copy with
  the root that should hold it. Sealed files and import-ledger
  entries, which are immutable files (ADR-034 D4), are copied once by the
  D5 protocol.
- **Archive parts wait for their import entry.** An archive part is
  replicated only once the `.import` entry that lists it exists on hot,
  and per archive file the pass copies its parts, then its entry: an entry
  goes to a copy target only once every part it lists has a copy record
  for that target, and an archive part only once a current entry on hot (#210 G4) lists it
  with its manifest's SHA-256 (another SHA-256 is `Integrity`, and the
  part is not copied). Whether an entry is already on a target is read
  from one listing of the target's entry directory, never by re-reading
  the entries (#189). Why: re-reading every entry would read the whole
  import ledger (2.25 MB at M1-15, and growing) from every target on every
  pass, 288 times a day; the byte comparison of existing entries is the
  verification's job. The
  importer's `PENDING` marker (ADR-034 D4) is not replicated. Why: an
  import that seals several parts of one file (a large `trades` or
  `aggTrades` day, ADR-034 D5's row and byte limits) writes its entry only
  at the end. Parts that reach cold before their entry, followed by a hot
  loss, are parts that no entry lists; the hot restore must hold them
  and halt the importer (step 5). Holding parts until their entry
  exists limits that to the one file whose parts and entry a loss
  separates within a single pass. A replicated `PENDING` does not help:
  the marker is rewritten for every file and removed at the end, so a cold
  copy can be stale or already name the next file. The cost is that a
  file's parts stay at one copy for the duration of that file's import,
  inside the single-copy exposure below.
- **The journal and the copy ledger** are append-only. Each pass appends
  to each copy the bytes the copy lacks, `[len(copy), len(hot))`, and
  fsyncs it, after checking that the copy's last complete record equals
  hot's record at that offset. A crash mid-append leaves a shorter byte
  prefix of hot, which the next pass extends. Why not a whole-file copy
  per pass: after one year the journal alone is 1.9–5.5 GB (M1-11 × 365),
  and copying it every 300 s would write that 288 times a day to every
  target.
  - **The copy-ledger copy ends at hot's verified prefix B** (#189): the
    end of hot's last complete record whose chain verifies, by the
    single-trailing-record rule, so a torn trailing record is never
    copied. B, its SHA-256 and the copied bytes all come from one read of
    hot's ledger. A `ledger-copy <root> <B> <sha256>` record then asserts
    that the copy is B bytes long, that hot's `[0, B)` had that SHA-256,
    and that the appended bytes and the copy's last record were read back
    and match hot's. The comparison of the whole copy with hot's prefix
    belongs to the verification. Why not read the whole copy back on every
    pass: the copy ledger grows about 1.65 MB per day (Numbers table),
    0.61 GB after a year, and reading it back on 288 passes a day for two
    targets would read about 350 GB a day from cold in year 1, growing
    linearly.
  - **The up-to-date rule.** A copy gets no tail and no record when every
    hot record from its length up to B is a `ledger-copy` record and the
    latest `ledger-copy` record for that target has prefix length = the
    copy's length; its last record is still compared with hot's. Why: each
    pass ends with `ledger-copy` records that the copies cannot hold yet.
    Copying them would add new ones on every pass, and a pass over
    unchanged state would never be idle. A crash between a tail append and
    its record leaves no matching record, so the next pass writes it.
- **The copy ledger is covered by the same rule as data** (operator, STOP
  1 approval). Why: it is the only listing of the partitions removed from
  hot (D7), so losing every copy of it would hide those partitions from
  every selection, a loss of reachability as harmful as losing the files
  themselves, and nothing downloads it again. It is replicated with k
  copies on the copy targets and verified every pass of the verification
  below. If it is lost anyway, the D7 rebuild restores it from the
  surviving copies, the manifests on every root, the journals and the
  import ledger.
- **Single-copy exposure.** A newly sealed file has one copy for the open
  part's lifetime, plus the time until the next replication pass, plus any
  cold outage (O, D10). The open part holds at most 300 s of records per
  stream, the ADR-032 D10 crash bound. Why the seal cadence is the
  earliest point: a part can be copied only once it is sealed ("sealed iff
  the manifest exists", ADR-030). The same bound applies to the journal's
  and the copy ledger's tail. An archive part also waits for the end of
  its file's import (*Archive parts wait for their import entry*). Hot
  removal never runs below k (D6).
