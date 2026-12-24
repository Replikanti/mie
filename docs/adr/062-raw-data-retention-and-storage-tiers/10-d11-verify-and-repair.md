# [ADR-062](../062-raw-data-retention-and-storage-tiers.md), part 10: D11, continued: Periodic verification; P, the verification period; On a finding; As implemented (#192): `mie store verify` and `mie store repair`

- **Periodic verification** is a follow-up `mie` command; scheduling it is
  host-ops. It covers every sealed file in the hot listing and the copy
  ledger, on every root that holds or should hold it, and checks for each
  copy:
  - the copy exists;
  - its size and SHA-256 equal the manifest (`manifest::verify`);
  - the root's manifest text is byte-identical to the one in the copy
    ledger;
  - the file has at least k good copies on distinct copy targets (files
    sealed within the last replication pass excepted).

  For the journal and the copy ledger it checks that each copy is a byte
  prefix of the hot file (the SHA-256 of the copy equals the SHA-256 of
  hot's first `len(copy)` bytes), and that the copy ledger's hash chain
  verifies on hot and on every copy. The files grow between passes, so any
  other difference is damage, and the chain shows which copy holds it.
  Import-ledger entries are compared byte for byte. Each pass appends its
  result to the copy ledger, so the time of each copy's last good
  verification is known.
- **P, the verification period.** Every copy's last good verification
  must be younger than P. P is an operator input at provisioning, within
  these bounds:
  - Lower bound: the bytes on the largest copy device (D10) divided by the
    measured read throughput of the slowest root. Below it, a pass cannot
    finish. It grows with t.
  - Above any value, a silently damaged copy stays unnoticed longer. With
    k = 2 that is a window with one good copy, in which a second failure
    loses the file.
  - The ADR has no device failure data to derive one value from, so it
    states the bounds, not a number.
- **On a finding** (a missing copy, a size or SHA-256 mismatch, a
  differing manifest, fewer than k good copies, a broken prefix or hash
  chain, a verification older than P): the command exits non-zero and
  names the file, the root and the finding, so the host's scheduler
  alerts. A bad copy is never read, because `read` raises `Integrity` on
  it (D5).
  - An explicit repair step replaces a missing or bad copy from a good one
    by the D5 protocol. The restored bytes are the sealed bytes, so D5
    holds. A marked copy target without a `copy` record for a recorded
    file counts as a missing copy, even when no verification found it: a
    target added or replaced after the file left hot (D10 *Bootstrap*,
    the class it names) is filled this way, from another target.
  - Repair is explicit, not automatic: several bad copies at once point at
    a shared cause (a failing controller, a wrong mount), and automatic
    rewrites would spread into it.
  - **The lost-file rule.** If no good copy is left, the file is lost. It
    stays in the copy ledger and in every dataset version, every read of
    it is `Integrity`, and nothing re-creates it or downloads it again
    under the same path. Recovering from that needs a new ADR, because any
    substitute changes dataset versions that accepted ADRs cite.
- **As implemented (#192): `mie store verify` and `mie store repair`.**
  The ledger grammar does not change: no new record kind and no header
  bump. Rejected, a `cleared` record kind: it is a format change (header
  v2) for what a fresh `copy` or `ledger-copy` record already says under
  the remover's rule (D6). Rejected, a repair that re-verifies the whole
  store itself: that is a second full read of every target per repair, P's
  lower bound paid twice; the repair works from what the verification
  recorded and re-checks only those copies.
  - **The verification** (`mie store verify --period-hours <P>`) reads the
    roots and appends to hot's ledger only; it takes `.mie/verify.lock`
    (D7), never the pass lock, so it runs beside the replicator of `mie
    ingest` (AW11).
    - **V1 Refusals,** before any cold read: P missing (a usage error) or
      not a whole number of at least 1 hour, or overflowing as
      milliseconds (0 would make every copy stale at once); an empty
      `cold_roots`; a hot without its marker; an archive configuration of
      another store; the verification lock held; hot's ledger missing or
      failing its chain before its last record, naming the record and its
      byte (the hot half of "the chain verifies on hot and on every
      copy"); a marker with hot's id or one id on two roots; two roots on
      one device.
    - **V2 Read order:** hot's sealed listing, then hot's ledger once (the
      snapshot S, verified prefix Vₛ), then hot's import entries. For every
      tail check the copy is read before hot. Why: a copy is always a
      prefix of a hot file that only grows (ledger copies stop at hot's
      verified prefix, and the journal is append-only), so a pass that
      extends both between the two reads can never produce a false
      `prefix`.
    - **V3 Hot, report only:** each sealed file on hot against the ledger's
      `manifest` record and its data against it, and every ordinary
      recorded path hot lacks although its partition is not recorded
      removed. Nothing is recorded: records name copy targets only, and
      the hot copy never counts.
    - **V4 Per copy target** that presents its marker, in configuration
      order, one walk with `at_ms` = now at its start, the marker re-read
      before every record. Data: every path with an ordinary or held
      verdict and a `copy` record for the target in S, one finding per
      copy in the precedence `missing`, `manifest`, `size`, `sha256`, the
      data always checked against the ledger's text; a self-consistent
      other file (data matching its own differing manifest) is `manifest`
      with D5's wording, two sealed files under one path. k: an ordinary
      path without a `copy` record for the target is `copies`, except an
      archive part no current hot entry lists yet and a file on hot whose
      data mtime lies within G before now. Entries: each current hot entry
      whose parts all have `copy` records for the target older than G,
      and each supersede record whose mtime on hot lies outside G before
      now (#210 C4), byte for byte (`missing entry:<e>`, `entry`); a
      superseded entry is not checked. Copy ledger: absent while S holds a
      `ledger-copy` record for the target is `missing`; then `chain`,
      naming the record and its byte; then `prefix` for complete records
      that run past hot's verified prefix or differ from hot's by one
      byte; then `prefix` for an unterminated tail after the last complete
      record that differs from hot's bytes or runs past hot's verified
      prefix. Why the tail separately: a crash during the tail append on a
      filesystem that exposes the new size before the data (XFS, ext4
      with `data=writeback`) leaves NULs there; the tail is no record, so
      R6 can cut it off, while differing complete records are two valid
      chains (review of #203, finding 3). Journal:
      absent while the target has a `copy` record is `missing`; otherwise
      the bytes are compared in bounded chunks, and a difference is
      `prefix` naming the first differing byte. Why bytes instead of the
      SHA-256 of `len(copy)` bytes: the comparison is equivalent and
      locates the damage, which the repair needs. Each recorded finding is
      appended as soon as it is found, then `verify <at_ms> <root> <Vₛ>
      <count>`. Why at once: the remover counts a damaged copy until its
      finding exists, and a walk takes up to P's lower bound. An I/O error
      other than an absent file stops the target: its findings stay, it
      gets no `verify` record, and a `FAIL` line names it.
    - **V5 Unverified targets** (no marker, or stopped) are named, and
      their copies whose last good verification is older than now − P are
      `stale` (the count, the oldest time, the first path). The last good
      verification of a copy is the later of its latest `copy` record and
      the latest pass over its root that covered that record and recorded
      no finding about the file. A target without its marker has no id,
      so the ids S records copies on that no marked target carries stand
      in for it.
    - **V6 Read-only roots** that present a marker: the copies they hold
      are checked as data, reported only.
    - **V7 Not recorded: `copies`, `stale`, and findings on hot or on
      read-only roots.** Why: they are re-derived from S on every run (an
      absent `copy` record, an old `verify` record), so a record adds no
      information, and their count scales with the store. A copy target
      added after one year lacks about 670 000 `copy` records (1 835 data
      files a day, M1-9); at about 185 bytes per `finding` record that is
      about 124 MB per run, about 75 days of ledger growth at 1.65 MB a day
      (Numbers table), which every later fold would read for good.
      Recorded findings are exactly those about a copy the ledger
      records, which is what the remover voids. The codes stay in grammar
      v1.
    - **V8 G = 2 × `capture.seal_interval_secs`,** 600 s at the default
      300 s (ADR-032 D10). Why: a pass runs after every seal pass, and a
      pass running while a part seals leaves one wake-up behind
      (*Scheduling in `mie ingest`*), so a healthy replicator copies a
      part within two intervals. A shorter G reports parts the next pass
      copies anyway; a longer one leaves a stalled replicator unreported
      longer, which is the single-copy exposure above. A future mtime is
      never exempt, so a clock step can add a report but never hide one.
    - **V9 Output:** one summary line per root, then the `FAIL` lines: hot;
      each root in configuration order (data in path order, then entries,
      the copy ledger, the journal); then `stale`; then one line per file
      with fewer than k good copies. That last check runs only when every
      copy target was verified in this run; otherwise the `not verified`
      and `stale` lines stand in for it. Why: an unmounted target would
      otherwise give one line per file of the whole store. `PASS` and exit
      0 only without any `FAIL` line.
    - **V10 Concurrency:** the verification records only about copies S
      records, and the verification lock excludes the repair, the only
      writer of a second `copy` record for such a copy, so a finding can
      never void a copy made after S. The replicator only adds copies S
      does not record.
  - **The repair** (`mie store repair [--record-lost]`) works the list the
    ledger records plus the copies a configured target lacks without a
    record (the comment of 2026-11-07 on #192), and re-checks each item
    first.
    - **R0** The refusals of V1 without P; then the verification lock and
      the pass lock, both without waiting, for the whole run. A copy
      target without its marker is named and never written. The cost of
      the pass lock: replication pauses while the repair runs. For the
      refill of a target added after a year that means copying about
      347–488 GB (D10, the year-1 copy device), while new parts stay at
      one copy and removal waits, as during a cold outage, which D10's O
      term sizes. Rejected, per-file locking: it races the replicator on
      the same target. The adoption makes the same trade (D10).
    - **R1** A data copy with an open finding (a finding after its latest
      `copy` record, the remover's rule): good now, only a fresh `copy`
      record; a self-consistent other file, refused and never moved (D5);
      otherwise a good source (R3), the bad copy moved aside (R5), the D5
      copy, its published text checked against the ledger's, the marker
      re-read, a fresh `copy` record. Why the record: it ends the
      finding's void, so a repaired partition becomes removable again (the
      comment of 2026-11-08 on #192).
    - **R2** A file that left hot with a recorded copy on a configured
      target and none on another is copied there and recorded: the class
      of D10's bootstrap, computed by the adoption's own predicate, so the
      two never disagree.
    - **R3** Sources, in order: hot, then every cold root in configuration
      order, read-only roots included, never the destination. A source
      counts only when its manifest text equals the ledger's byte for byte
      and its data verifies; a source whose own manifest differs is never
      written. A root whose copy cannot be read (an I/O error, EIO from a
      failing disk, say) is no source, and the report names it with its
      error, also when a later root serves; R9 never calls a path lost past
      it (review of #203, finding 2).
    - **R4** A bad hot copy, or a recorded path hot lacks although its
      partition is not recorded removed, is replaced from the first good
      cold copy (`replica::copy_back`) after R5, under the source's writer
      lock taken without waiting; a held lock leaves it unrepaired and
      named. Under that lock the ledger is read again, and a path whose
      partition is now recorded removed is skipped and named. Why: the hot
      removal records `removed` and deletes under the same lock but
      without the pass lock, so a partition the run's first ledger read
      still saw on hot can leave it before R4 lists hot, and R4 would
      re-create files on hot in a removed partition (review of #203,
      finding 4). Hot copies get no record.
    - **R5** The move-aside, into `<root>/.mie/damaged/<run at_ms>/<relative
      path>`: the data first, then its manifest and the seal temp names,
      each an atomic rename on the root's filesystem, the directories
      fsynced. Why not delete: several bad copies point at a shared cause,
      and the bytes are its evidence; the rename costs no I/O. Why not
      overwrite: D5 never overwrites a copy that fails, and a crash in an
      overwrite leaves neither version. Why the data first: `read` skips a
      root without the data, so a concurrent reader falls through to a
      good copy, and a crash after the first rename leaves a manifest
      without data, which the verification reports as `missing`, ADR-030
      recovery refuses on hot, and the next repair completes.
    - **R6** A ledger copy with an open copy-ledger finding whose chain
      fails at or before the first byte f where it differs from hot is
      moved aside and rebuilt as hot's verified bytes up to f (a temp
      name, fsync, read-back, rename, directory fsync); the closing pass
      extends it. A copy whose complete records all equal hot's within
      hot's verified prefix, with only an unterminated tail that differs
      or runs past it (V4), is moved aside and rebuilt the same way up to
      the end of its last complete record. A copy whose complete records
      verify but differ from hot's, or run past hot's verified prefix, is
      refused: both chains are valid,
      so one holds records the other lacks (a damaged last record on hot
      that an append truncated as torn, D7, say), and overwriting it could
      destroy the last copy of a record. `mie store rebuild
      --replace-hot-ledger` decides (#193, D7 *As implemented* B9): the
      rebuilt ledger supersedes both chains, the old hot ledger is linked
      into `.mie/damaged/` and the copy is moved aside.
    - **R7** A journal copy with an open journal finding is repaired only
      when another target's copy is longer than the first differing byte d
      and equals hot over `[0, d]`, so two of three agree; it is rebuilt
      up to the start of the line holding d. Otherwise it is refused: the
      journal has no chain, so one copy against hot cannot be attributed.
      When every copy agrees against hot, hot's journal is named as the
      suspect. The repair never rewrites hot, and `mie store restore` is
      for a lost hot only (#195 STOP 1 decision 2): damage to hot's own
      journal on an intact hot is #217. Why not the restore: a file that
      survived on hot is a candidate and is never overwritten blindly, and
      preferring the copies over hot's live journal is the guess step 5
      rejects.
    - **R8** An entry copy with an open entry finding is replaced from hot
      only when hot's entry lists every file with the SHA-256 of the
      ledger's `manifest` record (else hot's manifest); otherwise it is an
      entry conflict for the hold resolution (`mie store resolve`). An
      absent copy is left to the closing pass. A supersede record's copy is
      replaced from hot when hot's record parses and passes G3; a finding
      on a superseded entry is one line, not a problem (#210 C5).
    - **R9 The lost-file rule as implemented** (operator, #192 STOP 1
      decision 1). A path with no good source is reported lost only when
      every root the ledger records a copy of it on presents its marker
      again at that moment (not only at the start of the run: an
      unmounted target is an empty mount point, where every copy checks as
      missing) and every root tried as a source was read without error
      (R3). Otherwise it is "not repairable in this run", naming the
      roots, and nothing is recorded (review of #203, finding 2). A lost
      path: nothing is re-created and nothing is written to any root. Only
      `--record-lost`, passed after a run without it reported the path,
      appends `lost <at_ms> <path> verify <sha256>`. Why: a `lost` record
      is irreversible (every selection covering the path fails for good,
      and undoing it needs a new ADR), and a shared-cause read fault must
      not become a permanent loss on its own; without any record, a new
      target's journal copy would stay at the lost file's `sealed` line
      until the rebuild. A recorded copy on a root that is absent or no
      longer configured makes the path "not repairable in this run",
      never lost.
    - **R10** The closing pass runs under the held pass lock, with the
      targets R6 rebuilt exempt from L2 (D6), so the fresh `copy` records
      land inside the prefix k ledger copies hold (rule f) and a refilled
      target's journal copy moves past the refilled files. The repair
      passes only when every item was repaired or re-verified, nothing was
      refused or lost, and the closing pass passed.

