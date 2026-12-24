# [ADR-062](../062-raw-data-retention-and-storage-tiers.md), part 2: D6. Hot removal: the unit and when a partition may leave hot

### D6. Hot removal: the unit and when a partition may leave hot

- **The unit is one whole `(source, instrument, stream, date)` partition.**
  A part number is "highest existing + 1" within its partition
  (`writer.rs`, `open_part`), and recovery works per partition
  (`recovery.rs`). A partition split across tiers could reuse a part
  number.
- **Part numbers come from the union.** The writer's next part number is the
  highest part that hot *or* the copy ledger (including its lost, held and
  quarantined entries, D7) knows for the partition, plus one. Why: today
  `open_part` counts only the local partition, so a hot that lost a
  partition (a hot failure, an incomplete restore, D11) would number a new
  part `part-00000` and seal a second file under a path that cold already
  holds, which breaks D5. With the union a path is never reused, whatever
  hot holds.
- **Eligibility.** A partition may leave hot when
  - its date is older than the hot window (D8),
  - it holds no `.tmp` file,
  - the copy ledger records k verified copies (D11) of every sealed file
    in it, and
  - the copy-ledger records of those copies lie in the prefix of the copy
    ledger that k verified ledger copies hold (D11). Why: the surviving
    ledger copies alone then list every removed partition after a hot
    loss, and the rebuild's root listing (D7) is a cross-check, not the
    only source. The cost is that removal waits for the next replication
    pass, at most one seal interval.

  Removal therefore never takes a file below k copies.
- **The source lock.** The remover removes a source's partitions only
  while it holds that source's writer lock (`flock`, ADR-030; the archive
  has its own, ADR-034 D5). The live source's lock is held by `mie ingest`,
  in which the remover runs; for the archive source it tries the lock and
  skips the source for that pass when an import holds it. Why: the
  "no `.tmp` file" check and the rename are otherwise a check-then-act race
  with a writer in another process, which could open a part in the
  partition between the two and lose it with the directory.
- **The removal.** Holding the lock and the copy-ledger lock (D7), the
  remover appends the removal record and fsyncs the ledger. Only then is
  the partition directory renamed atomically to a hidden name outside the
  layout (recovery and `select` read only `date=` entries) and deleted.
  The record-before-rename order is what makes the union `select` exact
  (D7).
- **The writer never appends to a partition that is not on hot.** An
  append to a stream-date that the copy ledger records as removed from hot
  (a late archive file, a catch-up after an importer outage longer than
  the hot window, the 23:55 `metrics` row of a day whose own file arrives
  late, ADR-034 D3) first **recalls** the partition, holding the source
  lock: every sealed file of the partition is copied from a cold copy back
  to hot by the D5 protocol and verified, then a "returned to hot" record
  is appended to the copy ledger. The partition is then an ordinary hot
  partition, the append takes the next part number (union rule above), the
  replicator copies the new part, and D6 removes the partition again once
  it is eligible.
  - Why a recall and not a refusal: a refusal turns every late archive
    file into a permanent hole, which only a new ADR could fill (the
    lost-file rule, D11), although the file was never lost. Rejected,
    gating removal of archive partitions on an import window: a catch-up
    after an outage has no bound, so the window only makes the case rarer.
  - Why the recall may be automatic while repair is explicit (D11): it
    copies verified sealed bytes to a new location and creates no new
    identity, so it cannot spread a shared fault the way a rewrite of bad
    copies could.
  - A late import changes the dataset version of every window that covers
    its day, as any late import does today (ADR-034). Whether such an
    import is wanted for a day inside the chain's archive segment is
    ADR-052's question; this ADR only keeps it possible.
  - Presence on a cold root is not the signal for "removed", because under
    D11 today's partition is on cold too.
  - Without a readable copy ledger (missing, or failing its hash chain
    before the last record) on an intact hot (the degraded start, D7) the
    writer opens only dates inside the hot window, and the importer
    refuses to start. On an intact hot
    D6 never removed those, and the union rule is not needed because hot
    still holds every part of them.
- **As implemented (#191).** The rules above, in the writer of a tiered
  store (`RawWriter`, `mie-adapter-parquet`), the remover (`removal.rs`)
  and `mie ingest`:
  - **Union numbering from a snapshot.** The writer reads the copy ledger
    once when it opens and folds it for its source: the partitions whose
    latest `removed` / `returned` record is `removed`, and per partition
    the highest part number any record names (the `manifest` texts and
    the `copy`, `lost`, `hold`, `hold-cleared`, `quarantined` and
    `replaced` paths). It keeps that snapshot current with its own seals,
    recalls and removals, and a new part takes the larger of hot's next
    number and that highest part plus one. Why the snapshot is enough:
    every writer of `removed` / `returned` records for a source holds that
    source's writer lock (the adoption, the remover, the recall), so none
    runs beside the open writer but through it, and the replicator only
    records parts hot already holds, so it never raises a partition's
    highest part above hot's. The cost: every writer open on a tiered
    store parses the ledger and checks its chain once, about 0.61 GB after
    one year (the Numbers table), once per `mie ingest` start and per
    import, never per part.
  - **The recall.** Before it opens a part in a partition the snapshot
    records as removed, the writer reads the ledger fresh (a recall is
    rare, so a full read is acceptable there) and, when the partition is
    still recorded removed, copies back every recorded path of it with an
    ordinary verdict (`select`'s rules, D7), one function
    (`replica::copy_back`) that the hot restore's step 3 reuses. A held
    path refuses the recall (`mie store resolve`), and so does a path with
    two manifest texts or without its manifest; lost, replaced and
    replacement-pending paths are not copied, since no root holds them in
    the layout, but the numbering still counts them. Each path comes from
    the first cold root in read order that holds a verified copy: a root
    without the copy is skipped as in `read`; a root whose manifest text
    differs from the ledger's is `Integrity` (two versions of one path,
    D5), and no other root is tried; a copy that fails its manifest, or
    that cannot be read, is reported as damaged (the import's output, the
    `recall` journal line) and the next root is tried (operator, #191
    STOP 1 decision 1). Why the fallback: a late import must never stop
    on a fault that a good copy already covers, and the hot restore does
    the same with the same function. The cost: the damage found by a
    recall is not recorded in the ledger; the verification (`mie store
    verify`, #192) checks every copy and finds it again. Only then is
    `returned` appended. Any failure appends nothing and poisons the writer: the partition stays
    recorded removed, the next recall resumes it (files already on hot
    are `AlreadyPresent`), or the remover finishes its removal again.
  - **The degraded writer.** Without a readable copy ledger (missing, or
    failing its chain before the last record) the writer opens only dates
    on or after the first hot date taken when it opened, and refuses an
    earlier one with `Integrity` before anything is created. Why the date
    at open is enough: D6 removes only dates before the window at the
    time of removal, and the window only moves forward, so no date at or
    after the open-time first date was ever removed.
  - **Eligibility is planned by the replication pass and re-checked in
    the seal path** (operator, #191 STOP 1 confirmation 2). The pass of
    `mie ingest` ends with a fresh ledger read, one walk of hot and a pure
    plan over both (rules (a) to (f): the window; not recorded removed;
    every configured copy target presented its marker in the pass; no
    lost, held, conflicting or replacement-pending path in the partition's
    file set, which is hot's sealed files plus every path the ledger
    records there, replaced paths excluded; a `manifest` record whose text
    hot's manifest equals, and a `copy` record per target id with no
    `finding` about that copy after it, for every file in it; and those
    records inside P, the smallest latest `ledger-copy` prefix of those
    ids). A hot manifest that differs from the ledger's is a D5 conflict:
    the partition stays on hot and the pass names it as a failure, since
    removal is the one irreversible step and `select` already fails on the
    path (review of #202, finding 2). A `finding` voids that root's copy
    until a later `copy` record, the same rule the re-check applies to
    findings after the plan (finding 3). The
    seal path re-checks it under the source lock and the ledger lock,
    cheaply: the ledger's tail since the plan (verified onwards from the
    plan's last chain hash, so a replaced ledger drops the plan) names
    neither the partition nor its files except in `manifest`, `copy` and
    `ledger-copy` records, the date is still before the window, and the
    directory holds no seal debris, no file the plan did not see and no
    manifest that differs from the ledger's. Why:
    the pass already folds the whole ledger every 300 s on its own thread,
    while a second full read on the capture thread would mean parsing
    about 0.61 GB per seal pass after a year, where a multi-second stall
    costs irreplaceable live data. Both locks are taken without waiting: a
    held ledger lock skips the pass until the next seal pass.
  - **k counts the ids of the copy targets that presented their marker in
    the planning pass** (operator, #191 STOP 1 confirmation 3), and the pass
    plans only when every one of them was written to the end, its ledger
    copy included: a ledger copy refused as needing the repair holds no
    verified prefix, so its older `ledger-copy` record must not count for
    P (review of #202, finding 1). Why: a target replaced under a new id
    would otherwise still count with the old id's records. The cost: nothing is removed while a target is
    unmounted, and hot grows for the length of the outage, which D10's O
    term sizes.
  - **The hidden name** of a removed partition is `.removed-date=YYYY-MM-DD`
    in its stream directory, so the rename stays on one filesystem and is
    atomic, and recovery, `select` and the replica walks, which read only
    `date=` entries, never see it. A crash after the record leaves the
    partition recorded removed with its directory on hot, or a hidden
    leftover; the next pass finishes both without a second record, and a
    partition with a `returned` record after the plan is left alone.
  - **The archive source's lock is tried only when the plan names an
    archive partition or leftover**, about once per imported day, and
    held for hot-only work that lasts milliseconds. An import that starts
    inside that hold is refused with `Locked`, naming the holder, and a
    re-run succeeds.
  - A single-root store never reads the ledger.
- **As implemented (#192): a damaged ledger copy holds no verified
  prefix.**
  - **L1.** The plan reads one copy state, folded once from its ledger
    read (`verification.rs`), which `mie store verify` and `mie store
    repair` read too. For each target, a `finding <root> … copy-ledger`
    after its latest `ledger-copy` record voids that record until a later
    one, so with it there is no P and no candidate; the re-check treats a
    copy-ledger finding in the tail since the plan as naming every
    candidate. Why: rule (f) requires the records to lie in the prefix
    that k *verified* ledger copies hold, and a copy that a verification
    found damaged holds no verified prefix, while the plan before #192
    read every `ledger-copy` record whatever followed it. L1 only ever
    removes candidates.
  - **L2.** The replication pass never extends a ledger copy with an open
    copy-ledger finding, and never appends its `ledger-copy` record; it
    names the target as needing `mie store repair` and is not complete
    for rule (c) to (f), so `mie ingest` plans no removal. Only the
    targets that the repair's closing pass names as rebuilt are exempt.
    Why: the next pass's `ledger-copy` record would otherwise end L1's
    void with no repair at all, over a copy whose damage may lie before
    its tail, where the pass never looks. The verification takes no pass
    lock (V10), so a finding can land after the pass read the ledger. The
    pass therefore re-reads the records after its read, from its offset
    and chain (as the remover's re-check does), before it extends a copy,
    and appends the `ledger-copy` record with the same check under the
    same hold of the ledger lock (`CopyLedger::append_unless`); a finding
    on the target there holds the copy like one in the fold (review of
    #203, finding 1). Why under the lock: a finding appended between an
    unlocked check and the record would still be closed by it. AW11 pins
    the other order, a pass inside the verification's window.
- **As implemented (#193): rule (g), removal waits after a rebuild.**
  After `mie store rebuild` the plan reads the ledger first and the gate
  `.mie/rebuilt` second (D7 *Formats and layout*). With the gate holding
  L, it plans no candidate unless L ≤ the read's verified length and
  every target id has a `verify` record whose prefix is at least L; the
  `replication` journal line names why in `removal_waiting`. A gate that
  cannot be read or parsed gives no plan and a problem. Why prefix ≥ L is
  exact: a `verify` record's prefix is hot's verified length when that
  verification read its snapshot; every `verify` record inside the start
  copy lies below its own offset, so below L, and the verify lock keeps a
  verification from running across the install, so only one that read
  the rebuilt ledger qualifies. Why the gate is written before the
  ledger's rename: a read that sees the rebuilt ledger always finds its
  gate, and a gate without its ledger only delays removal. A plan made
  before the install is dropped by the remover: under its locks it reads
  the gate again and carries out a plan only when the plan was made under
  that same gate, since the rebuilt ledger keeps the start copy's bytes,
  so the plan's prefix and chain can still match (review of #209, finding
  1). A plan made under a gate L already found a verification covering L,
  and a later rebuild of the same length cannot keep that plan's prefix,
  which lies past L. A gate that cannot be read or parsed removes nothing
  and is reported. With L = 1 000: prefix 999 waits, 1 000 and 1 001
  plan, one of two targets verified still waits. Incomplete removals and
  leftovers are not affected: their records are already written.
- **A partition that disappears while it is read** is never read as
  empty; D7 states the rule.

