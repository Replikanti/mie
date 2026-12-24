# [ADR-062](../062-raw-data-retention-and-storage-tiers.md), part 4: D7, continued: The copy ledger is rebuilt from manifests when it is lost; Seeds

- **The copy ledger is rebuilt from manifests when it is lost** (operator,
  STOP 1 approval). The rebuild is an explicit `mie` step that the
  operator runs, never automatic:
  1. **Start** from the longest copy of the copy ledger on a cold root
     whose hash chain verifies (D11 keeps k copies). It lacks at most the
     records since the last replication pass, plus any cold outage (O,
     D10). If no copy verifies, the rebuild starts empty and steps 2–6
     still run: the root listing and the step 4 cross-check against the
     journals and the import ledger are then the only protection against
     leaving a file out, and the rebuild says so in its output.
  2. **Every configured root must present its marker** (D11), otherwise
     the rebuild stops. Why: the rebuild and the hot restore that runs
     it (D11) are the only steps that list cold roots, and the marker is
     what tells an unmounted root from an empty one.
  3. **List every manifest in the layout of every root** (the `.quarantine/`
     directory is outside the layout and skipped here; step 5a reads it)
     and verify each data file against it (`manifest::verify`). Each
     verified copy becomes a copy record, with the manifest text verbatim.
     A file that the starting copy already lists must carry a
     byte-identical manifest text, and the same path with differing
     manifests on two roots is `Integrity` (D5). On a live path the
     rebuild stops on either; on an archive path it is a hold (step 5a,
     D11), because the archive must never stop it (D11 hot restore,
     step 5).
  4. **Cross-check against independent records of every seal:** the
     starting ledger copy, every capture journal's `sealed` records
     and `recovery` `rolled_forward` paths (live files), and every
     import ledger entry's `file` lines (archive files, with their
     SHA-256). For each archive file only its **current entry**
     counts: the entry of the highest generation at or above the
     highest supersede generation over hot and the copy targets (D11
     *As implemented (#210)*, G4); files listed only by a
     superseded entry are expected in quarantine (step 5a), never
     lost. The journals and the import ledger, entries and supersede
     records alike, are k-copied too (D11). A path any of them names
     that no root holds enters the rebuilt ledger as **lost**, with
     what that record knows of it; it is never left out. Why: a
     listing of roots alone cannot tell a missing file from one that
     never existed, and these records were written at seal time. A
     `select` covering a lost file then fails with `Integrity`, as in
     D11's lost-file rule.
  5. **Every partition with verified cold copies and no directory on hot
     is recorded as removed from hot.** Why: an append to it must recall
     it first (D6), and D6 must not try to remove it again. On a lost hot this
     runs inside the hot restore (D11) after the hot-window partitions are
     back on hot, so it never marks those as removed.
  5a. **Archive holds and quarantine are re-derived, never copied from a
     ledger.** The rebuild reads each root's `.quarantine/` directory and
     records every file in it as quarantined under the supersede record
     that names it (as implemented, Q1 to Q6 below, #211). It then runs the hot restore's archive checks (D11,
     step 5) against the import ledger as resolved in step 4: parts that
     no current entry lists, conflicting entry copies with no matching
     one, and archive paths with differing manifests become holds again;
     a supersede record with no newer entry for its file makes every
     selection covering its quarantined paths fail, as before the rebuild.
     Why: the durable sources of that state are the import ledger
     (entries and supersede records, immutable, replicated) and the
     quarantine directories (moved within each root, never deleted), while
     hold records in the copy ledger exist only in the copy that may be
     lost. Re-deriving gives the same holds and the same selections
     whether the rebuild starts from a full copy, a stale one or empty.
     Rejected, taking holds from the starting ledger copy: an empty or
     stale start would turn held parts into ordinary files, and a
     superseded entry would turn quarantined parts into lost files that
     fail every selection of the day for good.
  6. **The rebuilt ledger** is written under a temp name, fsynced and
     renamed into place. The rebuild prints the starting copy's length,
     the records it added and every lost file. The next replication pass
     copies it, and hot removal resumes only after the next full
     verification pass.
- **As implemented (#193): `mie store rebuild --config <ingest config>
  [--archive-config <path>] [--record-lost] [--replace-hot-ledger]`.** The
  ledger grammar does not change (header `mie-copy-ledger 1`, no new
  kind). The rules, numbered as in the #193 plan (the tests cite them):
  - **B0 Refusals and locks.** Refused with nothing written: an empty
    `cold_roots`, a hot without its marker, an archive configuration of
    another store; a configured root, copy target or read-only root,
    without its marker or with an unreadable one (step 2: the marker is
    what tells an unmounted root from an empty one), a cold marker with
    hot's id, one id on two roots, hot and the copy targets not on
    pairwise distinct devices. Then, each without waiting and held for the
    whole run, in this order: the copy-ledger hold (*The whole-run hold*),
    the pass lock (no pass extends a ledger copy or appends mid-run), the
    verify lock (no verification reads a snapshot the install replaces,
    which the removal gate below relies on) and the archive source's
    writer lock (no import writes parts, entries or `PENDING` mid-run).
    The live source's lock is not taken: `mie ingest` keeps capturing,
    its degraded writer opens only hot-window dates, and its remover and
    replicator need the ledger or the pass lock. Hot's own ledger: absent,
    or unreadable as `Integrity` or `Corrupt` (the degraded start's
    "missing or unreadable"), proceeds; readable is refused unless
    `--replace-hot-ledger` is given (operator, #193 STOP 1 decision 2: a
    mistyped command must not drop findings and `verify` records); an I/O
    error is refused. Archive paths on any root or in the start copy with
    no archive configuration are refused: without the import ledger
    neither the step 4 cross-check nor step 5a can run. A hot
    import-ledger directory that does not exist, links followed (a link to
    an unmounted disk is missing), is refused too, while an
    archive part exists on any root or in the start copy or a copy target
    holds import entries: an unmounted or misconfigured directory reads as
    empty, the same trap the root markers exist for, and every archive
    part only hot holds would become a permanent `unlisted` hold (review of
    #209, finding 2). An existing directory that is empty (an unmounted
    mount point) or another store's import ledger is not detected here: the
    directory carries no binding to the store (no marker or store id), the
    configuration check compares `raw_root` and `cold_roots` only, and an
    import ledger that is genuinely gone must stay recoverable. B7 covers
    both: a new `unlisted` hold, the only reason derived from an absence,
    is written only with `--record-unlisted`. A complete binding needs a
    marker in the import ledger, a format change outside this step.
  - **B1 Read order**, nothing written: every copy target's ledger copy;
    hot's journal up to the length J read now (bytes after J, and a line
    cut at J, are not parsed); every import entry on hot and on the
    targets, and hot's `PENDING`; hot's layout (manifests, `date=`
    directories); each cold root's layout in configuration order, with
    every copy's data checked against that root's own manifest (size
    before SHA-256, streamed). The journal and the entries come before
    the listings because a part is sealed before its `sealed` line and an
    archive part before the entry that lists it, so a "no root holds it"
    verdict never comes from a listing that ran ahead of the record. An
    I/O error on a listing, a manifest, the journal, an entry or a ledger
    copy stops the rebuild, since a skipped directory would turn its files
    into lost candidates; unreadable data is a damaged copy, never an
    absence.
  - **B2 Start (step 1).** The longest verified prefix among the copy
    targets' ledger copies, the incomplete trailing record dropped;
    configuration order breaks a tie; every rejected copy is named. Hot's
    own ledger is never a candidate.
  - **B3, B4, B5 (step 3).** A root *holds* a path when its layout has
    the path's manifest. The path's texts are the distinct texts that
    parse and describe its own location, from every root and the start's
    `manifest` records; a text that does not do both is a damaged copy,
    never a second text. Two texts on a live path stop the rebuild with
    nothing written; on an archive path they are a `manifest-conflict`
    hold. A copy is verified when it sits on a copy target, carries the
    path's one text and its data matches. `manifest` is appended when the
    start lacks one, `copy` per verified copy the start does not record;
    a `copy` record the start holds is never repeated, so an open finding
    stays open until the repair re-verifies the copy. A held conflict gets
    the one text whose SHA-256 its current entry lists. A copy that does
    not verify gets no record and a `FAIL:` line naming `mie store
    verify`, then `mie store repair`: findings are the verification's.
  - **B6 Lost (step 4).** The sources are every path a start record
    names, hot's journal (`sealed` `files[].path`, `recovery`
    `rolled_forward[]`; complete non-JSON lines are counted, not parsed)
    and the file lines of the current entries. A name that passes the
    layout's grammar and that no root holds (no data file and no manifest
    on hot or any cold root) is a candidate, with origin `ledger` (the
    start has its manifest) > `import` > `journal` > `recovery`; the
    output names every source. It is written as `lost` only with
    `--record-lost` (operator, #193 STOP 1 decision 1, as for the
    repair): without it nothing is written, the ledger stays missing and
    every selection keeps failing on it, never shorter. A name outside
    the grammar (look-alike characters, a trailing blank, `..`, an
    absolute path) is reported and never recorded. A path the start
    records lost that a root holds again stays lost. The lines of an
    entry held as `entry-conflict` are no source. A recorded path is held
    when hot holds it, a cold root holds its manifest or its data file, or
    a root without the manifest holds a *verified crash copy*: a pending
    manifest (`.part-N.manifest.tmp`, `M~`) byte-equal to the start's
    `manifest` text whose data (the data file, else `.part-N.parquet.tmp`,
    `D~`) verifies against it (#195 rule 4′). Nothing else holds it: not a
    `D~` alone, even one that verifies, not an `M~` with other bytes, a
    torn or unreadable `M~`, an `M~` whose data fails, or evidence. Such a
    path is a `ledger`-origin candidate as before #195, and its line names
    every form, all left in place. Why: held-ness only decides whether a
    good copy exists; the numbering counts every recorded path by its
    record anyway (D6). A lone `D~` cannot be served (the restore's
    copy-back needs a text form on the root, and the tiered `read` reads
    only the data file), and counting any crash form as held turned a
    lost candidate into a clean install (review 3 of #218, finding 2). A
    path the start records lost is a `FAIL:` ("a root holds it again")
    only when hot holds it or a cold root holds a parseable manifest of
    it; any other form is the report line `<path>: recorded lost; <forms>
    left in place`. Why: the repair's lost-file rule and the restore leave
    such debris in place on purpose and no mie command removes it, so
    counting it as held again failed every later rebuild (review 2 of
    #218, finding 3b).
  - **B6a Cold-only paths (#195, both modes).** A path is *cold-only*
    when no start record other than `finding` and `lost` names it, hot
    holds neither its manifest nor its data, and a cold root holds a form
    of it or a part name below a root's `.mie/damaged/<dir>/` names it.
    The forms are those a D5 copy leaves when it crashes after any step
    (`WriteData` leaves `D~`; `WriteManifest`, `Verify` and `MarkReadOnly`
    leave `D~`+`M~`; `PublishData` leaves `D`+`M~`; a power loss can undo a
    rename the directory fsync does not yet cover, leaving `M`+`D~`), plus
    `move_aside` and outside damage. Read-only roots hold whatever they
    held as copy targets, so the rule covers them as well. For a cold-only
    path:
    1. *Text.* B3/B4 decide over the roots' manifests as before; two
       manifest texts on a live path still stop. Without a manifest text,
       the parseable `M~` texts of the roots without the manifest decide,
       only those whose data (`D`, else `D~`) verifies against them (rule
       1′): one distinct text wins; with several, an archive path takes
       the one its current entry lists (B4's tie rule), otherwise there is
       none. Why 1′: the D5 copy writes `M~` before its `Verify` step and
       renames `M` only after it, so an `M` is a seal while an `M~` becomes
       one only through verified data; an `M~` whose data fails is a lost
       candidate under 3, not a record (review 3 of #218).
       `M~` never enters B3's conflict check: crash forms never outrank
       each other. An archive path whose one text comes from `M~` goes
       through B7 as one with a manifest, so a missing entry still gives
       its `unlisted` hold.
    2. *With a text* the path gets its `manifest` record, on a copy target
       or a read-only root, its data verified or not; `copy` stays B4's,
       for a verified `D`+`M` on a copy target only. A pending form with
       the text and data that does not verify is a damaged copy (`FAIL:`).
    3. *Without a text* the path is a lost candidate (B6's flag; in the
       restore, D11's H5 d), origin `verify` unless a higher source names
       it, its line naming every form. A data file or data temp file alone
       gets no text derived from its bytes: the manifest is the seal's own
       statement, and the journal's `sealed` line has no SHA-256 to check
       against, so a re-derived manifest would vouch for the bytes with
       themselves. Evidence below `.mie/damaged/` names a path but never
       holds it: it failed verification, yet the repair's re-copy may have
       crashed while its good source was the lost hot.
    6. *Outcomes re-derive* (#195 amendment 2). A later run that finds the
       path recorded by an earlier install derives the same lost
       candidates and the same paths in `FAIL:` lines. So the rebuild's
       `FAIL:` "only a pending manifest holds it" covers every ordinary
       path hot lacks that no cold root holds as a data file and that a
       verified crash copy holds (a selection covering it fails until a
       sealed copy exists), whoever recorded it; and a pending form with
       another text than a path's decided text is a damaged copy for
       every path hot lacks, not only cold-only ones.

    A pending manifest that cannot be read counts as one that does not
    parse (a lost candidate under 3 when nothing else gives a text, never
    holding under 4′) and never stops the rebuild; before #195 the rebuild
    did not read it.

    Why: the restore (D11 H5) first counted only sealed cold copies and
    a data file without its manifest. Its re-review found that verified
    temp copies were not counted, so the path was reused and the next
    pass deleted them; that a verifiable crash state (`D`+`M~`) became
    `lost`; and that the rebuild still counted cold debris as held after
    a restore, although hot no longer held the part (review 2 of #218,
    findings 1 to 3). B6a depends on the roots, not on the targets' ledger
    copies, so a rebuild at any time after a restore derives what the
    restore derived for every path, whether or not a pass has replicated
    the restore's records: a path copied back is on hot and hot counts it;
    a path recorded from a cold text gets the same record; a path recorded
    lost from debris is found again before the pass (the rebuild stops
    without `--record-lost`) and is the start's `lost` record after it.
    Every branch needs hot to lack the path, so the derivation of every
    path an intact hot holds is unchanged. Rejected: rolling the forms
    forward in place on the cold roots, as ADR-030 recovery does on hot
    (mie never writes a read-only root, and the next pass completes the
    copy targets from hot anyway); the restore extending the targets'
    ledger copies before its marker (it helps only until a rebuild picks
    an older copy, and it adds a second writer of `ledger-copy` records
    outside the pass). Weak spots: a lone `D`, `D~`, or `D` with a torn
    `M~` ends `lost` behind the flag although the data was probably
    verified before its rename; reaching it needs a crash between two
    syscalls, then the hot loss before the next pass, and the bytes stay
    in place for a future ADR. In the rebuild, a path known only from a
    pending manifest (an adoption whose copies crashed, then hot's ledger
    replaced) is recorded but unreadable until the adoption runs again.
  - **B7 Archive holds (step 5a)** are one pure function shared with the
    hot restore's step 5, which passes no `PENDING`: entry resolution as
    in that step, `unlisted` for an archive part no current entry lists
    except the parts of `PENDING`'s stream dated in the importer's orphan
    window `[first day − 1, last day + 1]` of its period (one function of
    the importer, so the two never disagree), and one reason per path,
    `manifest-conflict` > `entry-conflict` > `unlisted`. A new `unlisted`
    hold is written only with `--record-unlisted` (operator, re-review of
    #209, the principle of #193 STOP 1 decision 1: an irreversible record
    derived from an absence needs an explicit flag). Without it every
    candidate is a `FAIL:` line and nothing is installed. On every run
    that derives a new one, the flagged run included, the output names the
    import ledger's directory, how many entries it holds and how many
    entries the copy targets hold that hot lacks, so an empty or unmounted
    directory shows before the flag is passed and again in the run that
    writes the holds (re-review 2 of #209). The conflict
    reasons come from positive evidence (two texts, two entry copies) and
    are always written. A `PENDING` that
    cannot be read or parsed exempts nothing. "New" means no open hold:
    a start hold already cleared (`hold`, then `hold-cleared`) that the
    sources derive again gets a new `hold`.
  - **B7′ Leftover start holds** (#210, replacing #193's "stays held
    until #194"). A start hold that the sources no longer derive is
    cleared with `hold-cleared <path> readmit` only on positive evidence:
    the path's archive file has a current entry listing it with the
    SHA-256 of its one manifest text, and the start reason is `unlisted`,
    or `entry-conflict` with that entry of generation ≥ 1 (written by a
    resolve, which re-admits an `entry-conflict` part only on such an
    entry, RA5). Every other start hold stays held and is named: a
    `manifest-conflict`, or an `entry-conflict` whose generation-0 copies
    merely agree now. Why: step 5a promises the same holds from a full,
    a stale and an empty start, and a stale copy that ends between the
    rebuild's `hold` records and the resolve's `hold-cleared` records
    would otherwise keep the parts held while the other two starts do
    not. Why positive evidence only: clearing because a conflicting copy
    is absent (an emptied or unmounted import-ledger directory on a
    target) would admit parts on an absence, the class #193 STOP 1 put
    behind an explicit flag; the import ledger is immutable and
    replicated, and every clear is printed.
  - **B8 Removed (step 5).** A partition with a verified copy on a cold
    root and no `date=` directory on hot (a removal's hidden leftover is
    none) is recorded `removed` unless the start already says so. One
    dated on or after the first hot date is recorded too and named as hot
    damage: D6 never removes it, and a running `mie ingest` should be
    restarted so its writer numbers parts from the union. A partition the
    start records removed whose directory is still on hot is left for D6
    to finish.
  - **B9 Install (step 6).** Records per path in path order (`manifest`,
    then `copy` per target in configuration order), then `lost`,
    `removed`, `hold` and `hold-cleared` (B7′), each in path order, all with the run's one
    `at_ms`: equal inputs give byte-identical ledgers. Every root's marker
    is re-read first (a mount lost during the listing reads as absent
    files, and `lost` cannot be undone). Then hot's ledger, if any, is
    hard-linked into `.mie/damaged/<at_ms>/copy-ledger` (never a moment
    without a ledger on hot; an existing evidence name stops the
    rebuild), the gate `.mie/rebuilt` is written, and the new ledger goes
    to a temp name, is fsynced, checked to parse whole and renamed into
    place. Last, every copy target's ledger copy that is no byte prefix of
    the new ledger is moved aside into its own
    `.mie/damaged/<at_ms>/copy-ledger`; the next pass copies the rebuilt
    ledger from byte 0. That is how the rebuild decides #192 R6: two valid
    chains are no open question once the rebuilt ledger supersedes both.
    A crash before the gate leaves only the link; after it, the old or no
    ledger next to the gate, which only makes removal wait; a re-run
    completes it.
  - **B10 Removal waits for a verification** (step 6). The gate is
    `mie-rebuilt 1\nprefix <L>\n`, L the rebuilt ledger's length in
    bytes; D6 rule (g). Why a file and not a record kind (operator, #193
    STOP 1 decision 3): a kind is a format change, a header v2 under every
    existing ledger.
  - **B11 Output.** The start, every rejected copy, the journal bytes read
    and the non-JSON lines counted, the records derived per kind, every
    lost file with its sources, every hold, and on every run that derives
    a new `unlisted` hold, flagged or not, the import ledger's directory,
    its entry count and the target entries hot lacks; then the gate, every
    ledger copy moved aside, then `wrote …` or `nothing written`. The lines
    before the install state what the rebuilt ledger holds, never that it
    was written (a run can still install nothing): only the lines after
    the install, ending with `wrote …`, report writes (re-review 2 of
    #209); `PASS` and exit 0 only
    with the ledger written and no `FAIL:` line (a start hold B7′ clears
    is a report line, not a `FAIL:`; no lost file, hold,
    damaged copy, hot-window removal, leftover start hold or differing
    entry copy), as `mie store repair` does.
  - **Cost.** The rebuild reads every copy on every root once, as one
    verification pass does (D11, P's lower bound); replication, hot
    removal and imports pause meanwhile.
  - **Invariance limits of an empty start.** It cannot see what only the
    lost ledger held: a `lost` path a root holds again, a text in the lost
    ledger only, findings and `verify` records. Selections can differ from
    a full start only there; the first contradicts the lost-file rule's
    premise, the others are double faults, and the output names each.
- **As implemented (#211): step 5a's quarantine part.** Numbered as in
  the #211 plan (the tests cite them):
  - **Q1 Read** (B1, with the layouts): every root's `.quarantine/`, hot
    and each cold root. An id directory whose name fails
    `validate_segment` (a look-alike hyphen, a trailing blank, a
    zero-width character) is a `FAIL:` line and counts for nothing. Per
    id, each part's manifest text, or its data alone; the data is never
    read, since quarantined bytes are evidence. An I/O error, or a
    `.quarantine` that is no directory, stops the rebuild with nothing
    written: a skipped directory would turn its parts into lost files.
  - **Q2 The set Q**: every `moved` path of every supersede record with a
    quarantine, the union over hot and the targets (hot's copy when it
    parses, else the first target copy that parses), plus every part
    found in a root's `.quarantine/<id>/`. A moved path outside the
    layout's grammar, or no archive part, is a `FAIL:` line and never
    recorded; a record that does not parse (a non-ASCII byte, say) names
    nothing. A path takes its record's id; a part found only in a
    quarantine directory takes that directory's id and gets a `FAIL:`
    line.
  - **Q3** Every Q path skips B4 to B8 and B7′: no `copy` record, no
    damage line, no lost candidate, no hold, no `removed` partition. Why:
    a quarantined path is no file of the layout any more; taking it
    through B6 would record it lost and fail every selection of its day
    for good, which is the trap step 5a's *Rejected* names.
  - **Q4 Records per Q path**: `manifest` when the start lacks a text
    (the text rule below); `hold-cleared <path> replace` when the start
    holds it open, a parsed record names it and it is *complete* (no
    layout of hot or of a copy target holds it; a read-only root never
    counts, D11 *As amended (#216)*); `quarantined <path> <id>` unless
    the start has it pending under that id; `replaced <path>
    <segment>/<E_g>` when it is complete, a record S_n names it, an entry
    of the lowest generation g ≥ n exists in the union and the start has
    no `replaced` for it.
  - **Q5 `FAIL:` lines**, none of them derived from an absence, so the
    ledger is still installed: an incomplete path ("the replace of F
    stopped between renames; `mie store resolve --file F` completes it",
    naming the holders that are hot or a copy target, and an open start
    hold stays open); a path no root's quarantine or layout holds ("its
    bytes are gone; nothing in mie deletes them"); a quarantined part no
    record names; a complete path whose data file no root's
    `.quarantine/<id>/`, a read-only root's included, holds while a
    read-only root's layout does (D11 *As amended (#216)*, the h = 0 rule
    of review of #221 and its re-review), naming
    those roots and the remedy, with Q4's records unchanged so the rebuild
    still derives what I3 wrote. A read-only root whose layout holds a Q
    path gets an info line besides, never a `FAIL:` line of its own, and a
    path such a layout holds is not gone (#216). Q5 reads only the
    listings the rebuild already has: a cold copy whose manifest is there
    and whose data was checked and is missing holds no data file, and any
    other copy, an unchecked one included, counts as holding it, so the
    rule fails closed.
  - **Q6 Install order** (B9): after B7′'s records come `manifest`,
    `hold-cleared … replace`, `quarantined` and `replaced`, each group in
    path order and all with the run's `at_ms`; `records derived` counts
    `quarantined` and `replaced`, and the report has one line per
    quarantine id. Q2 to Q5 are one pure function shared with the hot
    restore (#195).
  - **The text rule** (shared with the replace's W2): the one distinct
    text over the roots' layouts and quarantine copies; with several, the
    one whose SHA-256 the superseded entry lists, as B5 picks for a held
    conflict; otherwise none, and the path then covers its whole
    stream-day in `select`, failing more selections, never fewer.
    **Invariance limit:** a start that holds a text keeps it, so a path
    whose quarantined copies carry two texts and whose superseded entry
    lists neither gets a `manifest` record from a full start and none
    from an empty one. Both fail every covering selection; the empty
    start fails more of them (the whole stream-day).
- **Seeds.** The capture start's seed scan (`ingest.rs` `seeds`, window
  `[now − 7 d, now + 1 d)`) calls `select` only and takes
  `max_event_time` from the manifests; it never reads a data file. With a
  readable ledger it uses the union `select`, which lists hot and the
  ledger and never a cold root, so it never touches cold. In the degraded
  start (ledger lost, hot intact) it uses hot's listing alone, which is
  complete for the window because hot holds every date of it (D8). The
  warm-up, replay, equivalence, experiments and research read data files
  through the union. A cold-tier outage at a start therefore gives an
  `Integrity` error in the warm-up, which fails into a cold run (ADR-052
  D8) and never stops the capture.
  - **The fallback rule** (operator, #188 STOP 1 decision 1): in a tiered
    store, any `Integrity` or `Corrupt` error of the union `select` (a
    missing or damaged ledger, a lost file or a D5 conflict inside the
    seed window) makes the seed scan use hot's listing alone; an `Io`
    error still stops the start. `run_start` records which listing gave
    the seeds: `"seed_listing": "union"` or `"hot"`, and with `"hot"`
    `"seed_listing_error"`, the union's error. A single-root store's
    `run_start` carries neither key. Why every such error and not only a
    missing ledger: D8 keeps every date from today − 7 on hot, so on an
    intact hot the hot listing gives the same seeds, and for a lost live
    file the earlier seed only widens the resume's `Disconnected` gap over
    data that is gone; refusing the start instead would lose raw data on
    every `mie ingest` start until the rebuild. The cost is that such a
    start does not stop on the problem: the journal keys record it, and
    the warm-up, replay and equivalence fail on the same store.

