# [ADR-062](../062-raw-data-retention-and-storage-tiers.md), part 8: D11, continued: Held archive parts and their resolution

  **Held archive parts and their resolution.** A held part stays where
  it is, with its bytes, path and manifest; the copy ledger records the
  hold. Every selection that covers it fails with `Integrity` (D7), the
  union part numbering counts it (D6), and the importer refuses to run
  until every hold is resolved. The live capture is not affected: its
  seed scan selects live streams only, and a warm-up whose archive segment
  covers a held part fails into a cold run (ADR-052 D8). The resolution is
  an explicit `mie` step per archive file, run by the operator, which
  names the file; the step proposes it from the parts' stream and ordering
  times by the catalog's period rules (ADR-034 D3: the `metrics` 23:55 row
  belongs to the previous day's file, `fundingRate` files are monthly), and
  a wrong choice only fails the check below. Two modes:
  - **Re-admit**, tried first. The step downloads the file and checks
    that the held parts equal its rows by ADR-034 D4's prefix rule (here
    all rows). If they do, it writes the missing entry, or a superseding
    entry when a conflicting one exists, listing the held parts, and
    clears the hold. Bytes, paths and dataset versions stay as they were,
    so the runs that cited the parts before the loss still reproduce. Why
    first: it is the only outcome that keeps those runs EQUIVALENT.
  - **Replace**, when the rows differ (the upstream file was republished) or
    the operator decides so; it runs only with an explicit `--replace`
    (as implemented, #211). The held parts and every other part of the
    entry they supersede that a root holds (the whole superseded
    generation, #211 RQ2) move, on every root, by a rename within the
    root to `.quarantine/<id>/<relative path>`;
    nothing in mie ever deletes them, and the rebuild and every listing
    of the layout skip `.quarantine/` (D7, rebuild step 3). The step
    first writes a supersede record: an immutable import-ledger file
    naming the archive file, the superseded entry's SHA-256 when an
    entry exists, the quarantine id and the paths moved, replicated like
    the entries (it never edits the old entry), then records the moved
    paths quarantined, and only then renames, cold roots first and hot
    last (#211 RQ6). The next import then
    reads the file as not imported (a superseded entry counts as absent,
    which is what keeps it from reporting "the ledger lists …; not
    re-imported", `import.rs`), imports it fresh and writes new parts
    with new numbers. Until that new entry exists, every selection
    covering the quarantined paths fails with `Integrity`, so no
    selection is shorter in between. The supersede record and the
    quarantine directories are what a rebuild re-derives this state from
    (D7, step 5a). The cost, stated in the step's output before anything
    is written: every dataset version that covered the moved parts
    changes, and warm runs that cited them read `DIVERGED (warm prefix)`
    for good (#211 RQ5 lists every moved path and every journaled warm
    run whose prefix covers one).
  - Why the importer halts instead of resolving on its own: replace
    changes recorded dataset versions, and a hold can be the trace of a
    changed upstream file (ADR-034 D4's `changed` conflict), which ADR-034
    never resolves automatically. Rejected, quarantining held parts at the
    restore and skipping them in `select`: the parts belong to a completed
    import, so every selection covering them would be shorter with no
    error until a re-import, an ADR-052 hole meanwhile, and the runs that
    cited them would diverge even when the upstream file never changed.
    Rejected, quarantining every copy of a path whose copies differ: it
    throws away the good copy of a completed import. Rejected, editing the
    old import entry: entries are immutable (ADR-034 D4), and the
    superseded one is the record of what was imported.
  - **As implemented (#193).** The importer (`mie archive-import`, its dry
    run included) refuses while any hold is open, right after its
    copy-ledger refusal and folded from that same ledger read, so it
    costs no I/O: the message names the count, the first held path in
    path order, its reason and the resolution `mie store resolve` (#210).
    The checks of step 5 are one pure function shared by the rebuild
    (D7 step 5a) and the hot restore, which passes no `PENDING`; a part
    that qualifies for several reasons gets one, `manifest-conflict` >
    `entry-conflict` > `unlisted`. The rebuild writes a new `unlisted`
    hold only with `--record-unlisted` (D7 *As implemented* B7).

  - **As implemented (#210): re-admit, supersede records and `mie store
    resolve`.** The replace path, quarantine renames, the `.quarantine/`
    part of rebuild step 5a and AW12 followed in #211 (*As implemented
    (#211)* below and in D7); the hot restore is #195,
    and it must take the archive source's writer lock too (RA1). The
    rules, as numbered in the #210 plan (the tests cite them):
    - **G1 Names.** In `<import ledger>/<raw stream>/`, with F the archive
      file name: `F.import` is the entry of generation 0 (every existing
      entry keeps its name and bytes), `F.<n>.import` the entry of
      generation n, `F.<n>.supersede.import` the supersede record of
      generation n; n is a canonical decimal from 1 to 4 294 967 295. Any
      other name ending in `.import` and not starting with `.` is
      malformed, an error that names it, never skipped. Why `.import`
      everywhere: the `entry:<segment>/<name>.import` subject and the
      `replaced` record accept these names unchanged, so the copy-ledger
      grammar stays `mie-copy-ledger 1`. Rejected, a `.supersede`
      extension: a closed-grammar change, header v2 under every ledger.
    - **G2 The supersede record**: `mie-archive-supersede 1`, then
      `archive`, `stream`, `period`, one `entry <segment>/<name> <sha256>`
      per distinct (entry, SHA-256) of the superseded generation over hot
      and every copy target (sorted, unique, each an entry of the same F;
      none when F had no entry), and `quarantine -`, or `quarantine <id>`
      with one or more sorted `moved <path>` lines (T8b's form). The
      parser accepts only what the renderer writes (printable ASCII, keys
      in order). It is written like an entry: temp file, fsync, rename,
      directory fsync, read-only, never replaced.
    - **G3 Binding.** From generation 1 on, an entry and every record
      must name their own archive file and directory; generation-0
      entries keep the rules of ADR-034, so nothing written before #210
      gets a new refusal.
    - **G4 The current entry** of F: with m the highest supersede
      generation (0 without one), the entry of the highest generation g ≥
      m; without one F reads as not imported. Supersession goes by
      generation, never by the `entry` lines, which are the evidence of
      the superseded bytes, so a variant the record never saw (a target
      unmounted at resolve time) is superseded too.
    - **G5** The importer's ledger directory reads and lists current
      entries, writes an entry at generation m and a record only above
      every generation, each once.
    - **C1–C7** A superseded entry counts as absent for the importer
      (fresh import, entry at generation m), `mie archive-verify`,
      replication (supersede records copied like entries without a part
      gate; superseded entries never copied and authorizing no part; an
      archive file with a malformed, unreadable or unbound file fails
      closed), the verification, the repair, the adoption (a source
      holding a record or a generation ≥ 1 is refused: only resolve writes
      them, on a tiered store) and the rebuild (step 4 above; B7′).
    - **RA0–RA2** `mie store resolve --config <ingest config>
      [--archive-config <path>] [--file <archive path>]`. Refused with
      nothing written: an empty `cold_roots`, a hot without its marker, no
      or another store's archive configuration, a missing copy ledger, a
      copy target without a readable marker, one id on two roots, two
      roots on one device. Then one lock: the archive source's writer
      lock, without waiting, created when absent (one function shared with
      the writer's open path). It excludes the importer, the rebuild and a
      second resolve; created, so two resolves can never both see "no
      lock". The copy-ledger lock is taken per append only, because `mie
      ingest`'s remover appends from the seal path and a whole-run hold
      would stall the capture for a download.
    - **RA3 Proposals.** A held part is proposed the file of its stream
      and ordering times: `metrics` the day of t − 300 000 ms, `fundingRate`
      the month, every other stream the day of t; a part whose first and
      last times map to two files gets none. `--file` must equal one
      catalog archive path exactly.
    - **RA4 Attribution.** parts(F) are the open holds proposing F.
      Refused: none; a `manifest-conflict` hold (operator, #210 STOP 1
      decision 1: re-admit never chooses between two sealed files under
      one path; with the wrong copy on hot every `select` would keep
      failing with D5 after the clearing; the replace resolves it, #211
      RQ2); a part without a manifest;
      hot's text differing from the ledger's; a `PENDING` naming F.
    - **RA5 The plan**, over F's files on hot and the targets: (a) none,
      write `F.import`; (b) a supersede generation m above every entry, an
      interrupted re-admit: write E_m (a record with a quarantine id is a
      pending replace, which the resume completes, #211 RQ7); (c) the
      latest entry, in one variant, lists
      every held part with its manifest's rows and SHA-256 and every other
      path it lists is ordinary: write nothing but the clearing; (d)
      otherwise write S_n naming every variant of the latest entry, then
      E_n, n = 1 + the highest generation. A part held as `entry-conflict`
      takes (d) instead of (a), with S_1 naming no entry, and instead of
      (c) when the latest entry is of generation 0. Why (review of #212,
      finding 1): B7′ clears an `entry-conflict` start hold only on an
      entry of generation ≥ 1, because generation-0 copies that merely
      agree now (after `mie store repair` R8 replaced one) are no evidence;
      a re-admit that wrote nothing, or wrote E_0, would leave a stale
      start holding the parts while a full and an empty start do not.
      Rejected, letting B7′ accept generation 0 for `entry-conflict`: that
      is the absence-shaped evidence B7′ refuses on purpose. Read and
      bound (G1–G3) must be every supersede record, every file of F on
      hot, and every copy of the entry the case decides on: the latest
      entry in (c) and (d), and in (b) the copies of the generation below
      m whose bytes S_m names. Every other entry copy on a copy target is
      superseded by name (G4), decides neither the case, the record, the
      entry written nor the parts cleared, and is reached by no
      verification and no repair (C4, C5); one that does not read is named
      and blocks nothing, as is a malformed name on a copy target only,
      which no reader counts. Why hot's files of every generation (re-review
      of #212, finding 3): the importer and the replication read them all
      and fail F closed on one that does not read, so a re-admit past it
      would clear the holds while F stays unimportable and its new files
      never replicate. The repair never rewrites hot, and `mie store
      restore` is for a lost hot only (#195 STOP 1 decision 2): damage to
      hot's own file on an intact hot is #217. Why (review of #212,
      finding 2): refusing on them named `mie store verify` and `mie store
      repair` as the remedy, and neither touches them, so the hold could
      only be cleared by hand. A malformed name or an unreadable file on
      hot (the importer and the replication fail F closed on both), a file
      on the targets only,
      an unreadable copy of a deciding entry and differing record copies
      are still refused, naming `mie store verify` and `mie store repair`.
      No orphan is left behind: a path a superseded variant lists that is
      not held for F must be on no root and unrecorded, otherwise the run
      is refused; an unheld path no root holds is named.
    - **RA6 The row check** downloads F with the importer's fetch policy
      (the zip is removed in every outcome), validates it with the
      importer's own per-row function, and compares positionally per UTC
      day: the held parts dated d, in path order and record order, equal
      the file's rows of day d in file order, every row counted both ways.
      Parts are read through the tiered store, each copy verified against
      its manifest. A match yields the entry the importer would write for
      the same parts, byte for byte.
    - **RA7 Writes**, in order: S_n, the entry, one `hold-cleared <path>
      readmit` per part with one `at_ms`. Why: the fold takes
      `hold-cleared readmit` as proof and lists the part at once, so the
      entry listing it must exist first, as D7 orders `replaced` after the
      re-import's entry; S_n precedes E_n as in the replace, so one resume
      rule serves both. After S_n a re-run takes (b), after the entry (c);
      in every state a `select` covering a still-held part fails, never
      shorter.
    - **RA8** A difference names the first differing row, writes nothing
      and keeps the hold; since #211 it also prints the replace's cost
      (RQ5) and names the `--replace` command.

  - **As implemented (#211): the replace, its resume and the importer's
    side.** The ledger grammar does not change (`quarantined`, `replaced`
    and `hold-cleared … replace` exist in `mie-copy-ledger 1`, and the
    supersede record already parses the replace's form, G2). The rules,
    as numbered in the #211 plan (the tests cite them):
    - **RQ0 Usage.** `mie store resolve --config <ingest config>
      [--archive-config <path>] [--file <archive path>] [--replace]`;
      `--replace` without `--file` is a usage error before anything is
      read. The replace makes no network request. Why a flag and no
      automatic replace on a difference (operator, #211 STOP 1 decision
      1): the replace changes recorded dataset versions irreversibly, and
      #193 and #209 put every irreversible record behind an explicit
      flag; the difference run prints the cost and the command instead.
    - **RQ1 Refusals**, nothing written: everything RA1 refuses; a
      configured cold root, copy target or read-only, without a readable
      marker (the text rule, the cost and RQ2's sole-holder check read
      every root's layout, and an unmounted root reads as empty; *As
      amended (#216)*); a `<root>/.quarantine`
      that exists and is no directory, a symlink included, on any root
      (a link could take the renames off the root's filesystem); the pass
      lock `replicate.lock` held. It is taken after the writer lock,
      without waiting, for the whole run. Why: a pass that planned a copy
      of a moved part before S_n existed could put that part back into a
      target's layout after its rename. The replace downloads nothing,
      so the pause it causes is short.
    - **RQ2 The moved set M** of a new replace is parts(F) (attributed as
      RA4, but a `manifest-conflict` part and hot's text differing from
      the ledger's are allowed: the replace moves every copy and chooses
      none) plus F's *siblings*: every path a variant of F's latest entry
      lists, not in parts(F), that some root's layout holds. Why the whole
      generation (operator, #211 STOP 1 decision 2): after S_n the
      importer counts the superseded entry as absent, so a sibling left in
      the layout would be an orphan that stops the re-import (ADR-034 D4)
      or duplicates its rows, and a `manifest-conflict` on one part of a
      multi-part file could never be resolved. The cost: the dataset
      versions covering the siblings change too. Rejected, the held parts
      only with a refusal when a sibling exists: that leaves exactly
      those holds unresolvable. Refused, nothing written: a part or
      sibling no root holds; a sibling the copy ledger records whose
      verdict is not ordinary (lost, a conflict, held, pending,
      replaced, no manifest); a moved path with two manifest texts in the
      copy ledger (its D5 conflict outranks `replaced` in the fold, so it
      would fail every selection for good); a moved path whose data file
      read-only roots alone hold, with neither hot nor a copy target
      holding it (the replace would move no copy of its data into
      quarantine; *As amended (#216)*, a manifest alone counting for no
      root since review of #221); a `PENDING` naming F. A listed path no root holds
      and the ledger does not record is named and not moved, as in RA5.
    - **RQ3 The quarantine id** is `q-<at_ms>`, at_ms the run's single
      clock read, which stamps every record of the run. Refused when a
      supersede record of any archive file on hot or a target names it,
      or `<root>/.quarantine/<id>` exists on any root. Why a time and not
      a counter: an id has to be unique across roots and across rebuilds
      that lost the copy ledger, and the clock needs no state; the only
      collision, two replaces in one millisecond, is refused and a re-run
      takes the next millisecond.
    - **RQ4 S_n**: n = 1 + the highest generation of F over hot and the
      targets, never past 4 294 967 295 (`u32::MAX`, G1's range; a wrap to
      0 would name the first entry); one `entry` line per variant of the
      latest entry, none when F has no entry; `quarantine <id>` and M as
      sorted `moved` lines. RA5's read and binding rules apply unchanged.
    - **RQ5 The cost**, printed before the first write; a re-admit run
      that finds a difference prints it too and names the `--replace`
      command. One line per moved path (stream, date, event-time range in
      ms, rows, SHA-256; a `manifest-conflict` part one per distinct
      text), stating that every dataset version of a selection
      overlapping it changes; one line per journaled warm run (a
      `warm_start` with `warm: true` in the ingest configuration's
      journal, streamed line by line) whose prefix window `[origin_ms,
      cutover_ms)` overlaps a moved part's `[min, max]`, with its run id
      and `prefix_dataset`; a count line; "no journal: no warm run
      recorded" without a journal. An unreadable journal refuses the
      replace. Why this definition (operator, #211 STOP 1 decision 3): the
      journal's `warm_start` lines are the only place mie records dataset
      versions, and any other version is a function of a window mie cannot
      enumerate, so the moved paths with their event ranges are what lets
      a reader decide which of their own recorded versions change; the
      list is a superset, since an old run's chain streams are not
      journaled. A moved path without a manifest covers its whole
      stream-day, as `select` fails it, so every warm run whose prefix
      overlaps that day is listed (review of #215, finding 2). Rejected, printing each moved stream-day's union
      version before the hold: it needs an "as if ordinary" select path
      and names a version no report printed.
    - **RQ6 Writes**, in order: **W1** S_n (`write_supersede`, durable);
      **W2** per moved path in path order, `manifest <text>` when the
      copy ledger has none (the text rule, D7 *As implemented (#211)*),
      then `quarantined <path> <id>`; **W3** the renames, the copy targets
      in configuration order (a read-only root is never written) and hot
      last, each root's marker re-read
      first (gone or another id stops the run), each path moved by a
      no-replace rename of its data, manifest and seal temp names within
      the root, the directories fsynced; **W4** `hold-cleared <path>
      replace` per moved path with an open hold. Why this order and not
      the issue's literal "renames, then records": a moved part the copy
      ledger does not know (a sibling only hot holds, not yet replicated)
      would drop out of every `select` without an error between its
      rename and its record. With the records first, every intermediate
      state fails a covering selection instead of shortening it; hot last
      keeps hot's copy, which every `select` lists, until every copy
      target's copy has moved; the holds cleared last
      keep the importer halted by its hold check until then, and I1 keeps
      it halted after a rebuild that has no hold.
    - **RQ7 Resume.** With `--file F` whose highest supersede generation m
      is above every entry generation and whose S_m carries a quarantine,
      or with a record of F carrying a quarantine whose moved paths the
      layout of hot or of a copy target still holds although F's
      replacement entry exists (a store from before I1's every-root rule,
      or a root restored from an old backup; review of #215, finding 1):
      no new record and no attribution; M is S_m's `moved` and RQ1
      applies; W2 writes what the ledger lacks (a path pending under
      another id is refused); W3 is idempotent (a name already moved is
      skipped, a name in both the layout and the quarantine is
      `Integrity` and the run stops, nothing overwritten); W4 for the
      open holds; then an info line per read-only root whose layout still
      holds a moved path. A read-only holder is no refusal by itself (*As
      amended (#216)*), but before W2 the resume refuses, nothing written,
      a moved path whose data file no root's `.quarantine/<id>/`, a
      read-only root's included, and no layout of hot or of a copy target
      holds while a read-only root's layout does (the h = 0 rule, review
      of #221 and its re-review), naming the path, those roots and the
      remedy. `--replace` is not needed, since S_m records the
      decision. With nothing missing it prints that the replace is
      complete and the re-import pending, and passes. An S_m with
      `quarantine -` keeps RA5 (b) unless `--replace` is given; then a
      new replace S_{m+1} runs.
    - **RQ8 Proposals** (no `--file`): besides the open holds, one line
      per supersede record on hot with a quarantine; an incomplete
      replace (a moved path in the layout of hot or of a copy target, a
      copy target without a readable marker, a path not recorded
      quarantined, or still held) is a `FAIL:` line naming `--file F`; a
      complete one without its replacement entry gets an info line, and
      so does each marked read-only root whose layout still holds a moved
      path (*As amended (#216)*). A moved path under the h = 0 rule is a
      `FAIL:` line with the remedy, and its replace is never reported
      complete (review of #221); there a read-only root without a readable
      marker counts as a possible data holder, named by its path with
      "mount it" (re-review of #221, finding 4).
    - **I1 The importer's gate.** `mie archive-import`, its dry runs too,
      refuses after its hold check and from the same ledger read while a
      supersede record on hot with a quarantine has a moved path whose
      data or manifest is in the layout of hot or of a configured copy
      target, or whose verdict is neither pending nor replaced; and, while
      a moved path is not yet replaced, while a configured copy target
      presents no readable marker (an unmounted root reads as empty). A
      read-only root is skipped, its marker and its layout (*As amended
      (#216)*). The
      message names F and `mie store resolve --file F`. Why every root and
      not hot alone (review of #215, finding 1): the parts of a day already
      removed from hot (D6) live on cold roots only, so a replace that
      stopped between two cold roots leaves hot's layout empty; after a
      rebuild from an empty start, which has no hold record, a hot-only
      gate let the import write `replaced` for paths a cold root still
      held, the resume could no longer reach them, and a full and an empty
      rebuild start then disagreed. The layouts of hot and every copy
      target are the commit point, and the gate stays exact without a
      hold record. The cost is at most 2 `lstat` per moved path and
      counted root per import run: `in_layout` checks the data file, then
      the manifest, and stops at the first it finds, so it is exactly 2
      when the path is absent, the normal state of a complete replace.
      With the minimum k = 2 copy targets the counted roots are hot and 2
      targets, 2 × 3 = 6 `lstat` per moved path, where every-root counting
      cost 2 × (3 + R) with R read-only roots. A record that
      does not parse is skipped here: F's own import fails closed on it
      (C1).
    - **I2 The import view.** The importer reads the store through an
      import view whose `select` treats a path as absent, instead of
      failing, when it is pending under a `quarantined` record (no open
      hold, not lost, no conflict, no `replaced`) and hot does not list
      it; a quarantined path still on hot stays `Integrity`, and so does
      `hold-cleared replace` without `quarantined`. Why: the orphan check
      (ADR-034 D4) selects F's window `[first day − 1, last day + 1]`,
      which covers the quarantined parts, so without the view the
      re-import the replace waits for could never run. Every other
      reader keeps the strict rule and fails until `replaced` exists.
    - **I3 Replacement records**, at the importer's start (after I1) and
      after its run, never in a dry run: for each supersede record S_n on
      hot with a quarantine, E_g is F's entry of the lowest generation
      g ≥ n on hot. Once E_g parses and every file it lists is sealed on
      hot with the listed SHA-256 (hot's manifest, else an ordinary
      ledger text), one `replaced <path> <segment>/<E_g>` per moved path
      still pending is appended, one `at_ms` per sweep; otherwise the
      missing file is named and nothing is appended (D7 *Write order*);
      nothing is appended either while the replace is unfinished on hot
      or a copy target by I1's rule, since a rebuild re-derives `replaced`
      only for a path no layout of hot or of a copy target holds (Q4), so
      an empty start agrees with a full one. A
      crash between the entry and its records is completed by the next
      import run or by a rebuild (Q4). The re-import numbers its parts
      from the union (D6), which counts the quarantined paths through
      their `quarantined` records, so no path is reused.
    - **Residual:** a verification running beside a replace can record
      `missing` findings for the moved paths; they are harmless, because
      repair, removal and verification skip pending and replaced paths.
