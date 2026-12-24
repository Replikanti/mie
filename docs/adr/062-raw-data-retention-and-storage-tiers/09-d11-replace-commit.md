# [ADR-062](../062-raw-data-retention-and-storage-tiers.md), part 9: D11, continued: As amended (#216): read-only roots leave the replace's commit point, and RQ2 refuses only a path they alone hold

  - **As amended (#216): read-only roots leave the replace's commit
    point, and RQ2 refuses only a path they alone hold.**
    - **Rule.** The commit point of a replace is the layouts of hot and of
      every copy target. I1, I3, RQ8, RQ7's choice of a resume and the
      rebuild's Q4 *complete* (the restore's too) skip every read-only
      root, its marker and its layout; a copy target without a readable
      marker still halts I1 and I3 while a moved path is pending. A marked
      read-only root whose layout still holds a moved path gets one info
      line per (path, root), never a `FAIL:` line for holding it, from a
      new replace and from the resume (both after W4, so a line never
      names a copy W3 moved), from RQ8, and from the rebuild and the
      restore (Q5); an I/O error inspecting such a root is an info line
      too. Only the h = 0 rule below fails a path, and it is about the
      path's quarantine copies, not about the read-only root. mie never
      writes a read-only root. For RQ2, let h be the holders of a moved
      path that are hot or a copy target and r its read-only holders, each
      counted
      only when its layout holds the path's data file: a manifest alone
      is no holder, since the superseded bytes are the data file's (review
      of #221, finding 2):
      - h = 0 and r ≥ 1: the replace is refused, nothing written, naming
        the path and its r roots in configuration order, with two remedies:
        `copy_target = true` for one of them in `paths.cold_roots`, or,
        when the copy ledger records a copy of the path on a copy target,
        `mie store verify`, then `mie store repair`, which copies it there
        from the read-only root (R3 takes read-only roots as sources; R1
        and R2 restore a copy target's copy only when the ledger records one
        there);
      - h ≥ 1: the replace runs as before; W3 already skipped read-only
        roots;
      - h = 0 and r = 0 is unchanged: a part is refused ("no root holds
        it"), a sibling is not in M; and when holders exist but none has
        the data file, the rule before review of #221 stands: refused when
        every holder is read-only.

      The resume (RQ7), the proposals (RQ8) and the rebuild and the
      restore (Q5) apply the same h = 0 rule, with h also counting a data
      file in the `.quarantine/<id>/` of any root, a read-only root
      included, since W3 may already have moved the writable copies
      (review of #221, finding 1) and a root holding them may since have
      been configured read-only (re-review, finding 3). For RQ2 that term
      is always 0: RQ3 refuses an id whose directory exists on any root.
      One predicate (`h_zero`) decides the rule for all four, so they
      cannot drift: it looks up the writable roots (quarantines, then
      layouts) first, then the read-only quarantines, then r, and stops at
      the first lookup that makes h ≥ 1, so a read-only root is looked at
      only when no writable root counts. On h = 0 and r ≥ 1 the resume
      refuses with nothing written,
      naming the path, the read-only roots in configuration order and the
      remedy: `copy_target = true` for one of them, then `mie store resolve
      --file F`, which moves its copy into quarantine. RQ8 and Q5 print a
      `FAIL:` line with the same remedy, and RQ8 never calls such a
      replace complete. Q5 keeps Q4's records and its *complete*, which
      is I1's and I3's commit point, so the rebuild still derives what the
      importer wrote (AW12). With h = 0 the rule fails closed: in the
      resume and RQ8 a read-only root whose layout cannot be inspected
      counts in r, named with its error, and in RQ8 so does a read-only
      root without a readable marker, named by its path with "mount it"
      (re-review, finding 4; the resume and the rebuild refuse such a root
      before they get there); an error inspecting a read-only root's
      quarantine counts as no copy there, which can only lower h; in Q5 a
      cold copy counts unless its data was checked and is missing. With
      h ≥ 1 no read-only root is inspected, so an unmounted one fails
      nothing. I1 does not apply the rule (below).

      RQ1 is unchanged, and the text rule (W2, Q4) still reads read-only
      layouts, so a full and an empty rebuild start derive the same text.
    - **Why.** D4 lets only the replicator write cold roots, and never a
      read-only one, so no mie command can move a read-only copy. A
      read-only root that held a moved path therefore made the replace
      unfinishable: a disk configured read-only after a replace, a copy
      target reconfigured read-only, or an older disk that was a copy
      target when the path was sealed. In that state, before this
      amendment:
      - I1 refused every `mie archive-import`, of any archive file, since
        it checks every supersede record, not only F's;
      - I3 never wrote `replaced`;
      - RQ8 and the rebuild named a resume that refused on the same root;
      - a stale or an empty rebuild start derived no `replaced` while a
        full start kept it, which breaks AW12;
      - the only exits were a hand deletion on a root mie treats as never
        written, or a configuration edit that re-adding the root undoes.
    - **Why the copy is inert.** `select` lists hot and the copy ledger,
      never a cold layout (D7), and the ledger keeps the path pending,
      which fails, or replaced, which is not listed; `read` serves only
      listed paths; the re-import numbers its parts from the union, which
      counts `quarantined` paths (D6), so the path is never reused; the
      recall and the restore copy back ordinary paths only; verification,
      repair and removal skip pending and replaced paths (*Residual* above);
      Q3 skips Q paths in B4 to B8. D5 still holds: the bytes stay in the
      union of the roots.
    - **Why the copy targets stay in it.** The resume reaches them (W3),
      and the case of review of #215, finding 1, a replace stopped between
      two copy targets, needs them.
    - **Why RQ1 stays.** W2's text rule, RQ5's cost and RQ2's sole-holder
      check read every root's layout, and an unmounted root reads as
      empty. That stop has a remedy outside mie (mount the root, or take a
      disk that is gone out of `cold_roots`), unlike the rename D4 forbids
      for good. The importer no longer depends on it: I1 skips read-only
      roots, their markers included.
    - **Why RQ2 narrows** (operator, #216 STOP 1 decision 1):
      - after this amendment a read-only root that holds a moved path is
        an accepted steady state: the copy ledger keeps the path pending or
        replaced, W3 never writes the root, and an info line names it.
        Refusing the same state at replace time guards nothing the
        amendment does not already accept;
      - the only way past the old refusal was a hand edit of `cold_roots`:
        remove the root, replace, add the root back. #216 rejected even a
        refusal with a command that releases it, because a release without
        a configuration edit needs a durable acknowledgement, a new
        copy-ledger record kind and so `mie-copy-ledger 2`, for a copy
        that changes no selection;
      - B6a says read-only roots "hold whatever they held as copy targets",
        so a retired copy target holds every file sealed while it was a
        target, most older files of the store, and the old RQ2 refused the
        replace of each of them. An upstream re-publication changes a file
        mie already imported, so these older files are the ones it hits.
        This is an inference from the ADR text, not a measurement;
      - the narrowing changes no write, since W3 already skipped read-only
        roots.
    - **Why the sole-holder refusal stays.** With h = 0 the replace would
      move no copy of the path's data into any `.quarantine/<id>/`, and
      the superseded bytes would live only on roots mie never writes. Such
      a path has 0 of its k = 2 copy-target copies, the state `mie store
      verify` and `mie store repair` exist for. With h ≥ 1, W3 leaves h
      quarantine copies of the data, one per holder it writes, so a
      read-only copy is an extra one.
    - **Why only a data file counts** (review of #221, finding 2). A
      repair move-aside that stopped between the data file and the
      manifest can leave a copy target or hot with the manifest alone.
      Counted as a holder, it let the replace pass while the data lived on
      read-only roots only: W3 moved the manifest and the quarantine held
      no data.
    - **Why the resume, RQ8 and Q5 apply it too** (review of #221, finding
      1). RQ2 sees only the state at replace time. A replace that stopped
      before its first rename, followed by its holders reconfigured
      read-only beside empty copy targets, reached h = 0 through the
      resume: it passed, RQ8 called it complete, and no quarantine
      directory held a copy, the state the sole-holder refusal exists to
      prevent. The resume is where the moves happen, so it refuses there;
      RQ8 and the rebuild are where a replace is reported, so they fail
      there. The remedy works after `replaced` too: once the root is a
      copy target again its layout holds a moved path, so RQ7's second
      condition picks the replace although its entry exists, I1 halts the
      importer until the resume has moved the copy, and the resume finds
      h ≥ 1.
    - **Why a read-only root's quarantine copy counts** (re-review of
      #221, finding 3). The rule exists so that the superseded data does
      not end up only in a read-only root's layout, outside every
      quarantine. A data file in a read-only root's `.quarantine/<id>/` is
      inside a quarantine: D5 never deletes it, `select` never lists it,
      and no command moves it. Counting only the quarantines of hot and of
      the copy targets made the rule depend on configuration rather than
      on where the bytes are: after a completed replace whose quarantine
      copies sit on cold-a and cold-b, configuring both read-only beside
      empty copy targets passed with no other copy, and failed once a
      read-only cold-c's layout also held the parts, telling the operator
      to make cold-c a copy target, a write no rule needed, while the
      quarantine copies went unmentioned.
    - **Why an unmarked read-only root counts in RQ8 with h = 0**
      (re-review of #221, finding 4). An unmounted root reads as empty, so
      skipping it read the commonest root that cannot be inspected as an
      absence: finding 1's state with its read-only holders unmounted was
      called complete, and failed again once they were back. The resume
      and the rebuild already refuse a root without its marker; RQ8 now
      fails the path instead, naming the root and "mount it". It counts
      only with h = 0, so a healthy store with an unmounted old disk stays
      clean.
    - **Why I1 does not apply it.** I1 is the write commit point and runs
      on every import, dry runs included, over every supersede record
      ever written. The h = 0 state is about quarantine completeness, not
      about data or selections: no byte is lost (the data stays on the
      read-only roots, D5 holds), the path stays pending or replaced, so
      no `select` lists it, and the remedy works after `replaced` (above).
      In I1 the rule would add at least 1 `lstat` per moved path to every
      import for good, 1 to 3 with k = 2 in the normal state (below), to
      halt every archive file over a state that loses nothing; RQ8 and the
      rebuild already make it a `FAIL:`.
    - **Cost.** I1 inspects hot and the copy targets only: 2 × 3 = 6
      `lstat` per moved path with k = 2, and R read-only roots add none
      (I1 above). The info lines cost at most 2 `lstat` per moved path
      and marked read-only root (`in_layout` stops at the data file when
      it is there), and run only in `mie store resolve`, the rebuild and
      the restore, never in the importer. The h = 0 check of the resume
      and RQ8 (`read_only_alone`) costs per moved path: 1 `lstat` per
      writable root in its `.quarantine/<id>/` until the first hit, then,
      with none there, 1 per writable root in its layout until the first
      hit, then, with none there either, 1 per marked read-only root in
      its `.quarantine/<id>/` until the first hit, then, only with h = 0,
      1 per marked read-only root in its layout; an unmarked one costs
      nothing. With k = 2 the writable roots are hot and 2 targets, and
      with R marked read-only roots: 1 when hot's quarantine holds the
      data (the normal end state of a replace made while hot held the
      part), 2 or 3 when only a target's quarantine does (hot's partition
      removed before the replace, D6), at most 3 + 3 = 6 with h ≥ 1 from a
      writable root, 6 + 1 to 6 + R when only a read-only root's
      quarantine holds it (finding 3's state), and 6 + 2R with h = 0. The
      read-only lookups never run in the first three cases, so the normal
      end state costs what it did before the re-review. RQ8 pays it once
      per moved path per run beside `unfinished`'s 6, the resume once
      before W2. Q5 adds no I/O: it reads the quarantine listings (with
      their `data` flag) and the layout listings the rebuild and the
      restore already read.
    - **Rejected:**
      - a refusal scoped to the affected file with a command that releases
        it (#195 STOP 1 decision 1): the release needs the record kind
        above;
      - letting the resume rename on a read-only root: it breaks D4's
        promise, which is what makes an old disk safe to configure
        read-only, and a root mounted read-only refuses the rename anyway
        (`EROFS`);
      - keeping the halt and documenting "remove the root from
        `cold_roots`": that halt hits every archive file and comes back
        when the root is re-added;
      - keeping RQ2 as it was: it refuses at replace time the state this
        amendment accepts afterwards, and its only way past is the
        configuration edit above;
      - dropping the refusal for h = 0 too: the path would be recorded
        quarantined while no quarantine directory holds a copy of its data;
      - applying the h = 0 rule to a new replace only (the first round of
        #216): a reconfiguration after it reached the same state through
        the resume (review of #221, finding 1);
      - the h = 0 rule in I1: the cost and the reason in *Why I1 does not
        apply it*;
      - counting a manifest alone as a holder: finding 2 above;
      - counting only the quarantines of hot and of the copy targets in h
        (the review round of #221): finding 3 above;
      - counting a read-only root's quarantine copy in r instead, so that
        finding 3's state fails without cold-c too: the bytes are in a
        quarantine, which is all the rule asks, and the remedy would demand
        a configuration change and a resume that move nothing of the data
        into a quarantine it is not already in;
      - skipping an unmarked read-only root in RQ8 (the review round of
        #221): finding 4 above;
      - counting an unmarked read-only root also with h ≥ 1: an unmounted
        old disk would fail every replace in RQ8, since mie cannot tell
        which paths it holds, although a quarantine already holds a data
        copy of each.
    - **Residual:** the superseded bytes on a read-only root stay in its
      layout, not in `.quarantine/<id>/`, whether the root held the path at
      the replace or was added after it. A replace that mie runs, a new
      one or a resume, leaves every moved path whose data any root holds
      with a data copy in some root's `.quarantine/<id>/`: RQ2 and the
      resume refuse otherwise, and W3 moves every writable copy. That
      root was hot or a copy target when W3 renamed into it; configuring
      it read-only later, also between a stopped run and its resume
      (review of #221, round 3), changes nothing, since a read-only
      root's quarantine copy counts. The state
      with no data copy in any root's `.quarantine/<id>/` while a
      read-only layout holds the data (h = 0, r ≥ 1) can still arise
      outside mie: by a hand deletion of the quarantine copies, or by
      taking the roots that hold them out of `cold_roots`. Then the resume
      refuses until the remedy is applied; RQ8 prints a `FAIL:` line with
      the remedy and does not call the replace complete, also when a
      read-only root presents no readable marker (it is named, with
      "mount it"); and Q5 prints the same `FAIL:` line for a path Q4 finds
      complete, while an incomplete one already fails as stopped between
      renames, naming the resume, which refuses with the remedy. I1 does
      not check it, so the import can write `replaced` meanwhile; the
      remedy still works then (*Why the resume, RQ8 and Q5 apply it
      too*). A moved path no root holds the data file
      of (h = 0, r = 0) keeps the rules before review of #221: Q5 names its
      bytes gone when neither a layout nor a quarantine holds anything of
      it, and a read-only layout holding its manifest alone gets the info
      line only. Reconfiguring a read-only root as a copy target brings it
      back into the commit point: I1 halts and the resume moves its
      copy.

  Why a restore and not "the capture continues": on an empty hot the
  writer numbers new parts from `part-00000` under paths that cold
  already holds (D5 breaks, and `read` would serve the new bytes to runs
  that cited the old ones), `Journal::open` starts a new journal file
  without the earlier runs (they drop out of `mie replay --source live`
  and `mie equivalence`, and the cold journal copies stop being prefixes
  of hot), and the seed scan finds no seeds, so the resume has no
  `Disconnected` gap. The cost: the capture is down while the restore
  copies about (Σ_s r_s + a) × H, 6.35–9.36 GB (D10), plus the journal
  and the ledgers. That downtime is a hole that the resume's seed gap
  marks.
