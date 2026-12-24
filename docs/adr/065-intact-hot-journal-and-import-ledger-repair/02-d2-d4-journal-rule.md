# [ADR-065](../065-intact-hot-journal-and-import-ledger-repair.md), part 2: D2. The journal rule; D3. The fork guard; D4. `--keep-hot-journal`

### D2. The journal rule

The witnesses are the marked copy targets' `.mie/journal/<file name of
paths.journal>`. C is the longest witness that reads in full,
configuration order on a tie, and every other readable witness must be
its byte prefix (the restore's `choose_journal`, with unreadable
candidates left out); an unreadable witness is no witness and is named.
Hot's journal is `paths.journal` canonicalized, so a link is followed and
its target replaced. d and e are the first and the last byte where hot
differs from C over min(L_h, L_C); a read error on hot's journal counts as
a difference at every byte. L_2 is the second-longest witness's length;
lls(C) is the start of C's last complete line, the region a pass compares.

- **agree:** no difference and L_C ≤ L_h. Nothing is written; the next pass
  extends the copies.
- **behind:** no difference and L_h < L_C, or L_h = L_C with C ending
  inside a line. Hot is extended to C. One witness suffices, as in the
  restore's H3: a copy's bytes were read from this hot, and hot's absence
  contradicts none of them. The second form is the state the extension
  leaves when its closing `\n` (below) did not land: the extension is
  appended in bounded chunks and the `\n` after it, so no single write
  holds both, and a crash or a failed append between them leaves hot
  equal to C. The re-run decides *behind* there, appends nothing and
  writes the `\n`. It cannot tell this from a cut line of a crashed `mie
  ingest` that a pass already copied, and need not: there too the `\n`
  makes the next `run_start` a line of its own, and `read_runs` skips the
  cut line either way. A hot that holds a cut line past every copy's end
  (L_h > L_C) stays *agree*: that is the capture's own torn line, #225.
- **behind-copy-damaged:** the copies differ, every copy reads, some copy
  is longer than hot, and hot holds a strict majority at every byte below
  L_h (D8's rule, `first_contested_file` bounded to `[0, L_h)`). Hot is
  extended to the end of the longest copy *consistent with hot* (no
  difference with hot below L_h), with one `\n` when it ends inside a
  line. One witness suffices past L_h, as in *behind*. The copies that
  differ from hot below L_h are copy damage, each named for `mie store
  verify` and `mie store repair`, whose R7 then rebuilds it from the
  extended hot. It does not apply, and the state is one of the stops
  below (*two-fault* wherever a copy is longer than hot, since R7 refuses
  that copy), with a clause naming why hot was not extended, when (1) a
  copy that differs from hot below L_h holds a byte past the end of every
  consistent copy; (2) two copies hold different bytes at a byte past L_h
  (`first_disagreement_file`), consistent or not; or (3) `fork_shaped`
  (D3) calls the region of a differing copy against hot a fork, read over
  `[d, e]` of that copy against hot. Why (review of #226 round 2, finding
  2): hot that lost its last line at a power loss after a pass copied it
  (the state *behind* exists for) plus one bit flip on a copy are two
  faults that the byte-wise majority attributes completely: below L_h,
  hot and the intact copy outvote the flipped one; past L_h, every copy
  agrees. Before, R7 refused both copies at L_h (a copy longer than hot
  gets d = L_h, so it never weighed the flip), this command decided
  *two-fault*, and the only remedy it named, `--keep-hot-journal`, would
  have dropped the 356 bytes both copies hold. Why the limits (review of
  #226 round 3, finding 1): "one witness suffices" holds for a copy read
  from this hot, and a copy that differs from hot below L_h may not be
  one. The reviewer's fork, at k = 2: hot loses its last line O (356
  bytes) at a power loss after a pass copied it to cold-b; the capture
  restarts and writes a 48-byte `run_start` N at the same offset while
  cold-b is unmounted, and the pass extends lagging cold-a with N (D9's
  *What it cannot see*). With cold-b back, hot and cold-a outvote cold-b
  at N, and only cold-b holds bytes past L_h. The round-2 form appended
  cold-b's bytes `[L_h, L_b)`, the last 308 bytes of O from mid-line, to
  hot, refused `--keep-hot-journal`, and verify and repair then spread
  the splice to cold-b, so O's `run_end` left every journal without an
  operator flag (the splice the Alternatives reject). Limit (1) stops it:
  no consistent copy is longer than hot. Limit (3) covers the same fork
  where a consistent copy does hold more: the restarted run's N is longer
  than O and a second line M reached cold-a before hot lost it too; then
  every byte past L_h is cold-a's, cold-b ends below L_h, and only the
  fork shape of cold-b's region (its `\n` ends O inside N) tells that the
  repair would drop O. Limit (2) replaces the round-2 partial extension
  to the line of the first disagreement: past L_h no journal outvotes
  another, so the operator decides. All three err toward stopping (STOP 1
  decision 3), and each stop offers `--keep-hot-journal` and names what
  it drops (STOP 1 decision 4, D4).
- **damaged:** a difference, L_C = L_h, e < L_2, and no fork shape (D3).
  Hot's journal is replaced by C. Every byte where hot differs then has two
  independent witnesses that agree against it.
- Stops, nothing written, both sides named (hot's path, length, d, the line
  start s and hot's byte at d; each witness's root, path, length and byte
  at d):
  - *copy-damaged:* the copies differ, and R7 rebuilds every copy that is
    no byte prefix of hot's journal under D8: the same rule
    (`first_contested_file`) over the same witnesses, every copy target's
    journal. The faults are on the copies: `mie store verify`, then `mie
    store repair`, which rebuilds each differing copy, then this command
    again. Sharing the rule keeps the two commands from sending the
    operator in a circle: a stop that names the repair names one that
    acts.
  - *two-fault:* the copies differ otherwise: R7 refuses at least one
    copy. It names every witness's
    first difference against C and against hot, and `--keep-hot-journal`
    (D4), never `mie store repair` first, since R7 compares against hot.
    With k ≥ 3 copy targets configured it also names a run with a
    `--config` that lists only copy targets whose journals are byte
    prefixes of one another, at least `MIN_COPY_TARGETS` = 2 of them, then
    `mie store verify` and `mie store repair` with the full configuration,
    which rebuild the left-out copy from the repaired hot.
  - *hot-ahead:* L_C < L_h and e < lls(C). The next pass can extend the
    copies, since it compares only their last line: stop `mie ingest`, run
    `mie store replicate` (the standalone pass writes no journal line, so
    it brings the copies to L_h), run this again.
  - *diverged:* L_C < L_h with e ≥ lls(C) (the pass refuses the tail), or
    L_h < L_C with a difference, or a fork shape at equal length. Each side
    holds bytes the other lacks. It names `--keep-hot-journal`.
  - *one-witness:* L_C = L_h and e ≥ L_2: one copy against hot cannot be
    attributed, since the journal has no hash chain (ADR-062 D11 R7).
- A written journal that ends inside a line gets one `\n`, by H3's rule:
  the next `run_start` must parse as a line of its own. Every copy stays a
  byte prefix.

Why two witnesses, at hot's full length. The operator's k = 2 copies on
independent devices (ADR-062 D11) make hot and the copies three sources,
and two that agree byte for byte against the third outweigh it: the
majority R7 already applies to the copies, applied to hot. With one
witness, one damaged or stale copy (a target restored from an old backup)
would overwrite the only holder of hot's newest lines: the guess D11 step
5 rejects, and the guess R7's reason names; that reason stands for every
state except *damaged*. With three witnesses the rule could never fire at
the operator's k = 2. Why L_C = L_h: bytes hot holds past every copy have
hot as their only witness. Replacing hot by C would drop them, and keeping
them (C, then hot's tail) means guessing where hot's own bytes start,
which a fork defeats (Alternatives).

Worked examples (k = 2), each a test: hot 1 000 bytes and copies 1 000
and 1 000 with d = e = 10 is *damaged*; against copies 1 000 and 500, e =
499 is *damaged* and e = 500 *one-witness*; hot 400 under copies 1 000
and 500 is *behind*; hot 1 200 against copies 1 000 with lls(C) = 900 is
*hot-ahead* for e = 899 and *diverged* for e = 900; hot 800 under copies
1 000 with d = 700 is *diverged*. With the copies differing: hot intact,
cold-a damaged at 110 and cold-b at 10 is *copy-damaged* (two of three
for hot at every byte); hot damaged at 110, cold-b at 10 and cold-a only
100 bytes long is *two-fault* (at 110 only hot and cold-b hold a byte).
Hot 800 under copies of 1 000 with cold-a damaged at 10 is
*behind-copy-damaged*, extended to 1 000; with cold-b cut at 900, the
bytes past it are damaged cold-a's alone, *two-fault* (limit 1); with
cold-b also damaged at 950 or 850, *two-fault* (limit 2); hot damaged at
300 as well is *two-fault* (both copies against hot at 300). Hot of 600
common bytes plus a 100-byte line of run B, against cold-a equal to hot
and cold-b holding a 300-byte line of run A there, is *two-fault* (limits
1 and 3); with hot's run-B line 300 bytes, a further 100-byte line on
cold-a, and cold-b holding a 100-byte run-A line, *two-fault* (limit 3
alone).

### D3. The fork guard

A fork of equal length would read as damage under D2, and the operator
asked for a guard that errs toward stopping (STOP 1 decision 3). Before
*damaged* writes, `fork_shaped` reads hot's lines from s, the start of the
line holding d (which hot and C share, since they agree before d),
through the line holding e. Lines split at `\n` only, as `read_runs`
splits them; a `\r` before it is JSON whitespace.

- A **record** is a complete line that parses, without its `\n`, as a JSON
  object whose `type` and `run_id` are strings and whose `at_ms` is an
  integer: the envelope `Journal::write` gives every line. Not the line
  type table, since a type added later must not turn a fork into damage.
  Not `read_runs`' field checks: they are stricter, so they would err
  toward replacing, and a fork's lines come from the same writer.
- A **torn record** is a last line without its `\n` that starts with `{`
  and whose parse fails at the end of the input (`serde_json` `Eof`), or a
  whole record whose `\n` is missing: the two shapes a crash leaves, since
  `Journal::write` writes the object and its `\n` separately. Zero bytes
  fail with a syntax error instead.
- A line is **glued** when it is no record but its suffix from some p is
  one (or a torn record, when it is the journal's last line): the shape
  the next run leaves after a torn line, since `Journal::open` appends
  without a separator. For the first line s < p ≤ d: its bytes before p
  are C's, the start of C's line at s. For every later line the bytes
  before p must be a torn record themselves, since they need not be C's:
  a run killed mid-line inside the region, with the next run glued on.
- **Fork-shaped** ⇔ (1) every line is a record or glued, except that the
  last may be torn; and (2) the `\n` positions of hot and C over `[d, e]`
  differ, or a line is glued through a complete record whose `run_id`
  differs from that of C's line at the same start, itself a complete
  record. A read error counts as a fork.

Why `run_id`: a torn line means its run died, and the next line comes
from a new `mie ingest` start with a new run id (`read_runs` refuses two
`run_start`s of one id). A substitution that makes a glued shape, a nested
object's closing `}` turned into a blank so that the root's members end up
inside it, keeps C's `run_id`. Why damage stays *damaged*: a substitution
that keeps every `\n` position, even one that leaves the JSON valid (a
digit flip), fails (2); zero bytes, other unparseable bytes and a flipped
`\n` fail (1), since a flipped `\n` merges two lines into one that does
not parse or splits one into two that do not, and p ≤ d keeps the merged
line's second half out of the glued test. The guard does not apply to an
unreadable hot: there are no bytes to classify.

Why every line and not only the first (review of #226, finding 4): a fork
can hold a second torn line, when the run that followed the first torn
line died mid-line too. With the first-line rule, that line read as no
record and the guard answered "no fork", although its `\n` positions
differ; the guard errs toward stopping, so it must recognise the shape
wherever it lies. The torn-prefix condition keeps one damage shape out: a
`\n` turned into a byte that is neither JSON whitespace nor `\n` leaves
the merged line's first part with trailing characters, a syntax error, so
no glued line. A `\n` turned into a blank does read as glued (the blank is
trailing whitespace), together with another difference earlier in the
region: two faults read as a fork, which stops.

Before *behind-copy-damaged* (D2, limit 3) the same test runs over each
copy that differs from hot below L_h, with that copy as C and d, e its
first and last difference with hot over min(L_h, L_copy).

What it cannot see: an equal-length fork whose new lines are complete
records ending at exactly C's `\n` positions over `[d, e]`, with no torn
line glued in front of any of them. That needs the new run's first line,
a `run_start`, to end at the same byte as the copies' line there, and
every following line to do the same. Then *damaged* applies, and hot's
bytes stay in `<journal>.damaged-<at_ms>`, named in the report, never
deleted.

### D4. `--keep-hot-journal`

It acts only in *diverged*, *one-witness*, *copy-damaged* and *two-fault*,
and only when hot's journal reads in full; otherwise it is refused with
nothing written. It never overrides *agree*, *behind*, *damaged* or
*hot-ahead*: there, the evidence decides, or a pass will. Per witness that
is no prefix of hot's journal, in configuration order, the marker is
re-read, then R7's rebuild runs: the copy is moved to
`<target>/.mie/damaged/<at_ms>/.mie/journal/<name>` and rebuilt from hot
up to the start of the line holding its first difference; the next pass
extends it. Hot is not written. Why a flag (STOP 1 decision 4): as with
`--skip-unreadable-journal`, a permanent state must not leave the operator
without a mie command, and no journal line leaves the journal unless a
human asks. The copies' bytes stay in `.mie/damaged/`.

Every stop that offers the flag names what it drops (review of #226 round
2): per copy it rebuilds, the bytes from the start of hot's line that
holds the copy's first difference to the copy's end. It is never offered
where hot holds a strict majority at every byte it holds and the bytes
past its end come from copies consistent with it, with no disagreement
and no fork: that state is *behind-copy-damaged*, which appends them, and
the flag is refused there. Where hot's own bytes are contradicted or tied
(a fork, hot's damage, one copy against hot), or the bytes past hot's end
are unattributed (D2's limits), it stays the operator's explicit choice,
also when two copies agree on bytes it drops: in a fork both sides hold
live lines, and without the flag the state would have no mie command at
all.

