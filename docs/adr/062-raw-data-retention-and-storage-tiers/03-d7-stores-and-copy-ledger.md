# [ADR-062](../062-raw-data-retention-and-storage-tiers.md), part 3: D7. Resolution: how replay and `mie equivalence` find moved data

### D7. Resolution: how replay and `mie equivalence` find moved data

- **One multi-root store** in `mie-adapter-parquet` sits behind the
  unchanged `RawRecordSource` port.
  - `select` enumerates the hot partitions as today, plus **every file
    the copy ledger records** (its manifest records and lost entries),
    whatever the partition's state (on hot, removed, returned), and merges
    them by `relative_path`. A file in both is the same file (D5). It never
    lists a cold root. A selection that covers a held archive file (D11),
    or a quarantined one whose replacement entry does not exist yet, fails
    with `Integrity` naming the file and the resolution step, like a lost
    file; it is never answered shorter. A quarantined file whose
    replacement entry exists is not listed: the re-import's parts replace
    it.
  - Why every file and not only the removed partitions: a partition also
    reappears on hot gradually, file by file, in a recall (D6) and in the
    hot restore's step 3 (D11). A `select` that lists hot in the middle of
    that and reads the ledger after the "returned to hot" record would
    otherwise hold only the files already copied back, a shorter selection
    with another dataset version and no error. Every file in the ledger
    was copied to a copy target before its record (D5), so the ledger's
    file list never needs hot. The cost is reading the whole ledger per
    `select` (about 1.65 MB per day of capture, Numbers table); an index is
    an implementation detail. Rejected, staging each recall or restore in
    a hidden directory renamed into place before its record: it closes the
    same race, but only as long as every path that ever writes a partition
    back obeys it, while the union over the ledger holds whatever hot
    shows.
  - **The order is fixed: hot is listed completely first, then the copy
    ledger is read from disk**, fresh for every `select`, never from a
    copy cached at construction. Why: a file's records precede the
    removal of its partition (D6, eligibility), and the removal record
    precedes the rename. A file missing from the hot listing was
    therefore renamed away before the listing ended, so its records are
    in any ledger read after the listing. The other order can lose it: a
    ledger read that ends before a file's records are appended, then a
    hot listing after its partition was removed, holds the file in
    neither source, and the selection would be shorter, with another
    dataset version and no error (for the archive segment, an ADR-052
    hole that "holes stay holes" keeps). A ledger cached in a long-lived
    process has the same defect, over a much longer interval.
  - **A partition that disappears during the hot listing** (its `date=`
    entry was listed, its directory is gone when its files are listed) is
    never an empty partition. Today `sorted_entries` maps `NotFound` to an
    empty list (`mie-adapter-parquet` `lib.rs`); the union store instead
    takes that partition's files from the ledger read that follows, and if
    the ledger records none of its files, `select` fails with
    `Integrity`, naming the partition. **A manifest listed on hot but gone
    when it is read** (the D6 rename can land between the partition's
    listing and the read) is the same case for one file: it comes from the
    ledger, and if the ledger has no record of its path, `select` fails
    with `Integrity`, naming the file (#188).
  - **The merge and its checks run over the selected partitions before the
    event-time filter** (#188). Every file of the selected streams and
    dates, from hot and from the ledger, is merged by path first; a path
    whose hot manifest and ledger manifest differ by a single byte is
    `Integrity` (D5). Why before the filter: a conflict in the event times
    could otherwise drop the file from one side's filtered list and the
    selection would silently follow the other. Only then are the ordinary
    files filtered by event time.
  - **The ledger's view of a path** is folded from its records in file
    order: `manifest` gives the manifest (two different texts are a D5
    conflict), `lost` marks it lost, `hold` holds it, `hold-cleared
    readmit` clears the hold, `hold-cleared replace` clears it and marks a
    replacement pending, `quarantined` marks the replacement pending under
    its quarantine id, and `replaced` names the re-import's entry. `copy`,
    `removed`, `returned`, `ledger-copy`, `finding` and `verify` do not
    change the file list. The verdict, in this precedence: lost, a D5
    conflict, held, replaced (not listed; a replaced path still listed on
    hot is `Integrity`), replacement pending, otherwise an ordinary file. A
    `hold-cleared replace` never makes a path ordinary again: a selection
    covering it fails until the `replaced` record exists (D5). **Write
    order (a precondition for #194):** `replaced` is appended only after
    the re-import's entry and every part it lists are sealed on hot. Two
    writers append it (#211): the importer, at its start and after its
    run (I3), and the rebuild from the import ledger it reads (Q4); the
    latter only names an entry the importer wrote after sealing its parts. Why:
    the fold takes `replaced` as its proof that the replacement exists and
    drops the old path at once, so a `replaced` written first would let a
    crash, or a `select` running in between, answer without either file,
    a shorter selection with another dataset version and no error.
  - **Coverage of a path that fails.** A lost, held or pending path with a
    manifest (from hot or the ledger) fails a selection whose window
    overlaps its event times, as an ordinary file would be selected. A
    path no manifest describes (a `lost` record of journal or import
    origin, D7 rebuild step 4) fails every selection of its stream that
    covers its date (operator, #188 STOP 1 decision 2). Why: the `lost`
    grammar carries no event times, and adding them is a ledger format
    change; the whole-day rule fails more selections than strictly needed,
    loudly, and never answers one shorter.
  - **The first error in path order.** When several paths fail, the error
    of the lowest relative path (a partition sorts before its files) is
    returned, so the message does not depend on the listing order.
  - A reader ignores the one incomplete trailing ledger record (the
    single-trailing-record rule, *Formats and layout* below): it can only
    be a record being appended, and a removal record is complete before
    its partition is renamed (D6).
  - `manifest::dataset_version` then sees the same sorted file list, so it
    yields the same version as a single root holding every file.
  - `read` resolves the path on hot, then on each cold root in order. An
    absent copy is skipped. The first present copy is verified as today
    (`manifest::verify`), and a mismatch is `Integrity` (D5), never a
    fallback to the next copy. Any other read error than an absent copy is
    `Io`, naming the root, and no fallback either.
  - This needs no port change, no new crate, no new dependency and no
    ADR-025 change. `mie-cli` wires it, every command through one
    constructor. With `cold_roots` empty that constructor refuses a
    `raw_root` that holds `.mie/` (a hot-only stat): only a tiered store has
    one, and a configuration that omits its `cold_roots` (an archive
    configuration written before the store was tiered, where the key
    defaults to empty) would read hot alone, a shorter selection without an
    error once partitions leave hot (#198 review).
- **The copy ledger** is an append-only text file at
  `<raw_root>/.mie/copy-ledger`: on hot's local filesystem (D4), next to
  the journal and the import ledger, and outside the layout (`select` and
  recovery walk only `source=` entries). Its first line is the header
  `mie-copy-ledger 1`. It records:
  - for each sealed file, the manifest text verbatim, written with its
    first verified copy (by the adoption, before its first copy, D10);
  - for each verified copy, the file, the root id and the time;
  - for each partition removed from hot, the removal (D6), and its return
    (D6 recall, D11 hot restore);
  - for each verified ledger copy, the root, the prefix length and its
    SHA-256 (the input of D6's "inside the prefix that k verified ledger
    copies hold");
  - for each verification pass (D11), the root, the ledger prefix covered
    and the findings;
  - each lost file, each hold and its clearing, each quarantined path and
    its replacement (D11).

  Each record ends with its **chain hash**: the SHA-256 of the previous
  record's chain hash (its 64 lowercase hex characters) followed directly
  by this record's own text (its line without the chain hash). The chain
  before record 1 is the SHA-256 of the header line. Why a chain: with
  k = 2 a mismatch between two copies of an append-only file cannot say
  which one is damaged, while the chain shows in each copy the first record
  that fails, so damage is located without a majority. Each chain hash
  covers its predecessor, so it commits to the whole prefix before it.
  The copy ledger is the only listing of removed partitions that depends on
  no mount, and it is the source of truth for which copies exist.
  - Why this form (operator, #187 STOP 1). The earlier wording, each record
    ending with "the SHA-256 of the ledger up to and including the previous
    record", has three defects. The last record is covered by no hash, so
    damage in it is invisible. A byte flipped in record n fails only record
    n + 1's hash, so damage is reported one record late, and a per-copy
    report of "the first record that fails" names the wrong record. And
    every append re-hashes the whole ledger: after one year about 0.61 GB
    (1.665 MB per day × 365, Numbers table), about 6 100 times a day
    (1 838.8 files × 3 records, a manifest and k = 2 copies, plus 2 × 288
    ledger-copy records, plus 12.11 × 3 + 10 records per imported day,
    Numbers table), about 3.7 TB hashed per day. With the chained
    form, a byte flipped in record n fails record n's own hash, and an
    append reads only the last three records. The intent of the approved
    decision, locating damage per copy without a majority, is unchanged.
- **One appender at a time.** Every process that appends to the copy
  ledger (the replicator and the remover in `mie ingest`, the recall in the
  importer, the verification, repair, rebuild and hot-restore commands)
  holds an exclusive `flock` on the copy ledger's lock file for each
  append: read back the last records, write the record, fsync, release
  (the append protocol in *Formats and layout* below).
  The rebuild and the hot restore hold it for their whole run, and refuse
  to start when they cannot take it. Why: two appenders that read the same
  tail hash write two records chained to it, the chain fails on hot and on
  every copy, and the verification reports damage it cannot attribute to
  one copy, which is what the chain is for. A lock is chosen over a single
  writer process because the verification, repair and import run as
  separate commands, also while no capture runs. `flock` is reliable here
  because the ledger is on hot, a local filesystem (D4). Readers take no
  lock (the incomplete-record rule above).
- **Formats and layout.** Format v1 of every file under a root's `.mie/`:
  - **The `.mie/` directory** of every root holds `root`, the root marker.
    On hot it also holds `copy-ledger`, its lock file `copy-ledger.lock`,
    and `replicate.lock`, the replication pass lock (#189): a pass takes an
    exclusive `flock` on it without waiting and holds it for the whole
    pass. Why: two passes at once (the replicator's thread in `mie ingest`
    and a manual `mie store replicate`) would both read a copy's length and
    append the same tail twice, so the copy would stop being a prefix of
    hot's file. Rejected, holding the copy-ledger lock for the pass: the
    pass does cold I/O, and the remover appends from the seal path, so a
    hung mount would stall the capture. On a copy target it also holds,
    from the replicator on, `copy-ledger` (the ledger copy, D11),
    `journal/<journal file name>` (the journal copies) and
    `import-ledger/<segment>/<name>.import` (the import-ledger copies).
    On hot it also holds `verify.lock` (#192): `mie store verify` and
    `mie store repair` take an exclusive `flock` on it without waiting and
    hold it for their whole run. Why: a verification records findings
    only about copies its ledger read already records, and the repair is
    the only writer of a second `copy` record for such a copy, so the lock
    keeps a finding from voiding a copy the repair made after that read
    (D11 *As implemented*, V10). Every root may also hold `damaged/<at_ms>/`
    (#192): `mie store repair` moves each damaged copy there under its
    relative path instead of deleting it, one directory per run, and `mie
    store rebuild` (#193) puts hot's former ledger there as
    `damaged/<at_ms>/copy-ledger` (a hard link) and moves there each copy
    target's ledger copy that is no prefix of the rebuilt ledger. On hot,
    after a rebuild, `.mie/rebuilt` is the removal gate, `mie-rebuilt
    1\nprefix <L>\n` with L the rebuilt ledger's length (D6 rule (g),
    rebuild B10), written by temp name, fsync, rename and directory fsync
    before the ledger's rename; its parser is strict. The rebuild holds,
    for its whole run, the copy-ledger hold, `replicate.lock`,
    `verify.lock` and the archive source's writer lock, each taken without
    waiting. Nothing in mie lists or deletes `damaged/`, and it is outside the layout, so
    `select`, recovery and every walk of the layout never see it. `.mie/`
    is outside the layout, and nothing else in mie writes there.
  - **The hidden directory of a removal**, `.removed-date=YYYY-MM-DD`
    beside the partition on hot (D6 *As implemented*), lies outside the
    layout too: it exists only between the rename and the deletion, or
    after a crash there until the next remove pass deletes it.
  - **The root marker** is the text `mie-root 1\nid <id>\n`: a versioned
    header and one `id` line; the id passes `validate_segment`. The parser
    is strict: exactly that text. The id `hot` is reserved for hot's
    marker. Why reserved: copy-ledger records only ever name copy targets
    (D11, the hot copy never counts), so an operator-chosen hot id would
    carry no information, and a fixed id lets every check recognize hot's
    marker under any spelling of its path.
  - **Records.** One line per record: `<kind> <at_ms> <fields…> <chain>`,
    tokens separated by single spaces, no empty token, `\n` line ends.
    `at_ms` is a canonical decimal UTC epoch millisecond in the raw
    store's event-time range (`0 … 9999-12-31T23:59:59.999Z`, ADR-030),
    supplied by the caller. `chain` is 64 lowercase hex characters. The
    kinds:

    | Kind | Fields after `<kind> <at_ms>` | First written by |
    |---|---|---|
    | `manifest` | the escaped manifest text | the first verified copy; the adoption before its first copy (D10); the replace and the rebuild for a quarantined path without one (#211 W2, Q4) |
    | `copy` | data path, root id | each verified copy; the repair, for a copy it re-verified or replaced (D11) |
    | `removed` | partition directory | hot removal (D6) |
    | `returned` | partition directory | the recall (D6), the hot restore (D11) |
    | `ledger-copy` | root id, prefix length in bytes, prefix SHA-256 | the replicator (D11) |
    | `finding` | root id, code, subject | the verification (D11) |
    | `verify` | root id, ledger prefix length covered, finding count | the verification |
    | `lost` | data path, origin, SHA-256 or `-` | `mie store repair --record-lost` (D11, origin `verify`), the rebuild (D7 step 4) |
    | `hold` | data path, reason | the hot restore, the rebuild (D11) |
    | `hold-cleared` | data path, resolution | the hold resolution (D11); the rebuild, `readmit` (B7′) and `replace` (Q4) |
    | `quarantined` | data path, quarantine id | the *replace* resolution (D11, W2); the rebuild (Q4) |
    | `replaced` | data path, import entry | the importer after the re-import (I3); the rebuild (Q4) |

  - **Field values.** A data path is a sealed data file's relative path
    exactly as the layout writes it, a partition directory is
    `source=…/instrument=…/stream=…/date=YYYY-MM-DD` exactly as the
    layout writes it, and root and quarantine ids pass `validate_segment`.
    An import entry is `<segment>/<name>.import`, the name from
    `[A-Za-z0-9._-]` and not starting with `.`, as the import ledger names
    its files (ADR-034 D4). The closed sets: code `missing size sha256
    manifest copies prefix chain stale entry` (D11 *On a finding*); subject
    a data path, `journal`, `copy-ledger` or `entry:<entry>`; origin
    `ledger journal recovery import verify` (rebuild step 4, the lost-file
    rule); reason `unlisted entry-conflict manifest-conflict` (D11, hot
    restore step 5); resolution `readmit replace`. A pass's findings come
    before its `verify` record and carry the same root and `at_ms`.
  - **Escaping** (the `manifest` field only): `%`, the bytes 0x00–0x20 and
    0x7F are written as `%XX` with uppercase hex; every other byte is
    literal, and any other spelling is refused. Why these bytes: the space
    separates tokens and `\n` ends the record, so both must never appear
    raw in a field, the other control bytes are escaped with them so a line
    never holds a byte a text tool could alter (a tab, a `\r`), and `%` is
    the escape character itself. One spelling per byte keeps the line
    canonical, so the chain hash of a given text is unique. The unescaped
    text must parse as a manifest (ADR-030) and is stored verbatim, never
    re-rendered.
  - **The parser is strict**: a line that the renderer cannot produce is
    corrupt, never skipped. A later step adds a kind only together with an
    edit of this ADR and a golden test, and a format change bumps the
    header's version.
  - **The single-trailing-record rule.** Only one append is in flight at a
    time (the lock), so a crash leaves at most one incomplete record, the
    last. A reader ignores exactly that record: the bytes after the last
    `\n`, if there are any, or otherwise the last line when its chain
    fails while the line before it verifies. Any other chain failure is
    `Integrity` naming the ledger, the record number and its byte offset;
    a line whose chain verifies but whose grammar fails is corrupt and is
    never ignored, since only an appender can have written it. The rule
    cannot tell a torn append from damage at rest in the last record; the
    verification's prefix check against the copies (D11) finds the latter.
  - **The lock file** `<raw_root>/.mie/copy-ledger.lock` is separate from
    the ledger. Why: the rebuild replaces the ledger by a temp file and a
    rename (step 6), and a lock on the ledger's inode would stay on the
    replaced file.
  - **The append protocol.** Refuse a missing ledger (an error, never an
    implicit new one), take the lock, and only then open the ledger. Why
    this order: a whole-run holder (the rebuild) may replace the ledger by
    rename while an append waits for the lock, and a descriptor opened
    before the lock would write the record into the replaced file, where
    no reader ever sees it. Under the lock, read back the header and the
    last three records, and decide before
    writing anything. Either truncate at most the one trailing record
    above and append, or refuse with `Integrity` and leave the file
    byte-identical. Then write the line in one write, fsync, release. Why
    three records: the last two are the ones whose chains the decision
    checks (the trailing record and the line before it, which must
    verify), and the third supplies the chain hash the second-last is
    computed from. A complete record before the last is never truncated.
    Every truncation is reported to the caller, which journals it, as
    structured fields (the truncated bytes and the offset the ledger was
    truncated to): in the append's outcome, or, when the fsync of the
    truncation or the write after it fails (a full hot), in the append's
    error, which carries the truncation next to the failure (#189, #197
    review finding 5). The replication pass hands every truncation to its
    observer before it acts on the append's result: `mie store replicate`
    prints it as a report line of its own, before any `FAIL` line, and `mie
    ingest` maps it to a capture-journal line, `copy_ledger_truncated`
    (the ledger, the truncated bytes and the offset), for the passes of
    its replicator, the remover's appends and the live writer's recalls
    alike. The importer prints a recall's truncation as a report line. The
    standalone command never writes the capture journal (operator, #189
    STOP 1). Why: a second process appending to it while `mie ingest`
    writes it through a buffered writer can land inside a half-flushed
    line, and a torn `run_start` drops that run from `mie replay` (ADR-039
    D2). The cost: a truncation by a manual pass lives in that command's
    output only. Damage
    older than the last three records is not seen by an append; it stays
    in the file for readers and the verification to report.
  - **The whole-run hold** of the rebuild and the hot restore takes the
    lock without waiting and refuses to start when another process holds
    it; its appends go through the held lock.
- **Configuration.** An ordered list `cold_roots` (default empty, the read
  order) in `[paths]` of the ingest and the archive configuration
  (`config.rs`, `Paths` and `ArchivePaths`):
  `cold_roots = [{ path = "…", copy_target = true }, …]`. Unknown keys are
  refused. Both keys are required, because either default fails silently:
  `false` hides a forgotten copy target until a file is short of k copies,
  `true` turns a read-only root into a write target. A non-empty list
  needs at least 2 copy targets (k = 2, D11; Numbers table), no path twice
  and no entry equal to `raw_root`. These comparisons are lexical, never
  resolved through the filesystem. Why: loading the configuration must
  never touch a cold mount, since a hung mount would block the start of
  `mie ingest`. Two spellings of one directory are caught by the markers
  instead: `init-root` refuses the second spelling as non-empty, and the
  replicator refuses two roots with one id. The `[history] archive_config`
  check that both configurations name the same `raw_root` (`config.rs`)
  extends to the same `cold_roots`: the same entries in the same order
  (the read order) with the same flags.
- The journal, the import ledger and the copy ledger stay on hot and never
  move. D11 copies them.
- **A file absent from every root is a loud error** (operator, STOP 1).
  When the hot listing or the copy ledger names a file and no root holds
  it, `read` fails with `Integrity`, naming the file and every root it
  tried (the existing `NotFound` → `Integrity` path in `reader.rs`). The
  file is never treated as an empty partition, a hole or a shorter
  selection.
  - Why: mie does not monitor mount liveness, and an unmounted mount point
    reads as an empty directory. A union built from cold listings could
    not tell an outage from "no data". It would turn the outage into
    ADR-052 holes, which "holes stay holes" then keeps, and it would
    change the dataset version without an error, since ADR-052 prints that
    version but never compares it.
  - This replaces the earlier plan rule that "an unreachable cold root is
    an error", which needed a liveness probe.
- **A missing copy ledger is the same error.** A store with `cold_roots`
  configured requires the copy ledger to exist; it is created by an
  explicit init step, never implicitly. The init step, `mie store init
  --config <ingest config>`, also writes hot's own root marker. It
  refuses, in this order: an empty `cold_roots` (a single-root store needs
  no `.mie/`, so a `.mie/` always means a tiered store); with `[history]`,
  a missing `raw_root`, named with the instruction to create it (the
  check that follows resolves both raw roots on disk), and an archive
  configuration that fails the check above; an existing
  `<raw_root>/.mie`; and a configured cold root that carries a marker or a
  copy-ledger copy, where any read error other than "not found" also
  refuses. A cold marker next to a hot without one always means a hot that
  was initialized and then lost, because `init-root` needs hot's marker
  (D4). `init` writes the marker and a header-only ledger into a staging
  directory of its own (a unique name per call), fsyncs them, and renames
  the directory to `.mie`. Why a directory rename: after a crash there is
  either no `.mie/` or a complete one; separate file renames could leave a
  marker without a ledger, which looks like the degraded start below, or a
  ledger without a marker, which looks like a lost hot. Why a unique
  staging name: two concurrent calls sharing one staging directory could
  each delete or fill the other's files and publish an incomplete `.mie/`;
  with separate directories the first rename wins, the second fails on the
  existing `.mie`, and the winner removes every leftover staging
  directory. The same creation writes a cold root's marker (D4). It prints what it found on each cold root, so an
  operator who expected a restore sees that the mounts are absent. A
  missing ledger makes every union `select` fail with `Integrity`. Why: read as empty, it would drop every removed partition
  from every selection without an error, the failure the previous rule
  exists to prevent. Two cases are told apart by hot's marker:
  - **Hot intact, ledger lost** (the marker is there): the degraded start.
    `mie ingest` still starts and captures: the writer opens only
    hot-window dates (D6), the seed scan reads hot alone (*Seeds* below),
    the warm-up fails into a cold run (ADR-052 D8), and the replicator and
    hot removal stop until the rebuild below. The importer, its dry run
    included, refuses on a missing or unreadable ledger (a chain failure
    before the last record included), before it opens anything, since its
    days can lie outside the window. Why the capture may continue: hot
    still holds every part and the journal, so nothing it writes can
    collide with cold.
  - **Hot lost** (no marker, `cold_roots` configured): `mie ingest` and
    the importer, its dry run included, refuse to start before they open
    anything, and name `mie store init` (a new store) and the hot restore
    (D11, a lost hot: `mie store restore`, and its re-run when `.mie/`
    exists without the marker, an interrupted restore, #195). The check
    reads hot's marker only; with
    `cold_roots` empty it makes no filesystem call. A `raw_root` that
    carries a cold root's marker is refused too. Why: on
    an empty hot the writer would number new parts from zero, the journal
    would start as a new file without the earlier runs, and the seed scan
    would find nothing (the three failures D11's hot restore prevents).
    The init step refuses a hot without a marker when a configured cold
    root already holds a copy-ledger copy, so a lost hot cannot be
    re-initialized as a new store by mistake.
