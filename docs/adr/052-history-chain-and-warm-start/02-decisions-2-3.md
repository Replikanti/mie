# [ADR-052](../052-history-chain-and-warm-start.md), part 2: Decisions 2 and 3: The history chain; Holes and chain seeds

2. **The history chain** (#106 plan D1, D2). One provider yields the
   canonical event sequence, and live ingestion, research and equivalence
   all drive their engine through it.
   - **The archive segment:** `ArchiveReplay` (ADR-039 decision 5) over
     `[origin, cutover)`, with the default streams and the `aggTrades` fold
     (ADR-050).
   - **The live segment:** `LiveReplay` over the journaled runs that
     started at or after the cutover, chained by ADR-039 decision 3. Runs
     that started before the cutover are not part of the chain, and a run
     that started before the cutover and ended after it is refused: the
     cutover must not fall inside a run.
   - **The seam:** the first live run continues after the archive's last
     event through the same zero hold-back buffer that chains runs,
     `HoldBack::after`. Live and archive events never meet in one stream,
     so no stitching or deduplication is needed; this is the only part of
     ADR-039 decision 6 this ADR supersedes.
   - **The cutover** (#106 plan D2, accepted at STOP 1 as a rule): 00:00
     UTC of the first day of continuous production capture, with the
     archive imported through the day before. The concrete date is
     recorded by #106's acceptance, after #99's remaining capture sessions
     (the last one before 2026-10-28). Why a rule and not a date now: the
     day continuous capture starts is not known yet, and the earlier runs
     (the soaks, #99's sessions) have multi-day holes between them that
     must stay out of the canonical state. 00:00 UTC for the same reasons
     as the origin.
   - **The cutover runbook: run 1 is sacrificial** (rehearsal 2026-10-14).
     The rule's two conditions conflict in practice. Binance publishes the
     archive day D-1 during day D, hours after 00:00 UTC (the exact hour
     is measured at #106's acceptance), so "the archive imported through
     the day before" cannot hold at 00:00 UTC of D. But the first chain
     run must start within the first clock hour of D: a whole empty hour
     bar is `Continuity::Break` and resets the volatility features
     (*Consequences*), so a seam with a whole empty hour bar fails
     *Accept when* item 3 for every later handoff. The procedure:
     1. Run 1 starts at 00:00 UTC of D (at or just after it: a run that
        starts before the cutover is cold, decision 8). It is
        *sacrificial*: its warm start runs against an archive with a
        trailing gap (D-1 missing). The trailing gap of the archive
        segment is carried over the seam by the first run's seed gaps
        (`crates/mie-adapter-binance/src/history.rs`, module docs, *Chain
        seeds* and *The archive segment's own trailing gaps*), so its
        records are valid chain data and its seam has no empty hour bar.
        After the D-1 import, a replay's prefix is the complete archive,
        which differs from the one run 1 warmed up on, so `mie
        equivalence` reports run 1 `DIVERGED (warm prefix)`. This is
        expected and no failure: the prefix, not the run's own events, is
        what differs.
     2. After the D-1 import, SIGTERM run 1 and start run 2 at once. Run
        2's prefix is the complete archive plus run 1. The restart leaves
        under one hour of hole, so no whole hour bar is empty
        (*Consequences*).
     - Why this and not a new decision: it adds no rule about the origin
       or the cutover, it resolves how the existing rule is met.
     - Rejected, delaying run 1 until the archive is published: the hours
       between 00:00 UTC and the publication would be a seam with whole
       empty hour bars, which resets `volatility.atr.1h@1` and
       `volatility.regime.1h@1` (the rehearsal's nine empty bars did
       exactly this).
     - Rejected, filling the seam from the archive: live never held that
       state (*Holes stay holes* below, #106 plan D1).
   - **Holes stay holes** (#106 plan D1): the chain is exactly what live
     delivered. The archive never fills a live hole.
   - Rejected, re-basing the chain on the newest archived day at every
     start: each run's chain would differ, and the canonical past would
     change with every import.
   - Rejected, filling live holes from the archive: live never held that
     state, so the skew would return after every hole.
   - Rejected, a 2026-10-01 cutover (the day after the #12 backfill ends):
     it would pull the October soak runs, their multi-day holes and the
     6.7-day archive-to-live hole (2026-09-30 to 2026-10-07 15:50 UTC,
     ADR-031's justification addendum) into the canonical state.
   - **Every request replays from the origin and is restricted
     afterwards** by ADR-039 decision 4: an event is delivered when its
     time lies in the window, a gap counts at its end, and a gap still
     open at the window's end is withheld and listed as trailing. The
     archive segment spans `[origin, cutover)` for every request, even for
     a window that ends before the cutover.
     - Why: only this makes adjacent windows concatenate exactly, and
       makes the "through run k" prefix below a prefix of the windowed
       chain. W3 to W5 rely on both. Events concatenate without exception.
       The trailing list of a window holds the gaps the next window
       delivers that start before the split, with one exception, below.
     - **The exception: the seed gaps of a run the window does not read.**
       A chain run whose extent (its start minus `RUN_MARGIN_MS`) begins at
       or after the window's end is not part of the window's live segment.
       Its seed gaps (decision 3) start at the chain's last event before it,
       inside the window, and end at its first event, after it: the next
       window delivers them, this one does not list them. The same holds
       for the first chain run when the window ends at or before the live
       segment's start. Listing them needs that run's records, since a seed
       gap ends at the run's first event of its series. The window's
       dataset version would then cover the run's files and move when the
       run starts: a closed window's version would change when a later run
       starts capturing, which breaks the rule that it does not (decision 5,
       ADR-039 decision 2). Reading the files without covering them in the
       version would break the version's provenance instead. When the
       window is replayed before that run exists, no replay can list them
       at all. So the trailing list is what the data read for the window
       announces, and nothing delivered depends on it.
     - Rejected, replaying a window from its own start: cheaper, but
       missing-day and fold gaps are then placed "from the window start"
       and the sequencers start without a predecessor, so the gaps at a
       split differ from the union's and W5's two-window drive would
       diverge.
     - Rejected, an archive segment that ends at the window's end when
       that is before the cutover: cheaper for early windows, but its
       missing-day and fold gaps then end at the window's end, while the
       next window delivers them ending at the resumed event, so the gaps
       one window withholds are no longer those the next delivers.
     - The cost: every request replays the whole archive segment (about
       19.2 min per year at r = 1, decision 11), even a short window.
       `--source live|archive` stay for cheap ad-hoc windows.
   - **The live segment starts at the first chain run's start minus
     `RUN_MARGIN_MS`** (300 000 ms) and ends at the window's end. ADR-039
     decision 2 bounds a record's distance from its run's span by 300 s
     (open klines filed at their close, open interest trailing its poll).
     A later start would cut the first run's early records, for example
     open interest trailing its poll, out of the chain. An earlier one
     only adds files of runs outside the chain to the version. A window
     that ends at or before this start has no live segment; the first
     chain run's seed gaps are then the exception above.
   - **The cutover rule reads the journal only.** A run without `run_end`
     ends, for the rule, at its journaled successor's start (ADR-039
     decision 2), and an open run (no successor) ends after any cutover.
     Why: the rule then never depends on the window. Rejected, refusing
     only when the store holds a record of the run at or after the
     cutover: more permissive, but window-dependent, since a window that
     ends before those records would pass while a longer one fails. A
     crashed last run before the cutover therefore blocks that cutover;
     #106's runbook ends that run with `run_end` or picks a later cutover.
   - **Records of runs outside the chain are skipped** wherever the live
     segment reads them. Extents are still computed over every journaled
     run, so a crashed chain run ends at its successor's start even when
     that successor is outside the chain. Why skipping is exact: each run
     had its own pipeline (ADR-039 decision 1), so a run outside the chain
     never affected a chain run. Records of chain runs and of runs the
     journal does not know keep every ADR-039 decision 2 check.
   - **The "through run k" prefix**, for the warm start and its
     equivalence check: the archive segment and every chain run that
     started before k, over `[origin, end + RUN_MARGIN_MS)`, where `end`
     is the ADR-039 decision 2 end of k's predecessor; by that decision
     every record of the predecessor lies inside it, so none is cut. Run
     k and every later run are skipped, never recomputed. For the first
     chain run the prefix is the archive segment alone. A run that started
     before the cutover has no prefix.
   - **The archive's last metrics row** (23:55 of the day before the
     cutover) is ordered at 00:00 of the cutover day (ADR-034 decision 3),
     so the half-open archive segment excludes it. Open interest after the
     archive's last included row reaches the chain only through the live
     poller.
   - **The archive segment's trailing gaps** (missing days at its end, the
     fold's unchecked tail at the cutover) are reported with the segment,
     not delivered as such: the live segment takes over at the seam, and
     the first chain run's seed gaps (decision 3) carry them over it. A
     series with an archive event whose data ends with a trailing gap
     ends, for its chain seed, where that gap starts, so the seed gap
     covers the whole hole up to the run's first event of the series. A
     series the archive segment holds no event of (configured but never
     imported) gets no chain seed, as decision 3 rules for series the
     chain holds no event of: no seed is invented at the origin. Rejected, delivering
     the archive's trailing gap at the seam: it ends at the cutover or at
     the archive's last day, so it either sorts after live events of the
     overlap, turning them late, or stops short of the first live event,
     leaving the bars in between complete. `Funding` has no live stream,
     so its trailing gap stays reported only; no later chain event reads
     across it.

3. **Holes and chain seeds** (#106 plan D1). For runs with a history, each
   stream's seed is the newest event of the same domain stream in the
   chain, archive included, instead of the newest sealed event of the last
   7 days (ADR-032 decision 5). So every hole between runs carries a
   `Disconnected` gap, and the seam carries one per seeded stream.
   - Why: under the 7-day lookback, a pause of more than 7 days gets no
     gap, and the engine would treat the bars across it as complete. A
     chain seed has no window, so every hole is marked.
   - **Where the chain seeds are journaled (W3).** The warm engine's chain
     seeds are journaled in the run's `warm_start` record (decision 6),
     and `run_start` keeps the seeds of the capture's own pipeline, the
     7-day lookback of ADR-032 decision 5, which also seed a cold fallback
     (decision 8). The core receives the run's raw records, not the
     capture pipeline's events, queues them during the warm-up and, at the
     handoff, recomputes them with the chain seeds through the same
     `RunContinuation` (the run's pipeline joined to the prefix by
     `HoldBack::after`) the chained replay recomputes the run with. The
     history chain keeps journaled seeds that reach back at least as far as
     its own (W2, below), so it recomputes a warm run exactly as its engine
     consumed it.
     - Why: a chain seed is the chain's newest event per series, known
       only once the prefix has been replayed, which takes about 19.2 min
       per year of history (decision 11). `run_start` must be durable
       before the first record is sealed (ADR-039 decision 2), and the
       capture starts at once (decision 7), so the chain seeds cannot be in
       `run_start` without making the capture wait. `warm_start` is synced
       before the seeds are used, so a crash after the handoff still leaves
       the seeds of what reached the engine.
     - A warm run's `gap` lines describe the capture's pipeline, which
       keeps journaling gaps, book transitions and checkpoint audits and
       requesting snapshots. What reached the engine is the recompute with
       `warm_start`'s seeds.
     - Rejected, an event queue whose provisional seed-gap starts are
       rewritten at the handoff: the queue would be smaller, but exactness
       would rest on edge cases. A seed gap that the run's own hold-back
       re-times keeps a start clamped against its original end; the order
       of gaps that share an end depends on their start, so rewriting it
       can reorder them; and a stream the chain holds no event of cannot
       be un-seeded after the fact.
     - Rejected, a seeds-only pass over the chain before the capture
       starts: exact, but every start would lose the archive replay's time
       (R = 441.4 s per year, decision 11) of raw data, which decision 7
       rules out.
   - **At the seam, only streams the archive carries are seeded:**
     `Trades` (aggTrades), `Klines` and `OpenInterest` (metrics)
     (`docs/data-availability.md`). `MarkPrice`, `Liquidations` and
     `OrderBook` have no archive dataset, so the chain holds no earlier
     event of theirs: the first live run's first event of each is
     unseeded and yields no gap, as in a first capture on an empty store
     today. That is correct, because their chain history has no hole,
     only a start, and their features stay `WarmingUp` until it (the
     liquidation windows by design, ADR-042). Inventing a seed, for
     example the origin, would put a year-long `Disconnected` gap into the
     canonical state of the mark, liquidation and book features. From the
     first live run on, these streams have chain events and are seeded
     like every other, so every later hole is marked. `Funding` has no
     live stream (ADR-042 decision 4) and needs no seed.
   - **Replay applies the chain seeds** (W2). The history chain
     recomputes every chain run with, per series except the order book,
     the chain's newest event time of the series as its seed, unless the
     run's journaled seed is at or before it, which is then kept. Why:
     runs journaled before the warm start (W3) carry the 7-day lookback,
     whose seed is missing after a longer pause, or comes from a run
     outside the chain that captured after the archive's last event (a
     run before the cutover), so the hole since the chain's last event
     would stay unmarked or partly unmarked. A journaled chain seed equals
     the chain's newest event, so a warm-started run recomputes exactly as
     journaled. A journaled seed of a series the chain holds no event of
     is kept as journaled. The order book keeps its journaled seed: its
     sequencer takes one seed from two streams, `depth` and
     `depthSnapshot` (ADR-038), which this per-stream rule does not
     cover, and the archive carries no book, so the seam never needs it.
     Its chain seed comes with W3's journal: the warm start seeds both
     book streams with the chain's newest order-book event, `warm_start`
     journals it, and the chain keeps it. Rejected, refusing a chain whose seam is unmarked: the
     production cutover follows #99's cold sessions, so every chain would
     be refused until W3.
   - Runs without a history keep the lookback (decision 8).

