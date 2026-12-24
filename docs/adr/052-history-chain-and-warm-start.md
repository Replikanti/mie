# ADR-052: History chain and warm-start from a fixed origin

- Status: proposed
- Date: 2026-10-12

Relation to earlier ADRs: this ADR supersedes ADR-041 decision 4 (the cold
engine as the comparison unit) for warm-started runs, ADR-039 decision 6
(one source per replay) for the history chain, and ADR-032 decision 5's
7-day seed lookback for runs with a history. Each keeps its status line
until the PR that changes the behaviour: ADR-039 in W2 (#116), ADR-032 in
W3 (#117) and ADR-041 in W4 (#118). W5 (#119) edits ADR-040 (`proposed`)
decisions 6, 7, 9 and 10 in place. ADR-041's *What the run cannot cover* says
"105 minutes at 15m"; that is the upper bound, true only for a start on a
15m boundary (decision 12). It is accepted text, so it stays as it is and
the correction lives here.

The decisions record the #106 decomposition plan
(<https://github.com/Replikanti/mie/issues/106#issuecomment-6123180013>),
whose decisions D1–D8 were accepted at its STOP 1. Each decision below names
the plan decision it records, as "(#106 plan Dn)", so that the sub-issues'
"plan Dn" references stay resolvable.

| Part | Holds |
|---|---|
| [2](052-history-chain-and-warm-start/02-decisions-2-3.md) | Decisions 2 and 3: The history chain; Holes and chain seeds |
| [3](052-history-chain-and-warm-start/03-decisions-9-10.md) | Decisions 9 and 10: The equivalence unit for warm-started runs; Research: `research.replay_summary@2` behind `--source history` |
| [4](052-history-chain-and-warm-start/04-decisions-11-13.md) | Decisions 11 to 13: The startup cost per segment; Debt 1: the engine snapshot (option D), with a trigger; Debt 2: one live run in memory |
| [5](052-history-chain-and-warm-start/05-numbers.md) | Numbers and where they come from |

## Context

**The research/live skew** (#95, section *Research/live skew*). `mie ingest`
starts a fresh `MarketStateEngine` for every run (ADR-041 Context), while
research replays a window from its first event. Research therefore sees
memory that production never holds:

- Levels that stay unswept far into the past. At the end of the 12-month
  window, 1.80 % of the 15m levels were still unswept, 4.03 % of 1h, 8.43 %
  of 4h and 14.47 % of 1d (#80). The `@1` cap barely binds on 4h and never
  on 1d (21 and 0 active evictions in the year, #95 S5), so the skew
  already exists under `@1`.
- Features that stay cold for days after every restart. ADR-041's *What
  the run cannot cover* lists them: `volatility.atr.1h@1` (14 hourly bars),
  `volatility.regime.1h@1` (214 hourly samples, about 8.9 days), the 5-day
  and 7-day volume composites, structure on 1h, 4h and 1d (7 h, 28 h and
  7 days), `derivatives.funding.settled@1` and
  `location.auction.prior_day@1`.
- `structure.levels.<tf>@2` (`until_swept`, #95) extends the unbounded
  memory to 15m and 1h, where most levels are.

ADR-041 named the gap in its Consequences: "A replay window spanning
restarts still cannot be compared with live state; that would need
warm-starting the live engine from history."

**Option A, decided at #95 STOP 1** (#95 plan D7): live and research both
drive their engine from one fixed history origin, so at any instant t both
hold the state of one chain over the same records. The skew is gone for
every feature, not only structure, nothing is approximated, and there is
still one domain path (ADR-019). The rejected options B, C and E and the
deferred option D are under *Alternatives considered*.

## Decision

1. **The origin is 2025-10-01 00:00 UTC.**
   - Why this day: it is the first day of the #12 archive backfill
     (ADR-034 Acceptance, `docs/data-availability.md`), so the earliest data
     the store holds. Every full-year measurement on record (#80, #94, #96)
     starts there, so those runs already computed the canonical state.
   - Why 00:00 UTC: every bar timeframe divides a day and is epoch-aligned
     (ADR-031 decision 1), archive files are daily (ADR-034) and raw-store
     partitions are UTC dates (ADR-030 decision 4). An origin at midnight
     therefore never splits a bar, an archive file or a partition.
   - Rejected, an earlier origin: there is no data before it.
   - Rejected, a later origin: it discards stored history and reopens the
     skew for the levels confirmed before it.
   - Moving the origin needs a new ADR, because it changes the canonical
     state of every result recorded against it.

Part 2, moved unchanged: [Decisions 2 and 3: The history chain; Holes and chain seeds](052-history-chain-and-warm-start/02-decisions-2-3.md).

4. **Uncrossable holes and the effective origin** (#106 plan D8). A hole
   is uncrossable exactly when the domain rejects the first trades-stream
   event after it for closing more than `MAX_BARS_PER_EVENT` one-minute
   bars (`BarError::TooManyBars`, reported by the engine as
   `StateError::TimeJump`; ADR-031 decision 11). The chain's *effective
   origin* then moves to the end of the latest such hole: the chain
   restarts a fresh engine at the first event after it, as ADR-031
   decision 11's recovery prescribes ("replayed as two runs, each from a
   fresh engine"). The effective origin is journaled (decision 6).
   - Why the domain's bound: the chain and the engine then share one
     bound instead of a duration derived a second time. A warm engine
     cannot cross such a hole anyway: a rejected event leaves the
     developing bar, and so the jump, unchanged, so every later
     trades-stream event would be rejected too.
   - Rejected, a cold start after an uncrossable hole: a single
     month-long outage would disable the warm-start at every later start.
   - **Where the rule lives:** `mie_app::drive_chain`, the drive of every
     chain consumer. When the engine returns `StateError::TimeJump`, it is
     replaced by a fresh engine with the same feature set, which then
     applies the event; any other rejection is counted as before. The
     effective origin is the time of that event, the first after the hole
     (for an archive hole, the end of the resuming `MissingData` gap). The
     provider's sequence is unchanged.
   - Rejected, detecting holes in the provider: it would need a second
     derivation of the bar arithmetic; it cannot restart an engine it does
     not own; and moving its start needs the latest hole before the first
     event, so a second pass or a pre-scan of the sealed-file manifests,
     which is exact for archive files but not for holes between live runs,
     whose edges are known only after the recompute.
   - Consequence: the effective origin a report prints is that of its
     drive. A window that starts after a hole drives a fresh engine from
     its first event and does not see that hole; only a drive from the
     origin (the warm-up, the experiment prefix) sees every restart.

5. **The chain's dataset version** covers both segments' selections: the
   archive files `ArchiveReplay` selects and the live files of the chained
   runs. An archive correction (#102, ADR-050) therefore changes it
   visibly, and so does a newly sealed run.
   - **Encoding 1:** the lowercase hex SHA-256 of the text

     ```text
     mie-history-chain-dataset 1
     origin <ms>
     cutover <ms>
     archive <archive segment version>
     live <live segment version, or - without a live segment>
     ```

     with every line ending in `\n`. A change to the text is a new
     encoding.
   - Why a hash over the segments' versions: each already identifies its
     selection (ADR-039 decisions 2 and 5), so the chain's version is a
     function of the two selections alone, and it needs no selection rule
     of its own. A closed window therefore keeps its version while a later
     run goes on capturing, once that run has sealed past the window's end
     plus `RUN_MARGIN_MS` (ADR-039 decision 2). The origin and the cutover
     are in the text because the same files make another chain under
     another cutover.

6. **Configuration and journal.**
   - `[history]` in the ingest configuration: `origin` and `cutover` as
     UTC dates (00:00 UTC is implied, decision 1), plus the path of the
     archive configuration. Unknown keys are rejected, as elsewhere.
     - The keys are `origin`, `cutover` and `archive_config`. Both dates
       accept `YYYY-MM-DD` only, so a time of day is rejected, and the
       origin must be before the cutover.
     - The archive configuration must name the same raw root (compared
       after resolving both paths) and the same symbol: both segments are
       read from one store, for one instrument, and the chain's version
       covers one selection of it. It is loaded when the chain is used, so
       parsing the ingest configuration stays text-only.
     - The origin is configurable, not pinned to 2025-10-01 in code:
       fixtures need other dates, and decision 1 binds production. W3
       journals it with every run. Rejected, refusing any other origin at
       validation: no fixture could build a chain.
   - `[history]` also holds `max_run_records`, the memory guard's limit
     (decision 13): an optional integer above 0 with no default. Only
     `mie ingest` reads it; `mie replay` and `mie experiment` ignore it.
   - `run_start` gains `history_origin_ms` and `history_cutover_ms` (null
     without `[history]`). They are comparability keys, like those ADR-041
     decision 3 added, not pipeline parameters: ADR-032 decision 4 is
     unchanged, and its seeds stay those of the capture's pipeline
     (decision 3).
   - A new `warm_start` journal record, one per run, written by `mie
     ingest`. A warm run's holds `warm: true` and:
     - `origin_ms`, `effective_origin_ms` (ms, or null without a restart
       in the prefix) and `cutover_ms`;
     - the prefix's `prefix_dataset` (64 hex), `prefix_last_event_ms` (the
       warm engine's `as_of`, or null), `prefix_events` and
       `prefix_event_hash` (16 hex), its event-stream hash (ADR-039
       decision 7), and `prefix_rejections`;
     - `handoff_state_hash` (16 hex), the state hash at the handoff
       (ADR-041 decision 1);
     - `seeds` (raw stream → ms), the chain seeds the run's records are
       recomputed with (decision 3);
     - the queue's high-water (decision 7), `queue_high_water` in records
       and `queue_high_water_bytes` in payload bytes;
     - `warming_up`: the ids of ADR-041's long-warm-up features still
       `WarmingUp` at the handoff: `volatility.atr.1h@1`,
       `volatility.regime.1h@1`, both volume composites,
       `structure.swing` and `structure.levels` at 15m, 1h, 4h and 1d,
       `derivatives.funding.settled@1` and
       `location.auction.prior_day@1`.

     A cold run's holds `warm: false`, `cold` (`no-history`,
     `before-cutover` or `warm-up-failed`, decision 8), `error` (text, or
     null) and, with `[history]`, `origin_ms` and `cutover_ms`.
   - A new `warm_ready` record holds `ready_after_ms`: the wall time from
     `run_start` until the warm engine has applied the queue, the moment it
     is current (decision 12's trigger). It is its own record because
     `warm_start` must be durable before its seeds are used, at the
     handoff, while the queue drains later. Rejected, one `warm_start`
     after the drain: the seeds would stay unjournaled while the queue
     drains.
   - A new `chain_restart` record holds `time`, one per uncrossable hole in
     the run's live part (decision 4). It is written and synced when the
     restart happens, before the checkpoints that follow it, so a capture
     failure or a crash later in the run does not lose it.
     `mie_app::equivalence::drive_chain_checkpointed` reports each restart
     as it happens for that.
     Rejected, writing the restarts when the drive returns: a drive that
     ends in a provider failure returns no restarts, and a crash writes
     nothing.
   - A second or malformed `warm_start` of a run is a journal error, as a
     second `run_end` is.

7. **The warm-up runs concurrently with the capture** (#106 plan D3). The
   capture starts at once. The warm-up replays the chain through the
   current run's predecessor on its own thread, while the core drains the
   live provider into an in-memory queue. The queue holds the run's raw
   records, in `receive_seq` order, not events: their seeds are known only
   at the handoff (decision 3). At the handoff the queue, then the live
   records, are recomputed by the run's `RunContinuation`, the same one the
   chained replay uses: the run's pipeline with the chain seeds, joined to
   the prefix through the chain's zero hold-back `HoldBack`. A
   fast-restart overlap therefore becomes a `LateEvent` gap or re-timed
   open interest, as in the chained replay (ADR-039 decision 3), never an
   engine `OutOfOrder`. The live part drives the warm engine through
   `mie_app::equivalence::drive_chain_checkpointed`, a chain consumer's
   drive (decision 4) with a fresh checkpoint recorder, so checkpoint
   ordinals count the run's own events (ADR-041 decision 3).
   - The core checks after every record whether the warm-up has finished,
     so the handoff waits for at most the next record. The capture's own
     pipeline keeps running for the journal, the snapshot requests and the
     book audit; the core-channel gauge and ADR-041's 0 ms blocked-time
     gate are unchanged.
   - Rejected, warming up before the capture: each restart would lose the
     warm-up's duration of raw data (about 19.2 min per year of history,
     decision 11), and after the cutover no archive fills that hole.
   - Rejected, buffering in the core channel: its 65 536 slots last about
     27 s at the year's peak arrival rate (ADR-026, table below). After
     that the capture thread blocks, which ADR-041's 0 ms blocked-time gate
     forbids.
   - The queue's memory grows with the warm-up time times the arrival
     rate; `warm_start` records its high-water in records and in payload
     bytes, and #106 records both (*Consequences*).

8. **Absence and failure give a cold run** (#106 plan D4). `[history]` is
   optional. A configuration without it, a run started before the
   cutover, or a failing warm-up all capture as today, with a cold engine.
   The `warm_start` record says which, and equivalence compares such a run
   under ADR-041 decision 4. The capture never waits for the warm-up and
   never stops because of it.
   - The reasons: `no-history`; `before-cutover` (the run's `run_start`
     time is before the cutover, the history chain's own rule); and
     `warm-up-failed`, with the error: the chain refuses its bounds or
     runs (decision 2), the replay fails, the warm-up thread panics, the
     memory guard refuses (decision 13), the queue passes its limit
     (decision 13; the core cancels the warm-up and does not wait for it,
     so it keeps draining the capture), or the run ends before the warm-up
     finishes (the core cancels it at the next prefix event, so a shutdown
     waits for at most one run's load).
   - A `warm-up-failed` run's core drives a fresh engine over the queue,
     then the live records, through a `RunContinuation` without a join,
     seeded with `run_start`'s seeds: exactly what the capture's own
     pipeline delivers, so ADR-041 decision 4's cold unit still holds.
   - Why: #99's measurement configuration and every existing fixture keep
     working unchanged, and a broken prefix never costs raw data.
   - Rejected, a mandatory `[history]` that refuses to start: raw data is
     lost whenever the prefix cannot be replayed.

Part 3, moved unchanged: [Decisions 9 and 10: The equivalence unit for warm-started runs; Research: `research.replay_summary@2` behind `--source history`](052-history-chain-and-warm-start/03-decisions-9-10.md).

Part 4, moved unchanged: [Decisions 11 to 13: The startup cost per segment; Debt 1: the engine snapshot (option D), with a trigger; Debt 2: one live run in memory](052-history-chain-and-warm-start/04-decisions-11-13.md).

Part 5, moved unchanged: [Numbers and where they come from](052-history-chain-and-warm-start/05-numbers.md).

## Consequences

- Every experiment on the chain replays its prefix and reads the archive
  twice: about 26.6 min per year of history at r = 1, a forecast that
  #106's acceptance measures (decision 10), plus the live segment's
  measured rate.
- Every equivalence check of warm-started runs replays the chain once per
  invocation, through the last comparable warm run selected: about 19.2
  min per year of history at r = 1 (decision 11). An invocation that
  selects no comparable warm run builds no chain.
- A correction of archive days before the cutover (#102, ADR-050) changes
  the canonical state. Older warm runs then report `DIVERGED (warm
  prefix)`, with the changed dataset version printed next to the journaled
  one.
- For warm runs, live now covers what ADR-041's *What the run cannot
  cover* lists, except `derivatives.funding.settled@1`, which stays
  archive-only (no live settlement event, ADR-042 decision 4): the
  long-warm-up features are `Ready` at the handoff, and #106's acceptance
  shows it. For volatility this holds only under the limitation in the next
  bullet.
- **Volatility memory survives only while the chain has no empty hour
  bar** (rehearsal 2026-10-14, #106 comment 6170357925). An hour bar with
  no trades and incomplete coverage is `Continuity::Break`
  (`crates/mie-domain/src/volatility.rs`, `Continuity::of`), and
  `VolatilitySeries::push` answers it with a fresh series: it resets
  `volatility.atr.1h@1` (14 hourly bars, `ATR_LENGTH`) and
  `volatility.regime.1h@1` (214 hourly samples, `REGIME_WARM_UP`, about
  8.9 days). So the warm start carries volatility memory into live only
  while the chain has no empty hour bar within that horizon (14 h for the
  ATR, about 8.9 days for the regime); an outage that leaves a whole clock
  hour without data (any outage of 2 h or more, and one between 1 h and
  2 h depending on its alignment to the hour) equals a cold start for
  volatility. The rehearsal saw it: its seam held nine empty hour bars
  (00:00 to 09:50 UTC), run 1's handoff precedes the seam and showed
  `Ready`, and run 2's handoff, with the seam in its prefix, showed both
  features `WarmingUp`.
  - **Accepted as a limitation.** Reason: bridging an empty bar would
    invent a true range, and raw data is the source of truth (invariant
    4); and filling the hour from the archive is rejected by decision 2
    (*Holes stay holes*, #106 plan D1). A restart under one hour never
    leaves a whole clock hour empty, so it keeps the memory.
  - **Operational mitigation:** restarts under one hour, and the cutover
    runbook of decision 2 (the first chain run within the first clock
    hour of the cutover day).
  - **Revisit trigger:** when #24 consumes the regime and production shows
    a material share of time in `WarmingUp` after outages. A change
    (bridging an empty bar, instead of breaking) would be an ADR-033
    decision, not part of #106 or this ADR.
- During the warm-up the live engine is current for no feature, including
  those a cold engine has `Ready` within minutes: bars, flow and the
  UTC-day VWAP. #95's *Limits* left this point to W. No consumer of live
  state exists yet (#24, #38), and `ready_after_ms` measures the delay.
- The queue's memory grows with the warm-up time times the arrival rate,
  about 2.79 M items for a one-year warm-up at the year's peak rate (table
  above). Each item is a raw record (its payload bytes plus the capture
  envelope), not a decoded event, so it is larger than a core-channel
  slot; no size is assumed here. `warm_start` records the high-water in
  records and payload bytes (the envelope is not counted), and #106
  measures the bytes. The queue shares the guard's budget (decision 13): a
  history long enough to fill it at the run's arrival rate makes every
  start cold, which `warm_start` records, until #106's value, or the
  engine snapshot (decision 12), moves the bound.

## Alternatives considered

- **(B) Restart-aware research replays**, which reset the engine where
  live restarted or on a fixed cadence (#95). Rejected: restarts are
  operational events with no schedule; the archive part of the history has
  no runs to copy; a cadence would be a number with no source; and it
  closes the gap by making research as poor as a restarted engine instead
  of making production complete.
- **(C) Bound the memory with a TTL or a horizon H** (#95). Rejected: it
  reverses #95's D1, since its R2 result would depend on next year's path,
  the argument that rejected a TTL; and a restarted live engine would
  still need H of uptime to converge.
- **(D) Warm-start from a persisted engine snapshot** (#95). Deferred, not
  rejected: its startup time is constant, but it needs a versioned
  encoding of every internal tracker, which ADR-041 decision 1 kept out of
  every contract, and any tracker change invalidates every snapshot, which
  then falls back to (A). It is the optimisation of (A) and becomes due
  when decision 12's trigger fires.
- **(E) Record the window with each experiment (#29).** Rejected: it
  documents the skew and does not remove it.
- **Re-basing the chain on the newest archived day** — decision 2: each
  run's chain would differ, and the canonical past would change with every
  import.
- **Filling live holes from the archive** — decision 2: live never held
  that state.
- **A 2026-10-01 cutover** — decision 2: the October soak holes and the
  6.7-day seam would enter the canonical state.
- **Warming up before the capture** — decision 7: the restart gap grows by
  the warm-up time, unrecoverable after the cutover.
- **Buffering in the core channel** — decision 7: about 27 s at the peak
  rate, then a blocked capture thread.
- **A mandatory `[history]`** — decision 8: raw data lost whenever the
  prefix cannot be replayed.
- **Changing `@1` in place** — decision 10: voids ADR-040's pending
  acceptance run.
- **One replay of `[origin, sample end)`, split at the sample start in the
  app** — decision 10: re-derives ADR-039 decision 4's window rule in the
  app, and takes `data` from the union's version.
- **`@2` results keyed without the engine** — decision 10: after any
  catalog change or encoding bump, the never-replaced key blocks the
  experiment for good.
- **An engine of only the spec's features** — decision 10: the engine
  computes all of `catalog::CURRENT`, and research would run a
  configuration live never runs.
- **Keeping the 105 min trigger** — decision 12: a regression for a start
  late in a 15m bar.
- **A streaming per-run recompute now** — decision 13: before its limit is
  known.
- **A cold start after an uncrossable hole** — decision 4: one month-long
  outage would disable the warm-start for good.
- **Equivalence: the chain through each warm run's predecessor, replayed
  per run** — decision 9: N replays from the origin, about 19.2 min per
  year of history each (decision 11), where one pass serves them all.
- **Equivalence: recomputing a warm run with `LiveReplay::run_replay`
  joined to the prefix's tail** — decision 9: the harness would re-derive
  the chain's per-run seeds and join for every chain run between two warm
  runs (cold, crashed or not selected), a second implementation of
  decision 3.
- **Equivalence: splitting the pass by the journaled counts
  (`prefix_events`, `run_end.events`)** — decision 9: a recompute with
  extra trailing events would be cut at the journaled count and pass. The
  split follows the adapter's attribution of each event instead.
- **Equivalence: comparing the prefix dataset versions** — decision 9: a
  restart whose first records lie within 300 000 ms of its predecessor's
  end would be `DIVERGED` without a data change.
- **Equivalence: another chain as `DIVERGED (warm prefix)`** — decision
  9: another origin or cutover is another dataset, which the run was never
  meant to match; `NOT COMPARABLE` says so, as an encoding mismatch does.

## Accept when

#106's acceptance run, by the main session, passes this coverage list (a
coverage list, as in ADR-041, not a duration):

1. The archive is imported through the day before the cutover, and the
   production configuration carries `[history]`. No archive date is
   missing for `aggTrades` and `klines` through the day before the cutover
   (checked by listing the store's dates, not assumed: the rehearsal found
   2026-10-01 to 2026-10-07 missing in the store, which reset volatility
   and discarded a first attempt).
2. The cutover runbook of decision 2: run 1 is the sacrificial run at
   00:00 UTC of the cutover day. After it, two warm-started runs, runs 2
   and 3: run 2 starts at once after run 1's SIGTERM following the D-1
   import, and run 3 after a SIGTERM of run 2, so its prefix contains run
   2. `mie equivalence` reports runs 2 and 3 `EQUIVALENT` with state
   compared, and a second invocation prints identical bytes. Run 1
   reports `DIVERGED (warm prefix)` by design (decision 2). A journaled
   `prefix_dataset` that differs from the replay's is expected for a fast
   restart (decision 9).
3. At the handoffs of runs 2 and 3, `warm_start` shows ADR-041's
   long-warm-up features `Ready`: `volatility.atr.1h@1`,
   `volatility.regime.1h@1`, both volume composites, 4h and 1d structure,
   and `location.auction.prior_day@1`. A cold run cannot show this, so it
   is the evidence that the warm-start carries memory into live. Reachable:
   the archive segment alone spans about a year, far beyond the longest
   warm-up (8.9 days), provided the seam and the restarts leave no whole
   empty hour bar (*Consequences*).
4. 0 ms blocked in every `stats` record of every run of the procedure, the
   warm-up included. ADR-041's hard gate applies because the warm-up adds a
   replay thread beside the capture.
5. `ready_after_ms`, peak memory, queue high-water and the per-segment
   rates go into the Acceptance section, with decision 12's fire estimate
   updated, replacing the rehearsal values of decisions 10 to 12 and the
   Numbers table. If `ready_after_ms` already exceeds 90 min, the snapshot
   issue is filed then.
6. A `--source history` experiment on a sample after the cutover prints
   `recorded`, then `reproduced`, and the result file's SHA-256 is
   unchanged. The wall time of both runs, with the prefix's archive and
   live days, goes into the Acceptance section and replaces decision 10's
   forecast in the Numbers table.
7. The results are posted on #106, and this ADR is flipped to `accepted`.

Two values are written into the Acceptance section with it:

- the concrete cutover date (decision 2);
- debt 2's trigger value (decision 13): `N_max`, the host memory left to
  the warm-up ÷ the bytes per record from an offline `LiveReplay` of the
  longest journaled run on record, each with its source, and the run
  length it allows at 2.40 M records per 24 h (or the largest per-day rate
  of #106's runs, if higher). Reachable without a 24 h run.
