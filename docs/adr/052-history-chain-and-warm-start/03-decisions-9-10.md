# [ADR-052](../052-history-chain-and-warm-start.md), part 3: Decisions 9 and 10: The equivalence unit for warm-started runs; Research: `research.replay_summary@2` behind `--source history`

9. **The equivalence unit for warm-started runs** (supersedes ADR-041
   decision 4 for them).
   - **The unit.** A run whose `warm_start` is warm is compared against
     the chain through its predecessor: the prefix's event-stream hash
     and the handoff state hash are checked against `warm_start`, then
     the run's own events drive the same engine, with a fresh checkpoint
     recorder, and the checkpoints and the `run_end` totals are compared
     as ADR-041 decision 4 does. Ordinals and event hashes stay per run
     (ADR-041 decision 3).
   - **The run's own events are the chain's recompute of the run**:
     decision 3's chain seeds, joined to the prefix through ADR-039
     decision 3's zero hold-back `HoldBack`. Decision 7 made that
     recompute the live core's input, so `EQUIVALENT` means live = chain
     = what `mie replay --source history` delivers.
   - **One pass.** One invocation replays the chain once, from the origin
     to the end of the last comparable warm run (`HistoryChain::to_end_of`,
     the chain through a run, which is `before_run` of its successor). The
     stream is split at run boundaries by the run whose recompute
     delivered each event (`HistoryChainStream::run_of_last_event`). Each
     warm run's prefix is every part before it, so the pass also crosses
     the chain runs between two warm runs (cold, crashed or not selected)
     exactly as each warm-up did. The run's own part is driven even after
     a prefix mismatch, so the pass stays on the chain.
   - **Comparability.** Before any replay, a warm run needs ADR-041's keys
     (a clean `run_end`, checkpoints, this binary's encodings) and the
     configured `[history]` with the origin and cutover its `warm_start`
     journaled. A run without `[history]` in the configuration, or under
     another origin or cutover, is `NOT COMPARABLE`, naming both chains,
     as an encoding mismatch is: another chain is another dataset, not a
     divergence. Under another feature set the prefix's events are
     compared, not its state, and the run's part as ADR-041 compares such
     a run: `EVENTS EQUIVALENT, STATE NOT COMPARABLE`.
   - **Precedence:** the checks above; `DIVERGED (warm prefix)`; the first
     divergent checkpoint; a `run_end` total; nothing compared (no
     checkpoint); else `EQUIVALENT` or `EVENTS EQUIVALENT, STATE NOT
     COMPARABLE`. A failure of the chain makes the warm run it reaches and
     every later one `NOT COMPARABLE`. A chain run that fails to load
     (`HistoryChainStream::failed_run`) is charged to the first warm run at
     or after it, never to an earlier one: every event before the failed
     run was delivered, so an earlier warm run's verdict is the one a pass
     ending with it gives, whichever later runs are selected.
   - **The report.** After the encodings, when a pass ran, one line
     `history origin <ms> cutover <ms>: one pass through run <id>`. A warm
     run's line carries its replayed prefix events, the chain's records,
     events and rejections of the run, its checkpoints and the current
     prefix dataset version. `DIVERGED (warm prefix)` says whether the
     delivered events or only the handoff state differ, and prints the
     events, the event hash, the state hash and the dataset version,
     journaled (live) against current (replay). Cold runs print as ADR-041
     prints them.
   - **The dataset version is printed, never compared.** It lets a data
     change (decision 5) be told from a determinism failure, but it is no
     verdict: `warm_start` journals the prefix's version when the warm-up
     starts, while the run itself is still capturing. The prefix's
     selection ends at the predecessor's end plus `RUN_MARGIN_MS`
     (300 000 ms, ADR-039 decision 2). The current version differs from
     the journaled one, without any data change, once the run has sealed a
     file whose earliest event time lies before that end plus 300 000 ms:
     the file then falls inside the prefix's selection (decision 5: a
     window's version is stable only once later runs have sealed past its
     end plus the margin). What decides is the event time of the run's
     earliest records, not when the run starts or when a record is
     received: a restart 299 s after the predecessor's end keeps the
     version when its earliest event time is 2 s after its start, and
     moves it when that record is an open-interest sample stamped before
     its start. ADR-039 decision 2 puts a run's records at most 300 000 ms before its
     start, so the version can move only for a run that starts less than
     600 000 ms after its predecessor's end, and never for one at or above
     it, as long as that premise holds; the replay does not check it for
     records inside the files it reads. The adapter's tests pin one case on
     each side: a run that starts 60 s after the predecessor's end with its
     first record 1 s later moves the version while the prefix's events
     stay identical; one that starts 10 min after it keeps both.
     The rehearsal (2026-10-14, #106 comment 6170357925) observed it on
     its fast restart: run 2 started 4 s after run 1 ended and journaled
     `prefix_dataset 6e6f88cf…`, while `mie equivalence` later printed
     `22d320d8…` for the same prefix. Run 1's extent includes
     `RUN_MARGIN_MS`, and the files run 2 sealed after its warm start fall
     into the prefix's selection. The event and state hashes match, so the
     result stays `EQUIVALENT`. A fast restart's journaled
     `prefix_dataset` is therefore not the version a later replay reports,
     and the acceptance run's report notes it.
     Comparing the versions would mark a fast restart `DIVERGED` whenever
     its first records come within the margin, #106's SIGTERM restart
     included. A version that excluded the run's
     own files would change decision 5 and W3's journal.
   - ADR-041 decisions 1–3 and 5 are unchanged, and runs without a warm
     start keep the cold unit.
   - Why: a warm run's state includes its prefix, so a cold recompute of
     the run alone diverges from it at the first checkpoint by design.

10. **Research: `research.replay_summary@2` behind `--source history`**
    (#106 plan D5).
    - `@2` drives `[origin, sample start)` without evaluating it, then the
      sample as `@1` does.
    - Its new outcome kind (result text v1 allows a new tag, ADR-040
      decision 6) adds the origin, the effective origin, the cutover, the
      prefix's dataset version, event-stream hash and rejections, and the
      state hashes at the sample's start and end.
    - Spec text v1 and the meaning of `data` (the sample's dataset
      version, ADR-040 decision 5) are unchanged.
    - `@1` and its `--source archive|live` path stay unchanged, so ADR-040's
      pending acceptance run stays valid. `@1` reads no Market State, so a
      prefix changes nothing it records. Every later pipeline that reads
      state (#30 onwards) runs on the chain.
    - Rejected, changing `@1` in place: it would void ADR-040's pending
      acceptance run, for the same reason W waited for #13 before changing
      ADR-041's comparison unit.
    - **The outcome kind** is `history-replay-summary`. Its lines, in this
      order, follow the `outcome` line: `origin <ms>`,
      `effective-origin <ms|->`, `cutover <ms>`, `prefix-data <64 hex|->`,
      `prefix-stream <events>:<16 hex>`, `prefix-rejections <n>`,
      `engine-features <16 hex>`, `state-encoding <n>`,
      `state-start <16 hex>`, `stream <events>:<16 hex>`, `rejections <n>`
      and `state-end <16 hex>`. `-` means no restart, or an empty prefix.
      The `replay-summary` lines of `@1` do not change (ADR-040 decision 6).
    - **The run order.** `mie experiment run --source history --config
      <ingest config>` builds the chain and passes its origin and cutover
      to `mie_app::ExperimentService::on_chain`, so the core stays pure. A
      run makes two requests to the chain: it opens the sample and checks
      `data` (`DataVersionMismatch`) before anything is driven, then drives
      `[origin, sample start)` through `mie_app::drive_chain`, takes
      `state-start`, and drives the sample into the same engine through
      `drive_chain`. The two windows are adjacent, so the two drives are the
      union's drive (W2 pins it:
      `two_adjacent_history_windows_drive_one_engine_to_the_union_state`).
      A sample that starts at the origin has an empty prefix: no replay is
      opened, because the adapters refuse an empty window, and the result
      records `prefix-data -`, the empty stream's hash and 0 rejections. A
      sample that starts before the origin has no prefix window and fails
      with `SampleBeforeOrigin`, before any replay.
    - **The effective origin** is the last restart of either drive
      (decision 4): the origin of the state at the sample's end. `@1` and
      `@2` treat an uncrossable hole inside the sample differently: `@1`
      counts the event after it as a rejection, while `@2` restarts the
      engine there, as every consumer of the chain does.
    - **A changed prefix gives `DataVersionMismatch`** on the real chain,
      not `Diverged`: the sample's dataset version already covers the
      prefix, because the chain's version holds the archive segment over
      `[origin, cutover)` and the live segment from `L0` (decision 5). So
      `Diverged` is left for the same version with another result: a
      determinism failure.
    - **The engine joins the result key.** The engine computes every family
      of `catalog::CURRENT` (`MarketStateEngine::with_features` refuses a
      set that omits a current id, `UnsupportedFeatureSet::Missing`), so
      `state-start` and `state-end` cover the whole catalog, and every
      catalog change (#95 S3's flip is next) or `STATE_HASH_ENCODING` bump
      changes them. Keyed by experiment and pipeline alone, the store, which
      never replaces a key (ADR-040 decisions 6 and 8), would then block
      the experiment under `@2` for good, and its stored result would name
      a build that no longer exists, against invariant 4 (derived results
      reproducible from versioned raw data plus versioned definitions).
      - Shape: the key is `(experiment id, pipeline id@N, engine)`, with
        the engine `(feature-set version, state-hash encoding)`: exactly
        the pair that makes two state hashes comparable (ADR-041;
        `crates/mie-domain/src/state_hash.rs`, *Versioning*). A result's
        key is read from its own text (`engine-features`,
        `state-encoding`), so the store's check that a file sits at its own
        key's path still holds.
      - Name: `<pipeline id>@<N>-<feature-set 16 hex>-<state encoding>`,
        for example `research.replay_summary@2-0123456789abcdef-1`, in the
        experiment's directory (ADR-040 decision 9). A pipeline id holds no
        `-`, so the name splits at its first `-`; only canonical names are
        keys. `@1` results carry no engine, and their names, paths and
        texts do not change.
      - A build with another engine prints `recorded <new key>`, and the
        old result stays as the record of its build, reproducible by any
        build with that engine. No check runs across engine keys: `data`
        already pins the raw data, and `@1` reproduces the stream.
      - Within one key a different result is `Diverged`: a determinism
        failure, or a definition change without a version bump (an ADR-029
        breach). Both must fail.
      - Rejected, the key without the engine and a `StateNotComparable`
        error for a run under another engine: the error is permanent,
        because the store never replaces a key, so after #95 S3's flip no
        `@2` experiment could be recorded again.
      - Rejected, the feature-set version alone in the key: the same
        permanent block at every `STATE_HASH_ENCODING` bump.
      - Rejected, an engine of only the spec's features: the engine cannot
        run it (`Missing` above), and making families optional is engine
        work far beyond W5. Research would then run an engine configuration
        live never runs, whose parity ADR-041's harness does not cover,
        which reopens the skew this ADR removes; and an encoding bump would
        still block the key.
      - Rejected, a pipeline version bump per catalog change: `@N` names
        the pipeline's code. Every feature PR would have to remember it, and
        a forgotten bump re-creates the blocked key.
    - **Rejected, one replay of `[origin, sample end)` split at the sample
      start inside the app.** It saves one archive read (441.4 s per year,
      decision 11), but it re-derives ADR-039 decision 4's window rule (a
      gap counts at its end; trailing gaps) in the app while the rule lives
      in the provider. It also takes `data` from the union's version, which
      equals the sample's only by a property of the chain adapter (a
      window's version depends on its end alone, decisions 2 and 5) that
      the port does not promise. And the prefix's dataset version would
      still need a second open.
    - **The cost, a forecast, not a measurement.** Every request replays
      the chain from the origin (decision 2), so the sample's read repeats
      the prefix's archive read, while the engine runs once over the union:

      `T_experiment ≈ Y · (2 · 441.4 s + r · 710.8 s)`

      plus the live segment, whose runs before the sample start are
      replayed twice. At r = 1 that is 1 593.6 s, about 26.6 min per year.
      The forecast is low on three known counts: (1) R and E come from
      aggTrades-only runs, while `@2` reads the default streams plus the
      ADR-050 fold, which also reads `trades` files over its 252-day
      defect window; (2) the #11 replay of the same window over the default
      streams measured 20.5 min (ADR-044), against the 19.2 min decision
      11's formula gives for one read and one engine; (3) the live segment
      is unmeasured. #106's acceptance run replaces the forecast with a
      measured `@2` wall time (*Accept when*, item 6).
    - **Measured, rehearsal 2026-10-14** (a provisional cutover of
      2026-10-14 in a separate store over the production archive, main
      `9c4ac1a`; #106 comment 6170357925): the `@2` experiment over a
      sample of 1 h 40 min (10:00 to 11:40 UTC) took 67.7 min when
      reproduced (the `recorded` run took 75.3 min, contended, and is not
      used), with 550 MB RSS. The forecast for that prefix is 1 593.6 s
      = 26.6 min per year, so the measurement is 67.7 / 26.6 ≈ 2.5 times
      it. It is also 67.7 / 44.7 ≈ 1.5 times the same prefix's live
      warm-up (decision 11), where the forecast says 1.4. The `@2` prefix
      therefore costs more than the live warm-up, in the direction this
      decision predicted. The forecast undershoots for the reason given
      in decision 11. A sample of 1 h 40 min is a sample of one, and
      #106's acceptance run replaces it.
      The 550 MB RSS comes from that 1 h 40 min sample, whose live segment
      held only short runs; it is not a memory bound. The live segment
      holds one whole run in memory (decision 13), at about 2.7 KB per
      record: 6.1 GB of anonymous memory over the 2 254 454 records of the
      34 h run `20261016T225606Z` (ADR-053, Acceptance, measured with
      `run_replay` before ADR-063 made it stream).

