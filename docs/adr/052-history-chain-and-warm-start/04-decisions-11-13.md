# [ADR-052](../052-history-chain-and-warm-start.md), part 4: Decisions 11 to 13: The startup cost per segment; Debt 1: the engine snapshot (option D), with a trigger; Debt 2: one live run in memory

11. **The startup cost per segment.**
    - **Archive.** Two full-year runs of one tool
      (`crates/mie-cli/tests/location_measure.rs`) over the same 365-day
      window on the same host give the cost of one engine: #96 drove two
      engines in 1 863.0 s, and ADR-044's run drove one in 1 152.2 s. With
      R the replay and E one engine, R + E = 1 152.2 s and R + 2E =
      1 863.0 s, so E = 710.8 s and R = 441.4 s. A year of archive history
      therefore costs about

      `T_archive ≈ Y · (441.4 s + r · 710.8 s)`

      where Y is the years of history and r the engine-time ratio #95 S3
      measures (the engine with `structure.levels.<tf>@2` against today's;
      r = 1 is today's engine). At r = 1 that is 1 152.2 s, 19.2 min per
      year.
    - **Measured, rehearsal 2026-10-14** (#106 comment 6170357925). The
      rehearsal used a provisional cutover of 2026-10-14 in a separate
      store with the production archive, imported through 2026-10-13, and
      main `9c4ac1a`. The first run's live warm-up, uncontended, over the
      archive segment 2025-10-01 to 2026-10-13 (616 888 955 prefix
      events), journaled `ready_after_ms` = 2 679 833 ms = 44.7 min
      (2 679 833 / 60 000).
      - Against the forecast: 2 679 833 ms / 1 152.2 s ≈ 2.3 times the
        forecast for one year. The segment is 378 days, 1.04 years (365
        days to 2026-09-30, plus 13), so against the forecast scaled to it
        (1 152.2 × 378 / 365 = 1 193.2 s) the factor is 2.25: about 2.3
        times either way. As a rate it is 44.7 / 1.04 ≈ 43 min per year of
        archive, rounded up to 45 min for the estimate below. The
        formula stays as the derivation of the first forecast, and this
        measurement, not the formula, dates the cost.
      - Why the forecast undershoots: R and E came from
        `crates/mie-cli/tests/location_measure.rs`, which drives a subset
        of the engine over aggTrades only, while the warm-up drives the
        full feature set plus the ADR-050 fold over the imported `trades`
        days (252 days). This confirms the "low on known counts" caveat of
        decision 10; the rehearsal did not split the factor among them,
        and no number here assigns a share to either cause.
      - A second warm-up in the rehearsal, with the first run in its
        prefix, took 3 135 737 ms = 52.3 min, but a concurrent `mie
        equivalence` ran on another core, so it is a contended value and
        is not used.
      - **Replaced by #106's acceptance run.** These are rehearsal values
        from a provisional cutover. The real acceptance run (cutover on
        the first day of continuous production capture, *Accept when*)
        replaces them, in the Numbers table and in decision 12's fire
        estimate.
    - **Live.** Its rate is *measured by #106*, per day of live history,
      and is never taken from the archive's. A live replay recomputes every
      run's pipeline (ADR-039 decision 1) and replays depth diffs into the
      order book (ADR-038, ADR-043); the archive replay does neither.
    - The formula only dates the forecast. The trigger (decision 12) fires
      on the measured `ready_after_ms`, so a wrong estimate never makes it
      fire wrongly.

12. **Debt 1: the engine snapshot (option D), with a trigger** (#106 plan
    D6). The snapshot becomes due when a live start's journaled
    `ready_after_ms` exceeds **90 min**. No issue is filed before that.
    - **Derivation.** Cold 15m structure needs `Samples(7)` closed 15m bars
      (ADR-037 decision 10; `SWING_WINDOW` = 2·3 + 1). A cold engine's
      first bar is partial (`partial_start`, ADR-031 decision 6), and
      `TimeframeTracker::confirm` counts it like any closed bar. The 7th
      close therefore falls 105 min after the first bar's open, so a cold
      engine has 15m structure `Ready` 105 min − offset after its start,
      with offset ∈ [0, 15 min) the start's position in its bar: more than
      90 and at most 105 min. The test
      `a_cold_start_mid_bar_is_ready_at_the_seventh_15m_close`
      (`crates/mie-domain/src/structure.rs`) pins this at offsets 0, 7.5
      min and 15 min − 1 ms: `Ready` at the 7th close, the partial bar
      included, 105 min, 97.5 min and 90 min + 1 ms after the start.
    - **Why 90.** 15m is the fastest structure timeframe and the busiest
      one (#95). While the warm-up stays at or under 90 min, a warm engine
      is current no later than a cold engine would have had even 15m
      structure `Ready`, wherever in the bar the run started; the regime
      (8.9 days cold) and the composites (5 and 7 days) are far behind
      that. So the warm-start costs no structure availability against a
      cold start and only adds memory.
    - Rejected, keeping #95's ratified 105 min: it keeps the claim "no
      later than a cold start" only for a start on a 15m boundary. For a
      start late in a 15m bar, a warm-up between 90 and 105 min makes 15m
      structure current later than a cold engine would have, the
      regression #95 defined.
    - Rejected, lower than 90 min: the snapshot needs a versioned encoding
      of every internal tracker, which ADR-041 decision 1 kept out of every
      contract. Building it while the replay still beats every cold
      structure warm-up buys no structure availability (#95, "Why not
      lower").
    - `ready_after_ms` is wall time, the cold warm-up event time. Both
      delay a cold engine's 7th close in wall time: a bar closes only at
      the next trades-stream event (ADR-031 decision 4), and the live
      pipeline holds events back by 2 000 ms (ADR-032 decision 6). So the
      comparison errs on the safe side. A live run's first trades-stream
      event is its seed gap, which opens the partial bar the same way
      (`partial_start_marks_the_first_bar_of_every_timeframe`,
      `crates/mie-domain/src/bars.rs`).
    - **Fire estimate**, forecast: at archive rates and r = 1, 90 / 19.2 ≈
      4.7 years of history (105 min would be about 5.5 years). The live
      segment is not measured yet (decision 11), so the estimate can be far
      off; #106 updates it.
    - **Fire estimate, rehearsal 2026-10-14:** the measured live warm-up is
      about 45 min per year of history (decision 11), so the trigger fires
      at 90 / 45 = 2.0 years of history, about two years (105 min would be
      2.3). Rejected as the basis: the forecast, which the measurement
      refutes by 2.3 times. The estimate is for the archive segment only
      and from one run on a provisional cutover; #106's acceptance run
      replaces it.
    - **The trigger does not see research.** Every state-reading research
      request (`mie replay --source history`, W5's experiments) replays the
      same prefix from the origin (decision 2): a replay at a live start's
      cost per year of history, an experiment at about 1.4 times it (a
      forecast, decision 10; 1.5 times in the rehearsal), while the
      trigger watches only live starts (`ready_after_ms`). Research
      iteration can therefore become the binding cost before the 90 min
      trigger fires. The trigger and its
      number stay unchanged: no research-cost threshold has been measured,
      so this paragraph records the debt, not a second number.

13. **Debt 2: one live run in memory** (#106 plan D7). `LiveReplay` holds
    one run's records and output at a time (ADR-039 Consequences). With
    the warm-start every live start replays every run since the cutover,
    so the longest of them must fit in memory at the next start.
    - **What breaks if it does not fit.** The warm-up runs inside the
      `mie ingest` process (decision 7). An allocation failure aborts the
      whole process (Rust aborts on a failed allocation, and the OOM killer
      kills the process), so the capture dies with the warm-up, and every
      restart replays the same run and aborts again: a crash loop that
      loses raw data. That would break decision 8, so it must never
      happen.
    - **The guard (W3, #117).** Before it replays anything, the warm-up
      finds the largest chain run before the starting one by record count
      and compares it with `[history] max_run_records`, `N_max` below, read
      as a record count because the bytes per record are not measured yet.
      A count above it journals the `error`, naming the run and both
      numbers, in `warm_start`, and the run starts cold (decision 8),
      without allocating the prefix. The capture never dies from the
      run's size.
      - The count is `run_end.records` for a cleanly ended run. A run
        without a clean end counts the rows of the sealed files of its
        streams that overlap its ADR-039 decision 2 extent: an upper
        bound, since adjacent runs share files, so the guard can refuse
        early but never too late.
      - The key has no default. Without it every chain run starts cold
        with the error "not configured", and no warm-up starts. Why: any
        default would be a number without the measurement below, and a
        default too high is the crash loop above. #106 sets the value with
        its source.
      - **The queue shares the budget.** While the warm-up runs, the core
        queues the run's records (decision 7), and the queue grows with the
        warm-up's length times the arrival rate, so the peak memory is the
        replayed run's load plus the queue. The queue may therefore hold at
        most `max_run_records` minus the largest run the guard found: the
        records in memory, replayed and queued, never exceed
        `max_run_records`. Until the guard has run, nothing is replayed, and
        the queue may hold all of `max_run_records`. Why this bound holds
        within the budget: `N_max` is sized from the bytes per record of a
        `LiveReplay`, which holds a run's records and its output events
        (below), while a queued item is one record without output, so it
        costs at most one replayed record's share. A queue past its limit
        abandons the warm-up and starts the run cold with the error, over
        the queue already taken (decision 8), so the process neither crashes
        nor stops capturing.
      - Rejected, a separate queue key or a constant: a second number
        without a measurement, while the one budget `N_max` already bounds
        both. Rejected, an unbounded queue: a warm-up long enough at a high
        arrival rate reaches the crash loop above.
    - **The trigger, in records.** `N_max` = the memory the host leaves to
      the warm-up ÷ the bytes per record. The bytes per record are
      measured as the peak memory of an offline `LiveReplay` of the
      longest journaled run on record divided by its record count; the
      host memory is recorded at #106 with its source. The replay is
      `LiveReplay::replay` over a window that covers the run, the
      warm-up's own path, which holds the run; not `run_replay`, which
      streams since ADR-063 and so does not measure that buffer. The
      6.1 GB ÷ 2 254 454 records ≈ 2.7 KB per record of ADR-053's
      Acceptance were measured with `run_replay` before ADR-063, when it
      held the same whole-run buffer. Why an offline
      replay: no journaled run is known to reach 24 h (#9's about 30 h
      include a restart, #10 ran 13.7 h in two runs, #13's runs were under
      3 h), so a per-day memory measurement cannot be reached, while bytes
      per record can. The trigger fires when a run since the cutover
      reaches `N_max` records (`run_end.records`, or the sealed count of an
      open run), which is before the guard has to refuse a warm start.
    - **The run length it allows**, a forecast only: `N_max` ÷ 2.40 M
      records per 24 h. 2.40 M is the largest per-day rate of any journaled
      run (table below: #9 run 2, against 1.96 M for #10's seven-stream
      run). The rate follows the day's trading more than the stream set
      (the aggTrades yearly mean alone is 1.65 M a day), so the largest
      measured rate is the conservative basis: a lower one would overstate
      the safe run length. A busier day exceeds 2.40 M; that brings the
      date forward but never past the limit, because the trigger and the
      guard count records, not days.
    - When the trigger fires, a streaming per-run recompute in
      `LiveReplay` becomes due; no issue is filed before that.
    - Rejected, a streaming-recompute sub-issue now: it builds a
      replacement for a limit no run has reached, before the limit is
      known.

