# [ADR-055](../055-forward-outcome-labels.md), part 2: D6. Censoring

### D6. Censoring

A censored label is never dropped: every record gets exactly one label. A
**censor** has a time c and a reason. The uniform rule: a component
resolved **strictly before c** keeps its result; everything else from c on
is unknown.

- **Trades gap.** A `FeedGap` on `Stream::Trades` delivered before the
  label is emitted, with c = max(`gap.start`, decision time). Every horizon
  whose window ends after c is censored (`Censored { at: c, reason: Gap }`),
  open or already closed:
  - a race touched strictly before c keeps its result;
  - the excursions and `last` keep what the trades strictly before c showed
    and the horizon is flagged `censored`, which makes the excursions lower
    bounds;
  - a horizon whose window ends at or before c is complete and not touched
    by the gap (the gap's interval `[start, end]` is closed, the window
    half-open);
  - the gap is applied before the windows that end at or before its own
    ordering time close, because a gap ordered after a window's end
    (ADR-028 orders a gap at its end) may still have started inside it;
  - a window that an event of another stream has already closed is
    censored too, as long as its label is not emitted. A trades outage is
    silent until trades resume (ADR-028), while book, mark-price, OI and
    kline events go on and close windows (D2). Closing proves the window
    complete only provisionally; the label's emission (below) is the point
    after which it is final, and emission waits for the trades stream, so
    this holds for the 1d window and the passages too. Without this,
    whether a window ending inside an outage is marked would depend on
    whether some other stream ticked between its end and the gap, and it
    would come out as fully covered (`Neither`, or a race winner that
    missing trades may have preceded). The trades it needs are still held:
    they reach back to the oldest unemitted label (D11);
  - a horizon already censored keeps the earliest censor: a later censor
    with an earlier c replaces it, one with a later c changes nothing;
  - a gap that started before the decision but is delivered after it (a
    late detection, ADR-048) gives c = the decision time: nothing after the
    decision is known;
  - gaps on other streams do not censor: labels read trades only.
- **Stale reference.** If a trades gap was delivered after the last trade,
  at or before the decision, or no trade preceded the decision at all, the
  whole label is censored at the decision (`StaleReference`): the path from
  the reference to the decision is unknown.
- **Rejected trades-stream event.** The driver reports a rejected event to
  the labeler. **A rejection never extends the known trades coverage; it
  may shorten it.** One on the trades stream, with time t, censors the
  labels not yet emitted at that moment at
  c = max(decision time, min(t, the last accepted trades-stream event's
  time)) (`Rejected`; with no accepted trades-stream event yet, c is the
  decision time), closed windows included, like a trades gap: the engine
  refused data the path may need. It closes no window, does not move the
  trades-stream time that emission and the end of data use (below), and
  counts for no emission. A label it completes is emitted at the next
  `observe` or `finish`. A c before the latest until of the emitted labels
  reaches back (Late gaps, below). Rejections of other streams are
  ignored.
  - *Why the minimum:* a rejected trades-stream event can carry any time:
    before the last accepted event (`OutOfOrder`; an inverted gap ordered
    at its end), or at any later time (a repeated or regressing exchange
    id, an overflow, or a time jump more than `MAX_BARS_PER_EVENT` =
    44 640 one-minute bars (31 days) ahead, ADR-031). Dated later than the
    last accepted trades-stream event, it proves nothing past that event:
    the engine refused it, so its time is no evidence that the trades are
    complete up to it, and only accepted trades-stream events bound what
    is known (the end-of-data rule below rests on the same fact). Dated
    earlier, the refused trade may have been in the path from t on, and
    may have touched the other barrier first, so the races resolved in
    [t, last accepted event) are not trustworthy. A bogus early t only
    censors more, it never claims coverage.
  - *Rejected alternative: censor at the rejected event's time*,
    max(t, decision time), which #26's plan first worded as "censored at
    its time". A time jump refutes it: a decision trade at T0, one
    accepted trade at T0 + 1 s, then a trade rejected as a time jump at
    T0 + 32 d. The censor at T0 + 32 d reaches no window, and treating that
    time as known coverage closes all five windows as fully covered: every
    horizon comes out `Neither`, uncensored, from one second of trades,
    while the same data without the rejected trade gives `EndOfData` at
    T0 + 1 s. A time jump stops the replay or session (the engine's
    recovery rule), so it is the last trades-stream event in practice and
    would turn up to a day of unobserved path of every open label into
    "neither barrier was touched".
  - *Rejected alternative: censor at the last accepted trades-stream event
    whatever t is.* An out-of-order trade refutes it: accepted trades at
    T0 + 10 m (the decision) and T0 + 11 m, the 5m upper barrier touched
    at T0 + 10 m 30 s, then a trade refused as out of order at T0 + 1.5 s.
    Censored at T0 + 11 m, the race keeps `Upper`, although the refused
    trade, had it been in the path, could have touched the lower barrier
    first; censored at max(T0 + 1.5 s, decision) = T0 + 10 m, it is
    `Censored`. That rule also counted no reach-back for a rejection dated
    inside an emitted label's window.
- **End of data.** `finish()` censors every label not yet emitted at
  c = max(the last accepted trades-stream event's time, decision time)
  (`EndOfData`), closed windows included, like a trades gap. The last
  accepted trades-stream event is the latest observed trade or trades gap
  (its end); a rejected one does not count (above); with none, c is the
  decision time. *Why the trades stream:* trades that stop before the
  data does are indistinguishable from an outage no gap announced: an
  outage is silent until the stream resumes (ADR-028), and at the end of
  the data it never resumes. The trades are therefore known to be
  complete only up to the last accepted trades-stream event, and another
  stream's later events prove nothing about them. Censored at the last
  event of any stream instead, a label waiting for the trades stream
  (Emission, below) would come out fully covered whenever another stream
  ticked after its 1d end, and censored when none did. By the uniform
  rule a trade at c's very millisecond does not count: the last
  millisecond may be incomplete. On healthy data, where trades run up to
  the end, this moves c from the last event to the last trade,
  milliseconds earlier.
  Every window that ends at or before c was closed when the event at c
  was observed (an event closes every window ending at or before its
  time), and the censor reaches every window ending after c, so every
  opened label is emitted exactly once, in record order, however the data
  ends, a rejection included. *Rejected:* `finish()` also closing the
  windows ending at or before the last rejected trades-stream event, so
  that a rejection later than every observed event loses no label. That
  closing took the rejected time as coverage; with a time jump it reported
  windows nobody observed as fully covered (the counterexample above).
  With c at the last accepted event there is nothing left for it to close.
- **Trailing gaps: the replay driver's contract (M2).** A provider does
  not deliver a gap still open at its window's end; it lists it in
  `trailing_gaps()` (archive, live and chained replay alike). After the
  provider's last event the driver passes exactly the `Stream::Trades`
  entries of `trailing_gaps()` to `observe`, in canonical order (each
  ends at or before the window's end, after the stream's last delivered
  event: an archive trailing gap ends at the earlier of its last missing
  day's end (plus the stream's source offset) and the window's end; the
  labeler's result does not depend on where it sorts among the other
  streams' last events), passes no other stream's trailing gap to the
  labeler, and then calls `finish()`.
  - With the end-of-data rule above, the trades entries are redundant for
    coverage, not required: a trailing trades gap starts at the stream's
    last delivered event, at or before the end-of-data c, so it cuts the
    same windows at the same time or earlier. Passing it names the cut
    `Gap`, the outage the provider recorded, instead of `EndOfData`.
  - Another stream's trailing gap ends past the data's end and so closes
    windows the data never covered. Under the rule above it changes no
    label, but under a censor at the last observed event it moved that
    time past the data's end and dropped the `EndOfData` censor; labels
    read trades only, so the labeler never takes it.
- **Unavailable stays unavailable**, under every censor: no race existed.
  A passage price equal to the reference (`AtDecision`) counts as reached
  at the decision, so it survives a censor after the decision and not one
  at it.
- **Emission.** A label's **until** is its 1d censor time, or its 1d
  window end when the 1d window is not censored; no other window of the
  label ends, or is censored, later. A label is emitted at the end of the
  first `observe` after which all its windows are closed **and** a
  trades-stream event at or after its until has been observed: a trade or
  a trades gap passed to `observe` (the gap's ordering time, its end); a
  rejected trades-stream event does not count. Labels go out in record
  order, so a label also waits for every earlier one. At the end of the
  data `finish()` emits every remaining label after the end-of-data
  censor (above), which reaches each of their windows that ends after the
  last accepted trades-stream event, closed or not: a complete label still
  waiting for the trades stream comes out censored there, never as fully
  covered. The windows ending at or before that event closed when it was
  observed, so every opened label is emitted exactly once.
  - *Why the trades stream:* ADR-028 orders a gap at its `end` with rank 0,
    so it precedes the stream's first resumed event in that millisecond,
    and the providers open a trades gap at the last trade they delivered:
    the live sequencer and the archive replay emit `FeedGap { start: the
    last delivered trade's time (or the seed or window start), end: the
    resumed event's time }` right before the resumed event, in replay and
    live alike. Gap starts therefore do not fall back behind a delivered
    trade, and once a trades-stream event at or after until has arrived,
    every trades gap that starts before until has been delivered and
    applied. Another stream's event carries no such guarantee: it can
    close the 1d window in the middle of an outage of any length. ADR-031
    decision 4 closes bars on trades-stream events only, for the same
    reason.
  - *Where the guarantee does not hold, the cause reaches back* (below):
    a live hold-back `LateEvent` gap that stands in for a late trade
    (ADR-028 decision 6) starts at that trade's own time, which can lie
    before trades already released; a rejected trades-stream event dated
    before the last accepted one (out of order); and any provider that
    breaks the ADR-028 contract.
  - *Cost:* a complete label is held until the trades stream resumes; a
    record's own 1d censor makes its until earlier, so a gap that censors
    the 1d window emits the label at once (D11 states the memory bound).
- **Late gaps after emission.** From its emission on a label is
  immutable, like a closed bar (ADR-031); before that every censor above
  still reaches all its windows. A trades gap whose start, or a rejected
  trades-stream event whose min(t, last accepted trades-stream event),
  falls before the latest until of the emitted labels reaches back into
  at least one of them. It does not reopen
  any label; it is counted once in `LabelStats.reach_backs`. Unemitted
  labels it reaches are censored as above.
- **`Neither` is an outcome, not censoring:** the window closed with full
  coverage, no censor reached it before its label was emitted, and neither
  barrier was touched.

