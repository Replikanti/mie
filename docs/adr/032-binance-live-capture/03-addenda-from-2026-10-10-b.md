# [ADR-032](../032-binance-live-capture.md), part 3: Justification addendum (2026-10-10); Justification addendum (2026-12-11); Justification addendum (2026-12-22)

## Justification addendum (2026-10-10)

Added for #77, the second addendum of this date. Like the one above, it
changes no value, threshold, acceptance criterion or normative statement.
It only corrects one figure of *Acceptance* against the run journals.
Evidence: <https://github.com/Replikanti/mie/issues/77#issuecomment-6101927637>.

### Channels high-water (Acceptance)

*Acceptance* lists "High-water ≤ 753 of 65 536". That is not the soak
maximum. `high_water` in the `stats` journal lines is a running maximum
per run. The soak's maxima are:

| Run | Core | Inbound |
|---|---:|---:|
| Run 1 | 1 121 (2026-10-08 02:11:41 UTC) | 266 |
| Run 2 | **2 604** (2026-10-08 17:00:57 UTC, 13 h 09 min into the run, inside the US cash session) | **603** |

753 is the run 1 core maximum as of the early evening of 2026-10-07. It
first appears in the stats line of 16:33:27 UTC, shortly after the
16:04–16:18 burst, and it stayed the run maximum until 02:11:41. The #9 results comment quotes it in its
"Late events" paragraph about that burst, and this ADR's *Acceptance*
copied it as the soak figure.

The blocked time stands: 0 ms on both channels in every `stats` line of
both runs. The headroom over the true maximum is about 25 times, not 87.
The channel capacity itself is ADR-026's decision, and its derivation is
there (*Why 65 536*).

## Justification addendum (2026-12-11)

Added for #99. Like the two addenda above, it changes no value, threshold,
acceptance criterion or normative statement. D6 keeps 2000 ms.

### a. Scope

This addendum follows the rule in [`README.md`](../README.md). Section c
above sized the hold-back on the #9 soak, and ADR-038's addendum checked
its effect on the order book on the #10 soak, which covered Asian and
European hours only. #99 measured the US cash session, where the release
bursts that make the lateness tail happen. Plan and decision rules, fixed
before the first capture:
<https://github.com/Replikanti/mie/issues/99#issuecomment-6112602743>.
Measurement: <https://github.com/Replikanti/mie/issues/99#issuecomment-7603805914>
("the #99 measurement" below).

### b. The US measurement

Five `mie ingest` runs of one binary (main `6ff73d1`), with the #10
configuration and `hold_back_ms = 2000`, each over a US session window
(09:30 to 16:00 ET, from 08:15 ET on release days). Every figure counts
only events whose ordering time falls inside the window.

| Session | Date | Window (UTC) | Covered h |
|---|---|---|---:|
| CPI | 2026-10-14 | 12:15–20:00 | 7.632 |
| PPI and Retail Sales | 2026-10-15 | 12:15–20:00 | 7.750 |
| quiet | 2026-10-19 | 13:30–20:00 | 6.500 |
| quiet | 2026-10-20 | 13:30–20:00 | 6.500 |
| FOMC | 2026-12-09 | 14:30–21:00 | 6.500 |

Covered hours are window hours minus depth `Disconnected` gaps: 34.882 h
in the US sessions, 48.563 h together with the 13.680 h of #10. Two
quiet sessions planned for 2026-10-12/13 and an FOMC session planned for
2026-10-28 were lost to host reboots. The quiet ones were replaced on
2026-10-19/20, and the FOMC one by the 2026-12-09 meeting. The replay
harness reproduced every run's `run_end` statistics field by field at
2000 ms, and its in-window depth `SequenceBreak` desyncs equal the
journal's gap lines.

### c. The hold-back over both sessions

**Decision rule and outcome.** The reference level was the late-diff
desync rate that ADR-038's addendum kept at 2000 ms: 2 per 13.68 h, so
b* = 0.146 per hour. Rule R2: 2000 ms stays unless the US count exceeds
the 99th percentile of a Poisson count at b* over the covered hours. At
34.882 h the mean is 5.10 and that percentile is 11. The US count was
323, so R2 fired. Rule R3 then asked for the smallest H on the grid 2500
to 10 000 ms (steps of 500) that brings the combined rate back to b*,
that is at most 7 desyncs in 48.563 h. None does:

| H ms | US desyncs | Combined desyncs | Combined unsynced | aggTrade late (US) | forceOrder late (US) |
|---:|---:|---:|---:|---:|---:|
| 1000 | 330 | 361 | 21 860 s | 93 134 | 91 |
| **2000** | **323** | **325** | **13 088 s** | **73 442** | **27** |
| 3000 | 246 | 246 | 12 358 s | 61 137 | 16 |
| 5000 | 207 | 207 | 10 978 s | 46 400 | 12 |
| 10 000 | 149 | 149 | 8 464 s | 25 171 | 11 |

(Desyncs: in-window depth `SequenceBreak` desyncs. Late: `LateEvent`
gaps. #10 contributes 2 desyncs at 2000 ms and none from 3000 ms up.) R3
ends in a stop for the owner when no grid value reaches b*. The owner
kept 2000 ms on 2026-12-11
(<https://github.com/Replikanti/mie/issues/99#issuecomment-7624845189>),
for the reason below.

**Why the hold-back is not the cause.** All 323 desyncs at 2000 ms fell
in the four October sessions (CPI 69, PPI 202, quiet 14 and 38). The
FOMC session had none, with depth lateness at most 771 ms, although it
carried 2.6 times the PPI session's trades (1 975 759 against 751 886).
In the October sessions every stream reached the host late at the same
time: depth receive lag (host receive time minus `event_time`) had a p99
of 31 467 ms over the five US sessions (37 821 ms in the two
release sessions), while depth lateness against the merge
watermark had a p99 of 812 ms. Depth, pushed at a fixed 10 per second,
arrived up to 202 in one receive second, which is about 20 s of backlog
at once. The pipeline channels never blocked (`blocked_ms` 0 in
every `stats` journal line of the five runs). A hold-back orders events
that reach the host close together. It cannot absorb a stall in which
every connection stops for tens of seconds, which is why even 10 000 ms
leaves 149 desyncs. Where the stall comes from (host, local network or
the exchange's push to this client) is not determined; #236 tracks it.
That is an inference from the figures above, not a verified cause.

**Cost of 2000 against 3000 ms (US hours).** 3000 ms costs 1 s on every
live event and removes 77 desyncs (2.2 per hour), 728 s of unsynced
book out of 13 084 s, about 12 300 late trades and 11 late liquidations
over 34.882 h. The book stays unsynced about 10 % of those hours at
either value, so the extra delay buys little.

**What breaks below 2000 ms.** At 1000 ms the US sessions have 7 more
desyncs (330), about 19 700 more late trades and 64 more late
liquidations, and the unsynced book rises from 13 088 s to 21 860 s
combined. Below 2000 ms the replay can only give lower bounds for
desyncs, because the live run fetched resync snapshots only where it
desynced at 2000 ms.

**What breaks above 2000 ms.** Every live event and alert reaches the
core H later, while the desyncs fall slowly: 246 at 3000 ms, 207 at
5000 ms, 149 at 10 000 ms, against 0 to 2 per 13.68 h outside a stall.
ADR-032 already rejected a global 10 s hold-back.

**Power and limits.** R2 caught a US rate 3 times b* with about 84 %
probability, so a clean result would have meant "not shown to be worse".
Here the rate is about 78 times b* in the October sessions
(323 in 28.382 h) and 0 in the FOMC session:
the US session does not have one rate, it has stall episodes. Four of
five sessions with stalls, all within 2026-10-14 to 20, is a small and
clustered sample. If continuous capture (#106, #236) shows the stalls come from
the exchange, the unsynced share of US hours is a property of the feed
that ADR-038's consumers must know, and the hold-back decision is
reopened through a superseding ADR, not here.

**Flags (R4).** Late fraction above D11's 2 % tolerance: aggTrade 7.08 %
in the PPI session, forceOrder 2.83 % in the CPI session. Open-interest
lateness 18 016 ms in the CPI session, above the 12 000 ms bound of
section c's open-interest note (H + allowance). All three fall in
stalled sessions; `capture-report` failed those two runs on late
fraction alone.

### d. Depth lateness with its hold-back

ADR-038 cites depth lateness from #10: 2594 ms at H = 2000 and 3040 ms at
H ≥ 2594 (diffs released after a resync). In the US sessions at H = 2000:
diffs pushed while synced, which do not depend on H, reached p99 812 ms,
p99.99 2399 ms and a maximum of 65 861 ms (a stall); diffs released after
a resync reached 2273 ms. In the FOMC session alone the maximum was
771 ms.

## Justification addendum (2026-12-22)

Added for #236. Like the three addenda above, it changes no value,
threshold, acceptance criterion or normative statement. D6 keeps 2000 ms.

### a. Scope

It corrects two statements of the 2026-12-11 addendum about the October
sessions of #99: that every stream reached the host late at the same time,
and that the US sessions covered 34.882 h. The earlier text stays as it was
written. The errors were found while planning #236
(<https://github.com/Replikanti/mie/issues/236#issuecomment-7937730734>);
the figures below were then read from the stored runs with
`mie capture-lag`. Its lag is the host's receive time minus the exchange's
push time `E`; the 2026-12-11 addendum subtracted `event_time`, which is
`T` on depth. Each figure is marked *measured* (read from the stored runs),
*computed* (from figures already posted) or *inferred* (a conclusion).

### b. Depth fell behind, the other streams had late tails

Section c of the 2026-12-11 addendum says that in the October sessions
"every stream reached the host late at the same time", and speaks of "a
stall in which every connection stops". That is too strong for most stalled
minutes: depth was hit far more often and harder than the others. A minute
is stalled when its depth lag has a p99 of 1 s or more, or when no depth
message arrived in it. The four October sessions have 570
stalled minutes (all counts measured):

- **480 with depth messages.** In 477 of them the median lag of the minute
  stayed normal on both `markPrice` (below 250 ms) and `kline_1m` (below
  350 ms). The other three are 2026-10-14 13:42 UTC, an outage of the
  whole path of about a minute, 2026-10-14 19:13 UTC, and 2026-10-15
  16:09 UTC, where only the `kline_1m` median was over its bound, at
  351 ms. The median itself was 1 s or more on depth in 237 of the 480, on
  `aggTrade` in 27, and on `markPrice` and `kline_1m` in one each. In 207
  of the 480 the depth median was still below 250 ms, so there only its
  tail was late.
  The other streams were not undisturbed, though. By depth's own bound, a
  p99 of 1 s or more, at least one of them was over it in 305 of the 480
  minutes (`kline_1m` 220, `aggTrade` 209, `markPrice` 97), against 80 of
  the 1 140 other minutes of these sessions.
- **90 without any message on any stream.** Here the whole path was down:
  2026-10-14 from 15:46 to 15:51 UTC (connect timeouts), and the last 84
  minutes of the 2026-10-20 session (section c).

The comment linked above counts 476 of 479; the numbers here replace it.

**Where the error came from.** The addendum set the receive lag against a
depth *lateness* p99 of 812 ms and read the small lateness as a delay
common to all streams. That p99 counts only diffs pushed while the book was
synced, which in the 2026-10-15 session were 177 714 of 242 517. Over all
diffs of that session the lag has a p99 of 37.1 s, and 26 % of them
(63 962 by `E`; 63 966 by `T`, as the #99 replay harness counted) are over
2 s late (measured).

**The cause stays open.** In half of the stalled minutes the typical depth
message was 1 s late or more, while the typical message of `markPrice` and
`kline_1m` came on time and only their tails were late. That fits packet loss on a path all connections share, which holds
back the one that carries the most data (inferred). Where on the path is
not known, and no socket data was kept in October. #236 tracks it.

### c. The covered hours

- **Measured:** on 2026-10-20 the host's data connection dropped at
  18:36 UTC and did not come back before the session ended at 20:00 UTC.
- **Why it was counted.** Covered hours are window hours minus depth
  `Disconnected` gaps, and a gap line is written only when the stream
  resumes. It never did, so these 84 minutes counted as covered.
- **Computed, not re-measured:** the US sessions covered about 33.5 h, not
  34.882 h, and the book was unsynced for about 10.9 % of them (13 084 s),
  not 10.4 % ("about 10 %" in section c there).

`mie capture-lag` shows no message on any stream from 18:36 to 19:59 UTC.
Every rate per covered hour in the 2026-12-11 addendum that includes the
2026-10-20 session is too low for the same reason. They are not restated
one by one, because no decision turns on them (section d).

### d. Why 2000 ms still holds

- **R2** fired at 323 desyncs against a limit of 11. Fewer covered hours
  can only lower that limit, so the verdict is the same.
- **R3** looked for a hold-back with at most 7 desyncs. Fewer covered hours
  can only lower that number too, and the best grid value left 149.
- **The reason for keeping 2000 ms** does not need every stream to stall:
  even 10 000 ms leaves 149 desyncs, at the price of 10 s on every live
  event. That holds whether one connection falls behind or all do.

`mie capture-lag` prints the per-minute lag of every WebSocket stream of a
stored run, so statements like the ones corrected here can be checked
against the raw store.
