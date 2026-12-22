# ADR-069: Capture evidence and the stall classification rule

- Status: proposed
- Date: 2026-12-22

Relation to earlier ADRs: ADR-032 describes live capture, and its
2026-12-22 addendum what is known about the October stalls. This ADR
changes neither the capture path nor any value of ADR-032. The decisions
record the #236 plan
(<https://github.com/Replikanti/mie/issues/236#issuecomment-7937730734>),
approved on 2026-12-22, and what its implementation found (marked *added*).

## Context

In the October US sessions of #99 depth messages arrived up to 122.6 s
late. The stored runs say when, but not why. Depth was hit hardest and was
not alone: in 305 of the 480 stalled minutes with depth messages at least
one other stream had a p99 of 1 s or more too, against 80 of the 1 140
other minutes (ADR-032, 2026-12-22 addendum). Between 1 and 6 % of the
`markPrice` messages of stalled minutes were later than 400 ms, near the
steps of TCP's retransmission timers. That fits packet loss on a shared
path (inferred), but no socket data was kept, so the host, the local
network and the exchange all remain possible. The answer decides whether
continuous capture (#106) needs another uplink.

One classified episode ends the measurement. **A wrong class is therefore
worse than none**, and the rule below prefers *undetermined* wherever
evidence is missing, partial or contradicts itself.

## Decision

### D1. The evidence is sampled beside the process

`tools/capture-evidence.sh` runs beside one `mie ingest` process and
appends to its own TSV file. The format is in the header of the script.
Once a second it writes the process's established TCP sockets (`ss`), its
threads' scheduler delays, and the host's drops, pressure and uplink
state. Two pings send five echo requests a second each, to a target near
the uplink and to one in the cloud region of the exchange's edge. The
exchange's own stream host answers no ICMP, so `markPrice`, one message a
second on the same route, stands in for a ping there.

- **Nothing enters the raw store, the journal or the core.** Raw format,
  dataset versions, hashes and `mie equivalence` are untouched.
- **Nothing that identifies the host is written**: the uplink's type, never
  the name of an interface, a network or an address.
- **Why one second.** The shortest stall that counts is one second (D3). A
  tick costs 34 to 83 ms of CPU (measured: 0.84 s for 25 ticks, 1.25 s
  for 15), so a much shorter interval would load the host it judges.
- **Why five pings a second.** 0.2 s is the shortest interval older
  versions of `ping` grant without privileges. Three minutes give about
  900 requests per target (D4).
- **What is missing is written as missing.** `ss` leaves a zero counter
  out. The script writes `0` only when the line shows that the kernel's
  counters were read, and it refuses to start when `ss` or the kernel does
  not know `rcv_ooopack`: otherwise every stall would look free of loss.

### D2. The journal names the depth socket's port

The script sees sockets, not streams. The `connected` line of the journal
gains `local_port` (a number, or null). The report maps a port to depth
only from `connected` to the end of that connection, because ports are
reused. The field is informational: no recompute reads it
(`connected_port_is_informational`).

### D3. What is judged

`mie capture-lag` groups stalled minutes into episodes: depth p99 of at
least 1 000 ms (the bound of #236's third criterion), or a whole silent
minute, with at most two other minutes between neighbours. An episode of
two stalled minutes or more gets a class. *Unknown* minutes, whose records
may never have reached the store, are never stalled, never compared with,
and what was sampled in them is not used.

A second counts when its tick is complete: every counter below was read,
and the depth socket is in the tick whenever the journal says there was a
depth connection. *Usual* is the sum of the minutes outside every episode
that have depth records and complete evidence; it needs three of them.

### D4. The signals

Shares are taken over the stalled minutes of an episode, segments are the
data segments of the depth connection.

| | Signal | Threshold | Where it comes from, and what breaks elsewhere |
|---|---|---|---|
| H1 | Bytes wait unread | Recv-Q ≥ 32 KiB on two consecutive ticks | About one second of the October median demand (26 to 56 kB/s). Lower, one burst counts; higher, a stall of a second is missed |
| H2 | The host paused | No tick for 3 s, and the capture received nothing either | Two missed ticks are scheduling noise on a loaded host |
| H3 | The host dropped packets | Local and uplink drops ≥ 1 % of the segments | October stalled from about 1 % of late `markPrice` messages on |
| N1 | Loss | Out-of-order share ≥ 5 % | 16 % at the mildest loss that stalled the test link, 0 % without loss |
| N2 | Path down | A *wide* minute (`markPrice` silent or ≥ 10 s late), and near loss ≥ 50 % or the uplink down | The largest `markPrice` lag of the narrow s4 minutes was 3.6 s |
| N3 | A queue on the path | Near median RTT ≥ 200 ms over the usual | Chosen, not measured: a shared queue that makes depth a second late adds a second, and the near RTT of the capture host's mobile uplink moved between 10 and 69 ms over 71 replies |
| X | None of these | Out-of-order share < 1 %, near and far loss < 0.2 %, and all of D6 | A loss of 0.2 % caps a connection near 160 kB/s at 240 ms RTT, above the busiest tenth of the FOMC minutes (100 kB/s) |

A clock that was set makes every lag suspect: UTC minus uptime that moves
by 100 ms or more, over the episode and the minute before it, gives
*undetermined*. 100 ms is a tenth of the stall bound and five times the
error of reading the two clocks.

### D5. The rule

| Host signal | Network signal | Class |
|---|---|---|
| H1 or H2 | none, and an out-of-order share < 1 % | **host** |
| H3 | none or N1 (dropped packets cause it) | **host** |
| none | N1, N2 or N3 | **network** |
| none | none, and X holds | **exchange** |
| any | any other combination | undetermined |

The plan gave H3 the class host whatever the network showed. Dropped
packets explain N1, but not a path that is down (N2) or a queue (N3), so
these pairs are *undetermined* (*added*).

Evidence for fewer than 95 % of an episode's seconds is *undetermined*:
three missing seconds a minute are ordinary jitter, more can hide a pause.

The run-queue delay of the depth thread is printed and does not decide: a
reader that starves shows in H1, and the delay then explains it.

**Where on the network.** With at least three stalled minutes and 900
pings to each target: near loss ≥ 0.5 % is the *local uplink or its
operator*; near < 0.2 % and far ≥ 0.5 % is *transit*; both < 0.2 % is the
*route to the exchange or its edge*; anything else stays open. 0.5 % caps
a connection near 100 kB/s, the busiest tenth of the FOMC minutes. Of 900
pings such a loss takes 4.5, so seeing none is unlikely (1 %).

### D6. What guards the rule (*added*)

The plan's table alone reads some gaps in the evidence as a class. These
guards only ever turn a class into *undetermined*, and use no threshold
that is not in D3 to D5.

1. **A signal stands out from the usual.** N1, H3, near loss (N2 and the
   place) and far loss must exceed the usual share by their own threshold,
   as N3 does. Reordering, ICMP limits or dropped broadcast packets that
   are there all day explain no stall.
2. **A signal covers the episode.** Every stalled minute, or the minute
   before it, shows the signal: a backlog outlives its cause, but one
   compile job in one minute does not explain ten.
3. **A pause is the capture's too.** If a message or a ping reply arrived
   during a gap between two ticks, only the script stood still.
4. **"Exchange" is what is left, so nothing may be missing.** In every
   stalled minute: the depth connection up and sampled, 100 segments or
   more (fewer cannot show 1 %), the reader never a second's worth of
   bytes behind, `markPrice` whole (57 of 60 messages) and on time (p99
   < 1 s), both targets pinged all the time, one uplink that stayed up,
   and the round trips of both targets and of the depth connection itself
   not 200 ms over the usual. The minute before the episode must be as
   complete and as quiet.
5. **"Exchange" needs a stream that keeps flowing.** No second without a
   depth message in the stalled minutes. While a connection is silent
   nothing shows whether its packets are held back or lost.

**Guard 5 changes an outcome of the plan.** The plan took "the sender held
depth back for 8 s" as the model of an exchange stall. The check below
shows that a blackout of the depth connection alone leaves the same trace,
so both are now *undetermined*. "Exchange" remains for a stream that is
steady and late.

### D7. The check of the rule

Two network namespaces joined by a userspace link (240 ms RTT), a 40 kB/s
flow and a thin one, both targets pinged over the same link; three clean
minutes, four with the fault (for 8 s of each minute, or throughout for
loss, the queue and the late sender), one clean. The real script sampled
it, and the real report classified it. One run each, on the author's
machine: it needs unprivileged user namespaces with `/dev/net/tun`, which
CI does not promise, so it is not a test in the repository.

| Fault | Out of order | Largest Recv-Q | Class |
|---|---:|---:|---|
| 3 % loss on the link | 15.40 % | 4 000 B | network, local uplink or operator |
| Reader stopped 8 s | 0 % | 284 000 B | host |
| Sender 2 s behind, steady | 0 % | 0 | exchange |
| Sender held back 8 s | 0 % | 4 000 B | undetermined (without guard 5: exchange) |
| Blackout of the depth connection alone, 8 s | 0.27 % | 4 000 B | undetermined (without guard 5: exchange, **wrong**) |
| Blackout of both connections, pings answered, 8 s | 0.27 % | 0 | undetermined |
| Blackout of the whole link, 8 s | 0.27 % | 0 | undetermined (12.9 % ping loss, below N2) |
| A 1.5 s queue for the depth connection alone | 0.50 % | 8 328 B | undetermined |

The planning runs of #236 measured the same signals by hand and agree.

## Consequences

- A stall in a capture with evidence can be dated, classified and, on the
  network, placed. The output holds no path and can be posted.
- The script must be started with the capture and as the same user. A
  capture without it stays *undetermined*, and so do all runs stored
  before `local_port` existed.
- "Exchange" is hard to reach on purpose. An exchange that holds depth
  back in bursts ends as *undetermined*, and costs further sessions.
- A place needs four stalled minutes in practice: `ping` sends about 298
  requests a minute, so three minutes miss 900 by a few.
- **Known limits.** Loss inside the exchange's own network looks like loss
  on the route to it. A queue that holds the depth connection alone shows
  only in that connection's round trip, which is sampled when the capture
  sends something, about every 30 s. A tunnel hides the type of the uplink
  below it. The thresholds were tried on one test link.
- After the first capture any change of the rule goes into this ADR with
  its reason, and earlier sessions are judged under both versions.

## Alternatives considered

- **Sampling inside the process.** It needs `TCP_INFO` through `unsafe`
  code or a new dependency, puts Linux-only code into the exchange
  adapter, and starves together with the process it should judge. If #106
  wants permanent evidence, moving it is a later decision.
- **The sampler in Rust.** It would be a second binary around the same
  three programs (`ss`, `ping`, `ip`), or netlink and raw sockets with new
  crates. The file it writes is the interface, and the part that decides
  is Rust: parser, joins and rule.
- **The thin streams alone.** At a limit of 0.8 % late `markPrice`
  messages they flag 33 of the 44 stored episodes, and they cannot tell
  a host from a network.
- **A class by the strongest signal.** It always answers, and it answers
  wrongly exactly when evidence is missing.

## Accept when

A stall episode of a later capture is classified, or five US sessions
that count passed without one (#236, criterion 3). The outcome is recorded
here.
