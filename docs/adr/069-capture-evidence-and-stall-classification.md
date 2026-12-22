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
  900 requests per target (D5).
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
depth connection.

*Usual* is the sum of the minutes that have depth records and complete
evidence, are neither stalled nor wide (D4), lie wholly inside a run and
the window, and are in no episode. **It takes three of them**, the size D5
asks of an episode before it places a loss: about 900 pings per target and
5 000 segments. With fewer one odd minute would be half of what is usual;
asking for more leaves sessions without a class that stall most of the
time.

A request counts as sent when a later one was answered. After the last
reply of a ping, requests count as lost **once they are 5 s old**. That is
longer than any `markPrice` message took in the narrow minutes of s4
(3.6 s). A shorter wait calls late replies lost; a longer one only leaves
more requests at the end of a file unjudged.

### D4. The signals

Shares are taken over the stalled minutes of an episode, segments are the
data segments of the depth connection.

| | Signal | Threshold | Where it comes from, and what breaks elsewhere |
|---|---|---|---|
| H1 | Bytes wait unread | Recv-Q ≥ 32 KiB on two consecutive ticks | About one second of the October median demand (26 to 56 kB/s). Lower, one burst counts; higher, a stall of a second is missed |
| H2 | The host paused | No tick for 3 s, and the capture received nothing either | Two missed ticks are scheduling noise on a loaded host |
| H3 | The host dropped packets | Local and uplink drops ≥ 1 % of the segments, and depth segments out of order (≥ 1 %) in the same minutes | October stalled from about 1 % of late `markPrice` messages on. The drops are counted for all sockets and all uplink traffic, so depth has to show them too |
| N1 | Loss | Out-of-order share ≥ 5 % | 16 % at the mildest loss that stalled the test link, 0 % without loss |
| N2 | Path down | A *wide* minute (`markPrice` silent or ≥ 10 s late), and near loss ≥ 50 % or the uplink down | 10 s: the largest `markPrice` lag of the narrow s4 minutes was 3.6 s. 50 %: a loss that high caps a connection near 10 kB/s at 240 ms RTT, under half of the 26 kB/s depth needs, so nothing gets through; October's loss was 1 to 6 %. Lower, a lossy path is called dead, which N1 judges better; higher, an outage of half a minute is missed |
| N3 | A queue on the path | Near median RTT ≥ 200 ms over the usual (depth connection: its largest RTT) | Chosen, not measured: a shared queue that makes depth a second late adds a second, and the near RTT of the capture host's mobile uplink moved between 10 and 69 ms over 71 replies. The kernel smooths the depth connection's RTT (an eighth of each new sample, one in 30 s), so there the median would hide a queue |
| X | None of these | Out-of-order share < 1 %, near and far loss < 0.2 %, and all of D6 | A loss of 0.2 % caps a connection near 160 kB/s at 240 ms RTT, above the busiest tenth of the FOMC minutes (100 kB/s) |

A clock that was set makes every lag suspect: UTC minus uptime that moves
by 100 ms or more, over the episode and the minute before it, gives
*undetermined*. 100 ms is a tenth of the stall bound and five times the
error of reading the two clocks.

### D5. The rule

| Host signal | Network signal | Class |
|---|---|---|
| H1 or H2 | no trace of any (D6.4) | **host** |
| H3 | N1 or less, explained by the drops; no other trace | **host** |
| none | N1, N2 or N3 | **network** |
| none | none, and X holds | **exchange** |
| any | any other combination | undetermined |

**What drops explain:** at most eight segments out of order each. On the
test link 2.0 % of loss put 16 % out of order, 6.8 % put 30 %, so eight is
the most one lost segment did. A larger factor lets unrelated drops pass
for the cause, a smaller one refuses real ones at low loss. The other way
round, drops under 1 % that could explain all of the loss leave N1 alone
*undetermined* (*added*).

Evidence for fewer than 95 % of an episode's seconds is *undetermined*:
three missing seconds a minute are ordinary jitter, more can hide a pause.

The run-queue delay of the depth thread is printed and does not decide: a
reader that starves shows in H1, and the delay then explains it.

**Where on the network.** With at least three stalled minutes and 900
pings to each target, of which 95 % of the expected ones were sent:

| Near target | Far target | Place |
|---|---|---|
| loss ≥ 0.5 %, or a queue (N3) | any | local uplink or its operator |
| clean | loss ≥ 0.5 %, or a queue | transit |
| clean | clean | **not seen by pings** |
| anything else | | open |

*Clean* is loss < 0.2 % and fewer than 0.2 % of the replies 200 ms late,
over what is usual. 0.5 % caps a connection near 100 kB/s, the busiest
tenth of the FOMC minutes. Of 900 pings such a loss takes 4.5, so seeing
none is unlikely (1 %).

The plan called the third row "the route to the exchange or its edge".
That is one reading of it only. Pings are 64 bytes; a radio link or a
policer that drops 1 400-byte segments alone leaves the same trace on the
local uplink. **The row does not say whose loss it was, and decides nothing
about the uplink of #106** (*added*). A ping of full size to the near
target would close the gap; it is left out until a session needs it.

### D6. What guards the rule (*added*)

The plan's table alone reads some gaps in the evidence as a class. These
guards only ever turn a class into *undetermined*. Their thresholds are
those of D3 to D5; the one of guard 3 is derived there.

1. **A signal stands out from the usual.** N1, H3, near loss (N2 and the
   place) and far loss must exceed the usual share by their own threshold,
   as N3 does. Reordering, ICMP limits or dropped broadcast packets that
   are there all day explain no stall.
2. **A signal covers the episode.** Every stalled minute, or the minute
   before it, shows the signal: a backlog outlives its cause, but one
   compile job in one minute does not explain ten. For N1 a minute counts
   from 1 % out of order on, the bound of "no loss" in X: the episode as a
   whole has to reach 5 %, and single minutes scatter around that. A higher
   bar loses episodes with a mild minute; a lower one counts reordering.
3. **A pause is the capture's too.** During the gap between two ticks no
   message and no reply arrived, but for its first second, in which the
   pause may not have begun yet. And no ping was sent: its numbers stand
   still in a pause and run on through a blackout. More than six requests
   (that second's five, and one after it) mean the host was running.
4. **"Host" has no trace of the network beside it.** Near and far loss are
   under 0.2 % or no more than that over the usual; no minute shows a queue
   to either target or on the depth connection; the uplink was up, and the
   same; segments are out of order only as far as D5 explains; and the
   pings were sent all the time the host was running. The minute before the
   episode is looked at as well.
5. **"Exchange" is what is left, so nothing may be missing.** In every
   stalled minute: the depth connection sampled in 57 of 60 seconds, 100
   segments or more (fewer cannot show 1 %), the reader never a second's
   worth of bytes behind, `markPrice` whole (57 of 60 messages) and on time
   (p99 < 1 s), both targets pinged all the time, one uplink that stayed
   up, drops under 1 %, and no queue to either target or on the depth
   connection. The minute before each stalled one must be complete, and show
   none of these traces either.
6. **"Exchange" is late throughout.** The median depth message of every
   stalled minute is 1 s late or more, the bound of a stall. A minute
   stalls when 1 % of its messages are late, and a few silences of 0.9 s, a
   reader that stops for a second or a queue of half a minute do that. A
   queue that makes half of a minute late also moves that minute's median
   round trip.
7. **"Exchange" needs a stream that keeps flowing.** No second without a
   depth message in the stalled minutes. While a connection is silent
   nothing shows whether its packets are held back or lost.

**Guards 6 and 7 change an outcome of the plan.** The plan took "the sender
held depth back for 8 s" as the model of an exchange stall. The check below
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
| Sender held back 8 s | 0 % | 4 000 B | undetermined (without guard 7: exchange) |
| Blackout of the depth connection alone, 8 s | 0.27 % | 4 000 B | undetermined (without guard 7: exchange, **wrong**) |
| Blackout of both connections, pings answered, 8 s | 0.27 % | 0 | undetermined |
| Blackout of the whole link, 8 s | 0.27 % | 0 | undetermined (12.9 % ping loss, below N2) |
| A 1.5 s queue for the depth connection alone | 0.50 % | 8 328 B | undetermined |

**These rows were measured on `f8498d8` and have not been repeated** since
the review changed guards 3 to 6 and the places. The source is in the
description of PR #240. The planning runs of #236 measured the same signals
by hand and agree.

October itself has no evidence files. A synthetic episode stands in for it
in the tests (`an_october_stall_is_the_network`): 1, 2, 4 and 6 % of loss,
both targets losing pings, a depth connection that falls behind and comes
back on a new port every 78 s. It ends as *network, local uplink or its
operator*.

### D8. What ends undetermined

Known ways, so that a session without a class surprises nobody. None of
them is a reason to loosen the rule.

- One host signal anywhere in a long episode of loss, or the other way
  round. The longest October episode had 189 stalled minutes, and two ticks
  with 32 KiB unread are enough.
- A cause that changes within an episode, or misses two stalled minutes in
  a row.
- Pings lost for a reason of their own beside a host stall.
- A host that dropped packets on the way in: the pings suffer too.
- A host that was suspended and lost its uplink for it.
- An exchange that delivers in bursts, or late for less than half of each
  minute. In 207 of the 480 October minutes only the tail was late.
- An outage of the depth connection alone, and any blackout under half of
  the minute's pings.
- An uplink that changes or goes down beside anything but N1 to N3.
- Fewer than three usual minutes, or a clock that was set.
- Evidence for less than 95 % of the episode, a target that answers no
  ping, a journal without `local_port`.

## Consequences

- A stall in a capture with evidence can be dated, classified and, on the
  network, placed. The output holds no path and can be posted.
- The script must be started with the capture and as the same user. Without
  `--evidence` the report is what it was, byte for byte, and prints no
  class. Runs stored before `local_port` existed stay *undetermined*.
- "Exchange" is hard to reach on purpose. An exchange that holds depth
  back in bursts ends as *undetermined*, and costs further sessions.
- A place needs four stalled minutes in practice: `ping` sends about 298
  requests a minute, so three minutes miss 900 by a few.
- **Known limits.** Loss inside the exchange's own network looks like loss
  on the route to it. Loss of large packets alone has no place (D5). A
  queue that holds the depth connection alone shows only in that
  connection's round trip, which gets a sample when the capture sends
  something, about every 30 s; one that adds less than 200 ms to it, or
  ends before a sample, is not seen. Drops are counted for the whole host,
  so drops of another socket in the same minutes as a loss on the path can
  still pass for its cause when they are many enough (D5). A tunnel hides
  the type of the uplink below it. The thresholds were tried on one test
  link.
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
