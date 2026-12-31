# ADR-069: Capture evidence and the stall classification rule

- Status: accepted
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
| H3 | The host dropped packets | Drops at its sockets (`TCPBacklogDrop`, `TCPRcvQDrop`, `RcvPruned`) ≥ 1 % of the segments over the usual share, and depth segments out of order (≥ 1 %) in the same minutes | October stalled from about 1 % of late `markPrice` messages on. The drops are counted for all sockets, so depth has to show them too. Drops before the sockets and at the uplink never make a "host": they hit pings as well, and a host stall loses none (D6.4) |
| N1 | Loss | Out-of-order share ≥ 5 % | 16 % at the mildest loss that stalled the test link, 0 % without loss |
| N2 | Path down | A *wide* minute (`markPrice` silent or ≥ 10 s late), and near loss ≥ 50 % or the uplink down | 10 s: the largest `markPrice` lag of the narrow s4 minutes was 3.6 s. 50 %: a loss that high caps a connection near 10 kB/s at 240 ms RTT, under half of the 26 kB/s depth needs, so nothing gets through; October's loss was 1 to 6 %. Lower, a lossy path is called dead, which N1 judges better; higher, an outage of half a minute is missed |
| N4 | A small loss that the near pings confirm (*added*) | N1 does not hold, out-of-order share ≥ 1 % and 1 % over the usual, near loss ≥ 0.5 % and three standard errors over the usual, no host signal, no drop over the usual | See "Two observations of a small loss" in D5 |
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
| none | N1, N2 or N3, and no drops that may be the loss | **network** |
| none | N4 | **network**, local uplink or its operator |
| none | none, and X holds | **exchange** |
| any | any other combination | undetermined |

**What drops explain** (*added*). One missing segment puts out of order
what arrives until it is repaired: the rate of the connection times that
delay. At a round trip of 240 ms that is 4 to 10 segments at the demand of
the October minutes (26 to 56 kB/s) and 17 at 100 kB/s. No one number fits
both directions, so each takes the cautious side:

- **For "host" a drop explains at most eight segments.** A low value is the
  cautious one: more segments out of order than that have another cause as
  well. A larger factor lets unrelated drops pass for the cause, a smaller
  one refuses real ones at low loss.
- **For "network" a drop may explain far more.** Drops over the usual
  share, wherever the host counted them, leave a loss *undetermined* unless
  even an upper bound of what they put out of order is less than what was
  seen, over the episode and in each of its minutes. The bound for one drop
  is the most segments any second of the episode brought, times the time a
  segment can stay missing: 3 round trips + 200 ms, and a second at least,
  because the rate is only known per second. The longest round trip of the
  episode counts, and without any there is no bound. Three round trips and
  200 ms are the round trip until the sender hears of the gap, its timeout
  (a round trip and at least 200 ms on Linux) when the repeated segment is
  dropped too, and the round trip of the repair. At 240 ms that is 0.92 s,
  so one second: 29 segments a drop at 40 kB/s, 71 at 100 kB/s (1 400 B a
  segment). Per drop it holds for a segment that is dropped up to four
  times in a row. With a sender that waits the full second of RFC 6298 it
  holds for two; a third drop of the same segment, at a drop share of 1 %,
  is one in 10 000.
  Without the third round trip the bound would miss the repair; a higher
  one only makes more episodes *undetermined*.
- A path that is down (N2) is *undetermined* when the host dropped as many
  packets as near pings are missing, and drops are taken off the lost pings
  before a place is given.

Drops are compared with the usual share in all of this, so a host that
always drops 1 % can still have a network stall. "Exchange" alone asks for
fewer than 1 % drops whatever is usual: there nothing may be left that
could be the cause. The `CLASS` row names the drops of an episode whenever
there are any, with the part over the usual.

**Two observations of a small loss (N4, *added*).** Loss comes in bursts,
and a burst takes several segments of one gap: few segments out of order
for each lost one, and a share under the 5 % of N1. The pings to the near
target take the same path and are counted on their own. When both show
more loss than usual, two independent observations say the same, and the
near one says where. In the model of D7 N1 alone misses most episodes of
that kind. The lower bound of 1 % is that of "no loss" in X, and 0.5 % is
that of the place, whose other conditions hold as well (three minutes, 900
pings). As for every signal, each stalled minute or the one before it has
to show the loss (D6.2). A near target that answers only so many pings a
second loses a constant share, which cancels out against the usual one; the
number of lost pings still scatters, so it also has to be three standard
errors over the usual. Three, because by the normal approximation chance
alone passes that about once in 740 episodes, and two about once in 44; a
higher bar only misses more small losses. At 6.7 % usual loss and 1 200
pings that is 2.3 % more instead of 0.5 %. **This was decided before the first capture**, on
the model alone. The 5 % of N1 stays as it is, and N4 has no upper end:
N1 asks for 5 % over the usual share, so a share just above 5 % can miss
it, and more loss must not take away a class that less loss had.

Evidence for fewer than 95 % of an episode's seconds is *undetermined*:
three missing seconds a minute are ordinary jitter, more can hide a pause.

The run-queue delay of the depth thread is printed and does not decide: a
reader that starves shows in H1, and the delay then explains it.

**Where on the network.** With at least three stalled minutes and 900
pings to each target, of which 95 % of the expected ones were sent:

| Near target | Far target | Place |
|---|---|---|
| loss ≥ 0.5 %, or a queue (N3) | not clean | local uplink or its operator |
| clean | loss ≥ 0.5 %, or a queue | transit |
| clean | clean | **not seen by pings** |
| anything else | | open |

*Clean* is loss < 0.2 % and fewer than 0.2 % of the replies 200 ms late,
over what is usual. 0.5 % caps a connection near 100 kB/s, the busiest
tenth of the FOMC minutes. Of 900 pings such a loss takes 4.5, so seeing
none is unlikely (1 %).

**A loss of 0.5 % has to be there without the stalled minute that lost the
most of the target's pings, too** (*added*). In four minutes one gap of
1.2 s, ordinary on a mobile link, loses 0.5 % of the pings, and would place
a loss on the route to the exchange on the uplink. Leaving out one minute is
the least that takes the weight from a single gap. Leaving out none is
wrong in 26 of the 396 episodes of the second model in D7, this rule in 4;
asking for lost pings in every minute would refuse real loss, which comes in
bursts. What remains: two gaps in two minutes, or one of 2 s or more across
the turn of a minute.

**A local cause needs a far target that is not clean** (*added*), for a loss
and for a queue. Far pings cross the same uplink, so when they all arrive in
time the near target itself is at fault: it limits its replies or is busy.

The plan called the third row "the route to the exchange or its edge".
That is one reading of it only. Pings are 64 bytes; a radio link or a
policer that drops 1 400-byte segments alone leaves the same trace on the
local uplink. **The row does not say whose loss it was, and decides nothing
about the uplink of #106** (*added*). The same holds for a place that is
open. The `CLASS` row says so itself in both cases. A ping of full size to
the near target would close the gap; it is left out until a session needs
it.

### D6. What guards the rule (*added*)

The plan's table alone reads some gaps in the evidence as a class. These
guards only ever turn a class into *undetermined*. Their thresholds are
those of D3 to D5; the one of guard 3 is derived there.

1. **A signal stands out from the usual.** N1, H3, N4, near loss (N2 and the
   place) and far loss must exceed the usual share by their own threshold,
   as N3 does. Reordering, ICMP limits or dropped broadcast packets that
   are there all day explain no stall.
2. **A signal covers the episode.** Every stalled minute, or the minute
   before it, shows the signal: a backlog outlives its cause, but one
   compile job in one minute does not explain ten. For N1 a minute counts
   from 1 % out of order on, the bound of "no loss" in X: the episode as a
   whole has to reach 5 %, and single minutes scatter around that. A higher
   bar loses episodes with a mild minute; a lower one counts reordering.
3. **A pause is the capture's too.** No message and no reply arrived for
   all of the gap between two ticks but one second: the pause may begin
   up to a second after the last tick, and what waited can arrive just
   before the next. And no ping was sent: its numbers stand still in a
   pause and run on through a blackout. More than six requests (one
   second's five, and one after it) mean the host was running.
4. **"Host" has no trace of the network beside it.** Near and far loss are
   under 0.2 % or no more than that over the usual; no minute shows a queue
   to either target or on the depth connection; the uplink was up, and the
   same; segments are out of order only as far as D5 explains; and the
   pings were sent all the time the host was running. The minute before the
   episode is looked at as well. Nor may the lateness itself speak against
   the host signal:
   - **No tick finds depth silent for 2 s with less than 32 KiB unread.** A
     reader that stands still has twice that waiting by then, at the median
     demand. Nothing waiting means that nothing arrived. A shorter time
     refuses slow seconds of a real host stall, a longer one misses shorter
     blackouts of the depth route.
   - **Where the median message of a minute is 1 s late, the reader is behind
     or the host stands still for 30 of its 60 seconds**, or H3 holds in it.
     A queue that makes half of the messages late is there half of the
     time. Less, and a sender that is late all the time passes for the host
     after two bad ticks. A loss (H3) delays messages without filling the
     queue, so it is exempt.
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

| Fault | Out of order | Largest Recv-Q | Expected | Class |
|---|---:|---:|---|---|
| 3 % loss on the link | 13.62 % | 6 940 B | network, local | undetermined: two usual minutes |
| Reader stopped 8 s | 0 % | 300 000 B | host | **undetermined**: see below |
| Sender 2 s behind, steady | 0 % | 8 000 B | exchange | exchange |
| Sender held back 8 s | 0 % | 4 000 B | undetermined | undetermined |
| Blackout of the depth connection alone, 8 s | 0.45 % | 40 252 B | undetermined | undetermined |
| Blackout of both connections, pings answered, 8 s | 0.35 % | 4 000 B | undetermined | undetermined |
| Blackout of the whole link, 8 s | 0.48 % | 4 000 B | undetermined | undetermined (12.5 % ping loss, below N2) |
| A 1.5 s queue for the depth connection alone | 0.50 % | 4 000 B | undetermined | undetermined |
| 3 % loss of packets over 1 000 bytes only | 13.57 % | 4 164 B | network, place not seen by the pings | the same |
| One more second for everything towards the host | 0.33 % | 4 000 B | network, local | undetermined: two usual minutes |

Measured on `60f353e`, all ten side by side on a loaded host (load average 1
to 30, and the group of processes the runs belonged to was at its CPU limit
throughout). No case ended in a wrong class; three ended *undetermined*
where a class was expected:

- **Loss, and the queue for everything.** The script missed seconds under
  the load. A minute before the fault had complete evidence for only 55 and
  56 of its seconds, so two usual minutes were left where three are needed.
  Repeated with six clean minutes ahead on the quiet host, one run each,
  both are network, local uplink or operator (13.60 % out of order; a
  near round trip one second longer).
- **The stopped reader.** A tick takes its time first and reads the socket
  some milliseconds later. A reader that goes on in between empties its
  socket, and the tick shows a long silence with nothing unread (guard 4).
  The reader of this check goes on at the very moment of a tick, 19 to 103
  ms after its time, so it hit in all four minutes. On `f8498d8`, before
  that guard, the case was host.

The source is in the description of PR #240. The planning runs of #236
measured the same signals by hand and agree.

October itself has no evidence files. A synthetic episode stands in for it
in the tests (`an_october_stall_is_the_network`): 1, 2, 4 and 6 % of loss,
both targets losing pings, a depth connection that falls behind and comes
back on a new port every 78 s. It ends as *network, local uplink or its
operator*.

**A model, not a measurement** (`lag/october.rs`), asks how many October
episodes the rule would have called *network*. From the stored runs come the
stalled minutes of 33 episodes (those with whole silent minutes shortened to
the others), each session's share of late `markPrice` messages, taken as its
loss, the demand of depth, and the median life of a connection (78 s, so
that some live for a few ticks only). Assumed are 1 400 B a segment, 240 ms
round trip, bursts of one second, loss that depth and both pings share, and
2 % of the ticks missing; a target gets 298 pings a minute. What arrives out
of order follows from the loss, segment by segment. Each episode is drawn
with four seeds. *Network* before and after N4, of the episodes drawn:

| Session, loss in its stalled minutes | Loss without bursts | Bursts losing 10 % | Bursts losing 30 % |
|---|---|---|---|
| s3, 6.07 % | 52 → 52 of 52 | 52 → 52 | 52 → 52 |
| s4, 3.31 % | 20 → 20 of 20 | 20 → 20 | 19 → 19 |
| s1r, 1.44 % | 20 → 20 of 20 | 20 → 20 | 8 → 16 |
| s2r, 0.98 % | 40 → 40 of 40 | 27 → 27 | 2 → 11 |

Together 332 → 349 of 396; every other one ends *undetermined*, none as
another class. The counts are asserted in the test, so a change of the rule
that moves them shows. How bursty October's loss was is not known.

**The same model for a wrong place**, again no measurement: the session's
loss is on the route of depth alone, where no ping sees it, and the uplink
loses its usual share (that of the session's other minutes, 0.07 to 0.57 %)
in gaps of 2 s on average. No such episode belongs to the uplink or to the
way to the far target. With all minutes counted 26 of 396 were placed on
the uplink; without the worst one 4 are, all of them in s3, whose usual loss
is the largest, and none in transit. The price is in the table above: 5
episodes of s2r that N4 found before are *undetermined*.

### D8. What ends undetermined

Known ways, so that a session without a class surprises nobody. None of
them is a reason to loosen the rule.

- One host signal anywhere in a long episode of loss, or the other way
  round. The longest October episode had 189 stalled minutes, and two ticks
  with 32 KiB unread are enough.
- Loss that is mild and comes in heavy bursts: too few segments out of order,
  or too few pings lost in a short episode (D7, the lower right of the
  model). An episode of three stalled minutes or fewer has no place, and so
  no N4 either.
- Any drop over the usual share beside a small loss, and more drops beside a
  large one (D5). A host whose steady drops scatter from minute to minute
  is hit by this too.
- A loss on the uplink while the host drops at its softnet or uplink
  counters, and a stall by such drops alone: they are no host signal.
- A cause that changes within an episode, or misses two stalled minutes in
  a row.
- A reader that stood still and goes on between the time of a tick and the
  reading of its socket (D7): one such tick is enough.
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
  ends before a sample, is not seen. Socket drops are counted for the whole
  host. Drops at another socket, 1 % of depth's segments or more, beside a
  loss on the path that hits large segments alone (no ping lost) and puts no
  more than eight out of order for each drop, look exactly like drops of
  depth and end as "host". No counter of `ss` tells them apart, and asking
  for more would leave no "host" by drops at all. The same goes for a
  sender that is late all the time while the reader is behind for half of
  each minute. A tunnel hides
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

A stall episode of a later capture is classified, or five US sessions that
count passed without one (#236, criterion 3). The outcome is recorded here.

**When the sessions end** (owner's decision, 2026-12-22). They end early
only with an episode whose cause is classified and, for a network cause,
whose place is known: the local uplink or its operator, or transit. The
question behind the measurement is whether #106 needs another uplink, and a
network class without a place does not answer it.

- A network class with the place *undetermined* or *not seen by pings* is
  recorded, and the sessions go on, but not past the five agreed ones:
  2026-12-28, 12-29, 12-30, 2027-01-04 and 01-05.
- If such an episode is all there is by then, it meets criterion 3 as a
  classified episode. The outcome then says plainly that the place is
  unknown and that the uplink question of #106 stays open.
- The plan's rule that a session which does not count adds a trading day, up
  to 8 sessions, applies only while no episode has been classified.

**A local place is not yet a verdict on the uplink.** When the host itself
filled the uplink in the stalled minutes, with a download, an update or an
upload, class and place are true, and they do not show that #106 needs
another uplink. So `uplink_received_bytes` and `uplink_sent_bytes` of the
episode's `EVIDENCE` rows are looked at before that conclusion, against the
minutes around it. They have no threshold and change no class. A file
without the sent bytes still reads and shows `-` there.

## Outcome

Accepted on 2026-12-30. Three evening sessions ran with evidence: window
14:30 to 21:00 UTC, build `c09c1bd`, mobile uplink. The rule was not changed
after the first capture. Every figure here is from
<https://github.com/Replikanti/mie/issues/236#issuecomment-8164875669>.

| Session | Depth p99 | Minutes with depth and evidence | Counts |
|---|---:|---:|---|
| 2026-12-28 | 164 ms | 390 of 390 | yes |
| 2026-12-29 | 142 ms | 390 of 390 | yes |
| 2026-12-30 | 150 ms | 340 of 390 | no, 371 needed |

**The exit.** On 2026-12-30 the minutes 19:58 to 20:01 UTC stalled: class
**network**, place **local uplink or its operator**, by N2. Pings lost: near
1 153 of 1 153, far 1 154 of 1 154; the uplink was down in all 240 seconds.
The mobile connection had ended 6.2 hours after its renewal, and depth was
missing for 5 min 33 s. The owner ended the sessions that day under "When
the sessions end", so 01-04 and 01-05 were not run. Criterion 3 of #236 is
met by a classified episode, not by five clean sessions.

For the check of "A local place is not yet a verdict on the uplink": in the
seven minutes before, the host received 2.4 to 7.2 MB a minute and sent 0.5
to 1.2 MB, against 34.5 MB and 1.8 MB in the median minute of the session.
It did not fill the uplink in either direction.

**What this does not show.**

- That the October pattern is gone. It did not come back: depth was never a
  second late for two minutes in a row while data kept arriving. Three
  evenings are too few to say more.
- That the other thresholds hold. The episode is an outage, so only N2 has
  met a live episode. Those for loss, a queue, the host and the exchange
  (N1, N3, N4, H1 to H3, X) still rest on the test link and the model.

**Also seen.**

- 12-28: 91 s without depth, but no episode, because both minutes it touches
  have some depth records on time; and two single stalled minutes, which get
  no class.
- 12-30: an unrelated job on the capture host set the system clock, and 44
  minutes ran under the wrong time. The session does not count. The rule
  answered *undetermined* ("no evidence"), because ticks stamped by the
  wrong clock fall outside the window. Neither `capture-report` nor the
  journal notices a clock that steps back.

**Follow-up:** #247, the uplink requirement for #106 and the recovery from a
loss of the uplink.
