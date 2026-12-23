//! The host-side evidence `tools/capture-evidence.sh` writes beside a
//! capture, per minute (ADR-069).
//!
//! The format is described in the script. This reader is written so that a
//! missing value never reads as a harmless one: a second counts only when
//! its tick is complete, that is when the counters the rule needs were all
//! read, the tick holds as many sockets as it says, and the depth
//! connection's socket is among them whenever the journal says there was a
//! connection.

use super::connections::{Connections, Depth};
use std::collections::{BTreeMap, BTreeSet};

/// The first line of a file this reader knows.
const HEADER: &str = "#mie-evidence 1";

/// Unread bytes from here on, on two consecutive ticks, are a reader that
/// does not keep up: about one second of the October median demand of depth.
pub(super) const UNREAD_BYTES: u64 = 32 * 1024;

/// No tick for this long: the host, or at least the script, stood still.
pub(super) const PAUSE_MS: i64 = 3_000;

/// Depth silent for this long with less than [`UNREAD_BYTES`] unread: a
/// reader that stands still would have twice that waiting by then, at the
/// demand the bound is made for. So nothing reached the host.
const DARK_MS: i64 = 2_000;

/// The script's tick, and how late a pause can begin after its last tick.
const TICK_MS: i64 = 1_000;

/// The time between two echo requests.
const PING_MS: i64 = 200;

/// The most echo requests between two ticks around a pause: those of the
/// tick's second in which the pause can begin, and one after it. More were
/// sent while nothing arrived, so the host was running and the path was not.
const PAUSE_PINGS: i64 = TICK_MS / PING_MS + 1;

/// A request is lost when no reply came for this long; younger requests of
/// a ping that fell silent are not judged.
const REPLY_MS: i64 = 5_000;

/// Echo requests of one complete minute.
pub(super) const PINGS_PER_MINUTE: u64 = (super::MINUTE_MS / PING_MS) as u64;

/// The types of uplink the script tells apart.
const UPLINKS: [&str; 5] = ["wifi", "mobile", "ethernet", "other", "none"];

/// The thread that reads the depth socket.
const DEPTH_THREAD: &str = "mie-depth";

/// One evidence file.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct Evidence {
    ticks: Vec<Tick>,
    /// Echo requests of the near and the far target.
    requests: [Vec<Request>; 2],
    /// When replies arrived.
    replies_at: Vec<i64>,
    /// Lines of a known kind that could not be read.
    pub(super) skipped: u64,
}

/// What was sampled in one second.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct Tick {
    at: i64,
    /// Monotonic, suspend included.
    uptime: Option<i64>,
    /// By local port; `None` when two sockets share the port.
    sockets: BTreeMap<u16, Option<Socket>>,
    /// The tick holds every socket the script saw.
    all_sockets: bool,
    /// The run-queue delay of the depth thread, ns.
    depth_delay: Option<u64>,
    /// Drops at the sockets of the host, and before them (softnet).
    socket_drops: Option<u64>,
    softnet_drops: Option<u64>,
    link: u64,
    link_up: Option<bool>,
    link_drops: Option<u64>,
    /// Bytes the uplink received, and those it sent.
    link_bytes: Option<u64>,
    link_sent: Option<u64>,
    uplink: Option<&'static str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Socket {
    recvq: u64,
    out_of_order: Option<u64>,
    segments: Option<u64>,
    bytes: Option<u64>,
    last_receive_ms: Option<u64>,
    rtt_us: Option<u64>,
}

/// One echo request; `rtt_us` is `None` when no reply came.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Request {
    sent_at: i64,
    rtt_us: Option<u64>,
}

/// The replies and losses of one target.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct Probe {
    pub(super) sent: u64,
    pub(super) lost: u64,
    pub(super) rtts_us: Vec<u64>,
}

/// The evidence of one minute, or of several ([`Minute::add`]).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct Minute {
    /// Seconds with a complete tick, or inside a confirmed pause.
    pub(super) seconds: u64,
    /// Seconds with a complete tick that holds the depth socket.
    pub(super) sampled: u64,
    /// The largest Recv-Q of the depth socket.
    pub(super) unread_max: Option<u64>,
    /// Two consecutive ticks had [`UNREAD_BYTES`] or more unread.
    pub(super) unread: bool,
    /// Data segments the depth connection received, and those of them that
    /// came out of order.
    pub(super) segments: u64,
    pub(super) out_of_order: u64,
    /// The most segments between two ticks.
    pub(super) segments_peak: u64,
    /// Bytes the depth connection received.
    pub(super) bytes: u64,
    /// Ticks with [`UNREAD_BYTES`] or more unread.
    pub(super) behind: u64,
    /// Ticks at which depth was silent and nothing waited to be read
    /// ([`dark`]).
    pub(super) dark: u64,
    /// The longest time since the depth connection last received data.
    pub(super) last_receive_ms: Option<u64>,
    /// The smoothed RTT of the depth connection at every tick.
    pub(super) rtts_us: Vec<u64>,
    /// The longest pause the capture and the pings confirm: nothing was
    /// received either, and no ping sent.
    pub(super) pause_ms: Option<i64>,
    /// Seconds inside confirmed pauses.
    pub(super) paused: u64,
    /// Pauses of the script alone.
    pub(super) refuted_pauses: u64,
    /// UTC minus uptime, smallest and largest.
    pub(super) clock: Option<(i64, i64)>,
    pub(super) socket_drops: u64,
    pub(super) softnet_drops: u64,
    pub(super) link_drops: u64,
    /// Bytes the uplink received and sent for the whole host. Only printed.
    pub(super) link_bytes: Option<u64>,
    pub(super) link_sent: Option<u64>,
    /// Ticks with the uplink down.
    pub(super) link_down: u64,
    /// The uplink became another interface.
    pub(super) link_changed: bool,
    /// Near, far.
    pub(super) probes: [Probe; 2],
    pub(super) depth_delay_ns: u64,
    /// The uplink's type, as last seen.
    pub(super) uplink: Option<&'static str>,
    /// From the series: a wide minute.
    pub(super) wide: bool,
    /// From the series: `markPrice` messages, and their p99 lag.
    pub(super) mark: Option<(u64, i64)>,
    /// From the series: depth messages, their median lag, and the longest
    /// time between two of them that touches the minute.
    pub(super) depth_messages: u64,
    pub(super) depth_p50_ms: Option<i64>,
    pub(super) depth_gap_ms: Option<i64>,
}

impl Minute {
    /// Adds the counts and samples of `other` that a share or a median is
    /// taken of.
    pub(super) fn add(&mut self, other: &Self) {
        self.seconds += other.seconds;
        self.sampled += other.sampled;
        self.paused += other.paused;
        self.segments += other.segments;
        self.segments_peak = self.segments_peak.max(other.segments_peak);
        self.bytes += other.bytes;
        self.behind += other.behind;
        self.dark += other.dark;
        self.out_of_order += other.out_of_order;
        self.rtts_us.extend(&other.rtts_us);
        self.socket_drops += other.socket_drops;
        self.softnet_drops += other.softnet_drops;
        self.link_drops += other.link_drops;
        self.link_down += other.link_down;
        for (probe, other) in self.probes.iter_mut().zip(&other.probes) {
            probe.sent += other.sent;
            probe.lost += other.lost;
            probe.rtts_us.extend(&other.rtts_us);
        }
    }
}

impl Evidence {
    /// Reads a file.
    ///
    /// # Errors
    ///
    /// A first line that is not [`HEADER`].
    pub(super) fn parse(bytes: &[u8]) -> Result<Self, String> {
        let mut lines = bytes.split_inclusive(|b| *b == b'\n');
        if lines.next().and_then(|line| line.strip_suffix(b"\n")) != Some(HEADER.as_bytes()) {
            return Err(format!("the first line is not {HEADER:?}"));
        }
        let mut evidence = Self::default();
        let mut targets = [Target::default(), Target::default()];
        // The lines of the tick whose `sys` line is still to come.
        let mut tick = Tick::default();
        let mut sockets = 0;
        let mut link = None;
        let mut last_at = i64::MIN;
        for line in lines {
            let Some(line) = line.strip_suffix(b"\n") else {
                evidence.skipped += 1;
                break;
            };
            let Some((at, sample)) = std::str::from_utf8(line).ok().and_then(Sample::read) else {
                evidence.skipped += u64::from(!line.is_empty() && line[0] != b'#');
                continue;
            };
            last_at = last_at.max(at);
            if matches!(sample, Sample::Socket(..) | Sample::Thread(..)) && tick.at != at {
                tick = Tick {
                    at,
                    ..Tick::default()
                };
                sockets = 0;
            }
            match sample {
                Sample::Socket(port, socket) => {
                    sockets += 1;
                    tick.sockets
                        .entry(port)
                        .and_modify(|same| *same = None)
                        .or_insert(Some(socket));
                }
                Sample::Thread(name, delay) => {
                    if name == DEPTH_THREAD {
                        tick.depth_delay = Some(delay);
                    }
                }
                Sample::System(system) => {
                    let sampled = if tick.at == at {
                        std::mem::take(&mut tick)
                    } else {
                        Tick::default()
                    };
                    let seen = if sampled.at == at { sockets } else { 0 };
                    evidence.ticks.push(Tick {
                        at,
                        sockets: sampled.sockets,
                        depth_delay: sampled.depth_delay,
                        all_sockets: system.sockets == Some(seen),
                        uptime: system.uptime,
                        socket_drops: system.socket_drops,
                        softnet_drops: system.softnet_drops,
                        link: system.link,
                        link_up: system.link_up,
                        link_drops: system.link_drops,
                        link_bytes: system.link_bytes,
                        link_sent: system.link_sent,
                        uplink: link,
                    });
                    tick = Tick::default();
                    sockets = 0;
                }
                Sample::Probe(target, what) => {
                    if matches!(what, Ping::Reply { .. }) {
                        evidence.replies_at.push(at);
                    }
                    targets[target].read(at, &what);
                }
                Sample::Link(uplink) => link = Some(uplink),
                Sample::Other => {}
            }
        }
        for (target, requests) in targets.iter_mut().zip(&mut evidence.requests) {
            target.close(last_at);
            std::mem::swap(&mut target.requests, requests);
        }
        Ok(evidence)
    }
}

/// One line.
enum Sample<'a> {
    Socket(u16, Socket),
    Thread(&'a str, u64),
    System(System),
    Probe(usize, Ping),
    Link(&'static str),
    /// A kind this reader does not use.
    Other,
}

struct System {
    uptime: Option<i64>,
    socket_drops: Option<u64>,
    softnet_drops: Option<u64>,
    link: u64,
    link_up: Option<bool>,
    link_drops: Option<u64>,
    link_bytes: Option<u64>,
    link_sent: Option<u64>,
    sockets: Option<usize>,
}

enum Ping {
    Start,
    End,
    Reply { sequence: u16, rtt_us: u64 },
}

/// `-` is a value the script could not read; `None` is a damaged field.
fn known<T: std::str::FromStr>(field: &str) -> Option<Option<T>> {
    if field == "-" {
        return Some(None);
    }
    field.parse().ok().map(Some)
}

impl<'a> Sample<'a> {
    /// The time and content of a line; `None` when it is damaged.
    fn read(line: &'a str) -> Option<(i64, Self)> {
        let fields: Vec<&str> = line.split('\t').collect();
        let [at, kind, fields @ ..] = &fields[..] else {
            return None;
        };
        let at = at.parse().ok()?;
        let sample = match (*kind, fields) {
            (
                "sock",
                [
                    port,
                    recvq,
                    out_of_order,
                    segments,
                    bytes,
                    last_receive,
                    rtt,
                ],
            ) => {
                let socket = Socket {
                    recvq: recvq.parse().ok()?,
                    out_of_order: known(out_of_order)?,
                    segments: known(segments)?,
                    bytes: known(bytes)?,
                    last_receive_ms: known(last_receive)?,
                    rtt_us: known(rtt)?,
                };
                Self::Socket(port.parse().ok()?, socket)
            }
            ("thr", [name, delay, cpu]) => {
                cpu.parse::<u64>().ok()?;
                Self::Thread(name, delay.parse().ok()?)
            }
            (
                "sys",
                [
                    uptime,
                    load,
                    cpu,
                    io,
                    memory,
                    tcp,
                    softnet,
                    link,
                    up,
                    drops,
                    bytes,
                    sent @ ..,
                    sockets,
                ],
            ) => {
                for field in [load, cpu, io, memory] {
                    known::<f64>(field)?;
                }
                Self::System(System {
                    uptime: known(uptime)?,
                    socket_drops: known(tcp)?,
                    softnet_drops: known(softnet)?,
                    link: link.parse().ok()?,
                    link_up: match *up {
                        "1" => Some(true),
                        "0" => Some(false),
                        "-" => None,
                        _ => return None,
                    },
                    link_drops: known(drops)?,
                    link_bytes: known(bytes)?,
                    // The first files of this format do not have it.
                    link_sent: match sent {
                        [] => None,
                        [sent] => known(sent)?,
                        _ => return None,
                    },
                    sockets: known(sockets)?,
                })
            }
            ("probe", [target, what @ ..]) => {
                let target = match *target {
                    "near" => 0,
                    "far" => 1,
                    _ => return None,
                };
                let ping = match what {
                    ["start"] => Ping::Start,
                    ["end"] => Ping::End,
                    [sequence, rtt] => Ping::Reply {
                        sequence: sequence.parse().ok()?,
                        rtt_us: rtt.parse().ok()?,
                    },
                    _ => return None,
                };
                Self::Probe(target, ping)
            }
            ("link", [number, uplink, "0" | "1" | "-"]) => {
                number.parse::<u64>().ok()?;
                Self::Link(UPLINKS.into_iter().find(|known| known == uplink)?)
            }
            ("sock" | "thr" | "sys" | "probe" | "link", _) => return None,
            _ => Self::Other,
        };
        Some((at, sample))
    }
}

/// The echo requests of one target, from the replies of its pings.
#[derive(Debug, Default)]
struct Target {
    /// When the running ping started.
    started: Option<i64>,
    /// By sequence number without the wrap at 65 536: when the request was
    /// sent, and its RTT.
    replies: BTreeMap<i64, (i64, u64)>,
    requests: Vec<Request>,
}

impl Target {
    fn read(&mut self, at: i64, ping: &Ping) {
        match ping {
            Ping::Start => {
                self.close(at);
                self.started = Some(at);
            }
            Ping::End => self.close(at),
            Ping::Reply { sequence, rtt_us } => {
                let Some(started) = self.started else {
                    return;
                };
                let sent_at = at - i64::try_from(*rtt_us / 1_000).unwrap_or(0);
                // The number with these 16 bits nearest to the one the time
                // since the newest reply lets expect.
                let (newest, newest_at) = self
                    .replies
                    .last_key_value()
                    .map_or((1, started), |(number, (sent_at, _))| (*number, *sent_at));
                let expected = newest + (sent_at - newest_at) / PING_MS;
                let wrap = i64::from(u16::MAX) + 1;
                let ahead = (i64::from(*sequence) - expected).rem_euclid(wrap);
                let number = if ahead > wrap / 2 {
                    expected + ahead - wrap
                } else {
                    expected + ahead
                };
                self.replies.entry(number).or_insert((sent_at, *rtt_us));
            }
        }
    }

    /// Ends the running ping at `end`: the numbers without a reply are lost,
    /// and so is what was sent after the last reply, up to [`REPLY_MS`]
    /// before `end`. A lost request was sent between its neighbours.
    fn close(&mut self, end: i64) {
        let Some(started) = self.started.take() else {
            return;
        };
        let (mut number, mut at) = (0, started - PING_MS);
        for (next, (sent_at, rtt_us)) in std::mem::take(&mut self.replies) {
            let step = |i: i64| at + (sent_at - at) * i / (next - number).max(1);
            let lost = (1..next - number).map(|i| Request {
                sent_at: step(i),
                rtt_us: None,
            });
            self.requests.extend(lost);
            self.requests.push(Request {
                sent_at,
                rtt_us: Some(rtt_us),
            });
            (number, at) = (next, sent_at);
        }
        let mut sent_at = at + PING_MS;
        while sent_at <= end - REPLY_MS {
            self.requests.push(Request {
                sent_at,
                rtt_us: None,
            });
            sent_at += PING_MS;
        }
    }
}

/// The evidence of `files` by minute since the epoch, inside `[from, to)`.
/// `arrivals` are the receive times of the capture's messages there: outside
/// nothing says whether the capture paused too.
pub(super) fn by_minute(
    files: &[Evidence],
    depth: &Connections,
    arrivals: &[i64],
    (from_ms, to_ms): (i64, i64),
) -> BTreeMap<i64, Minute> {
    let mut minutes = Minutes::default();
    // Seconds of a complete tick; those of a tick with the depth socket.
    let mut seconds: BTreeSet<i64> = BTreeSet::new();
    let mut sampled: BTreeSet<i64> = BTreeSet::new();
    // Seconds inside a confirmed pause.
    let mut stood: BTreeSet<i64> = BTreeSet::new();
    let mut alive: Vec<i64> = arrivals.to_vec();
    for file in files {
        alive.extend(&file.replies_at);
    }
    alive.sort_unstable();
    for file in files {
        // Neither ticks nor pings outside the window. A clock that was set
        // back leaves the ticks unsorted.
        let inside = |at: i64| (from_ms..to_ms).contains(&at);
        let ticks: Vec<&Tick> = file.ticks.iter().filter(|t| inside(t.at)).collect();
        for tick in &ticks {
            let (state, socket) = tick.depth(depth);
            let second = tick.at.div_euclid(TICK_MS);
            if tick.complete(state, socket) {
                seconds.insert(second);
                if socket.is_some() {
                    sampled.insert(second);
                }
            }
            minutes.at(tick.at).tick(tick, socket);
        }
        for pair in ticks.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            let gap = a.uptime.zip(b.uptime).map(|(a, b)| b - a);
            if gap.is_some_and(|gap| gap >= PAUSE_MS) {
                let gap = gap.unwrap_or_default();
                let up = |tick: &Tick| depth.at(tick.at) != Depth::Unknown;
                // A blackout silences messages and replies as a pause does,
                // but the pings go on: their numbers say so afterwards.
                let sent_on = file.requests.iter().any(|requests| {
                    let between = |r: &&Request| a.at < r.sent_at && r.sent_at < b.at;
                    requests.iter().filter(between).count() as i64 > PAUSE_PINGS
                });
                let silent = longest_silence(&alive, a.at, b.at) >= gap - TICK_MS;
                let paused = up(a) && up(b) && silent && !sent_on;
                for minute in a.at.div_euclid(super::MINUTE_MS)..=b.at.div_euclid(super::MINUTE_MS)
                {
                    let minute = minutes.0.entry(minute).or_default();
                    if paused {
                        minute.pause_ms = minute.pause_ms.max(Some(gap));
                    } else {
                        minute.refuted_pauses += 1;
                    }
                }
                if !paused {
                    continue;
                }
                stood.extend(a.at.div_euclid(TICK_MS) + 1..b.at.div_euclid(TICK_MS));
            }
            let (from, to) = (a.depth(depth), b.depth(depth));
            minutes.at(b.at).changes(a, b);
            if let ((Depth::Up(x, _), Some(old)), (Depth::Up(y, _), Some(new))) = (from, to)
                && x == y
            {
                minutes.at(b.at).received(old, new);
                if old.recvq >= UNREAD_BYTES
                    && new.recvq >= UNREAD_BYTES
                    && gap.is_some_and(|gap| gap < PAUSE_MS)
                {
                    minutes.at(a.at).unread = true;
                    minutes.at(b.at).unread = true;
                }
            }
        }
        for (target, requests) in file.requests.iter().enumerate() {
            for request in requests.iter().filter(|r| inside(r.sent_at)) {
                let probe = &mut minutes.at(request.sent_at).probes[target];
                probe.sent += 1;
                match request.rtt_us {
                    Some(rtt_us) => probe.rtts_us.push(rtt_us),
                    None => probe.lost += 1,
                }
            }
        }
    }
    for second in seconds.union(&stood) {
        minutes.at(second * TICK_MS).seconds += 1;
    }
    for second in stood.difference(&seconds) {
        minutes.at(second * TICK_MS).paused += 1;
    }
    for second in sampled {
        minutes.at(second * TICK_MS).sampled += 1;
    }
    minutes.0
}

/// By minute, the ticks at which depth had been silent for [`DARK_MS`] and
/// less than [`UNREAD_BYTES`] waited to be read: what was missing had not
/// reached the host. `depth` are the sorted receive times of its messages.
/// The silence counts from the first tick of a connection, and from the
/// first one after the script stood still.
pub(super) fn dark(
    files: &[Evidence],
    connections: &Connections,
    depth: &[i64],
    (from_ms, to_ms): (i64, i64),
) -> BTreeMap<i64, u64> {
    let mut dark = BTreeMap::new();
    for file in files {
        let mut since = i64::MIN;
        // The connection and the uptime at the tick before.
        let mut last = None;
        for tick in file
            .ticks
            .iter()
            .filter(|t| (from_ms..to_ms).contains(&t.at))
        {
            let (Depth::Up(number, _), Some(socket)) = tick.depth(connections) else {
                last = None;
                continue;
            };
            let steady = last.is_some_and(|(same, before)| {
                let gap = tick.uptime.zip(before).map(|(now, before)| now - before);
                same == number && gap.is_some_and(|gap| gap < PAUSE_MS)
            });
            if !steady {
                since = tick.at;
            }
            last = Some((number, tick.uptime));
            let arrived = depth.partition_point(|at| *at <= tick.at);
            let newest = depth[..arrived].last().map_or(since, |at| since.max(*at));
            if tick.at - newest >= DARK_MS && socket.recvq < UNREAD_BYTES {
                *dark
                    .entry(tick.at.div_euclid(super::MINUTE_MS))
                    .or_default() += 1;
            }
        }
    }
    dark
}

#[derive(Debug, Default)]
struct Minutes(BTreeMap<i64, Minute>);

impl Minutes {
    fn at(&mut self, at_ms: i64) -> &mut Minute {
        self.0
            .entry(at_ms.div_euclid(super::MINUTE_MS))
            .or_default()
    }
}

/// The longest time in `[from, to]` without one of the sorted `events`.
fn longest_silence(events: &[i64], from: i64, to: i64) -> i64 {
    let first = events.partition_point(|at| *at <= from);
    let inside = events[first..].iter().take_while(|at| **at < to);
    let mut longest = 0;
    let mut last = from;
    for at in inside.chain([&to]) {
        longest = longest.max(at - last);
        last = *at;
    }
    longest
}

impl Tick {
    /// The depth connection at this tick, and its socket when the tick has
    /// it.
    fn depth(&self, connections: &Connections) -> (Depth, Option<Socket>) {
        let state = connections.at(self.at);
        let socket = match state {
            Depth::Up(_, Some(port)) => self.sockets.get(&port).copied().flatten(),
            _ => None,
        };
        (state, socket)
    }

    /// Whether everything the rule needs of this second is there.
    fn complete(&self, state: Depth, socket: Option<Socket>) -> bool {
        let depth = match state {
            Depth::Up(..) => {
                socket.is_some_and(|s| s.out_of_order.is_some() && s.segments.is_some())
            }
            Depth::Down => true,
            Depth::Unknown => false,
        };
        let link = match self.link_up {
            Some(true) => self.link_drops.is_some(),
            Some(false) => true,
            None => false,
        };
        let drops = self.socket_drops.is_some() && self.softnet_drops.is_some();
        depth && link && drops && self.all_sockets && self.uptime.is_some()
    }
}

/// The growth of a counter; `None` when it was reset or not read.
fn growth(old: Option<u64>, new: Option<u64>) -> Option<u64> {
    new?.checked_sub(old?)
}

impl Minute {
    /// Adds what one tick shows by itself.
    fn tick(&mut self, tick: &Tick, socket: Option<Socket>) {
        if let Some(uptime) = tick.uptime {
            let offset = tick.at - uptime;
            let (low, high) = self.clock.unwrap_or((offset, offset));
            self.clock = Some((low.min(offset), high.max(offset)));
        }
        self.link_down += u64::from(tick.link_up == Some(false));
        self.uplink = tick.uplink.or(self.uplink);
        if let Some(socket) = socket {
            self.unread_max = self.unread_max.max(Some(socket.recvq));
            self.behind += u64::from(socket.recvq >= UNREAD_BYTES);
            self.last_receive_ms = self.last_receive_ms.max(socket.last_receive_ms);
            self.rtts_us.extend(socket.rtt_us);
        }
    }

    /// Adds the change of the host's counters between two ticks.
    fn changes(&mut self, old: &Tick, new: &Tick) {
        self.socket_drops += growth(old.socket_drops, new.socket_drops).unwrap_or(0);
        self.softnet_drops += growth(old.softnet_drops, new.softnet_drops).unwrap_or(0);
        self.depth_delay_ns += growth(old.depth_delay, new.depth_delay).unwrap_or(0);
        if old.link == new.link {
            self.link_drops += growth(old.link_drops, new.link_drops).unwrap_or(0);
            for (sum, old, new) in [
                (&mut self.link_bytes, old.link_bytes, new.link_bytes),
                (&mut self.link_sent, old.link_sent, new.link_sent),
            ] {
                if let Some(bytes) = growth(old, new) {
                    *sum = Some(sum.unwrap_or(0) + bytes);
                }
            }
        } else {
            self.link_changed = true;
        }
    }

    /// Adds what the depth connection received between two ticks.
    fn received(&mut self, old: Socket, new: Socket) {
        let segments = growth(old.segments, new.segments);
        let out_of_order = growth(old.out_of_order, new.out_of_order);
        // Either counter lower than before: another socket, a new baseline.
        if let (Some(segments), Some(out_of_order)) = (segments, out_of_order) {
            self.segments += segments;
            self.segments_peak = self.segments_peak.max(segments);
            self.out_of_order += out_of_order;
            self.bytes += growth(old.bytes, new.bytes).unwrap_or(0);
        }
    }
}

/// The median (nearest rank) of unsorted values.
pub(super) fn median(values: &[u64]) -> Option<u64> {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    super::percentile(&sorted, 50)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const MIN: i64 = super::super::MINUTE_MS;
    const PORT: u16 = 50_001;
    const ALL: (i64, i64) = (0, 1_000 * MIN);

    /// A tick at `at` with one socket: Recv-Q, out-of-order, segments.
    fn tick(at: i64, socket: (u64, u64, u64)) -> String {
        let (recvq, ooo, segments) = socket;
        format!(
            "{at}\tsock\t{PORT}\t{recvq}\t{ooo}\t{segments}\t{}\t40\t240000\n\
             {at}\tthr\tmie-depth\t{}\t5\n{}",
            segments * 1_000,
            at * 1_000,
            sys(at, at + 7_000, "0\t0\t1\t1\t0\t9", 1)
        )
    }

    /// A `sys` line: `net` is TCP drops to uplink bytes.
    fn sys(at: i64, uptime: i64, net: &str, sockets: u64) -> String {
        format!("{at}\tsys\t{uptime}\t1.5\t0.10\t-\t0.00\t{net}\t{sockets}\n")
    }

    fn parse(lines: &str) -> Evidence {
        Evidence::parse(format!("{HEADER}\n{lines}").as_bytes()).unwrap()
    }

    /// Depth on [`PORT`] from 0 on.
    fn connected() -> Connections {
        connections(&[(0, Some(PORT))])
    }

    /// Depth connections from each time to the next, all in one run.
    fn connections(starts: &[(i64, Option<u16>)]) -> Connections {
        let mut journal = vec![json!({"type": "run_start", "run_id": "a", "at_ms": 0})];
        for (at, port) in starts {
            journal.push(json!({"type": "connected", "run_id": "a", "at_ms": at,
                "stream": "depth", "local_port": port}));
        }
        journal.push(json!({"type": "run_end", "run_id": "a", "at_ms": 100 * MIN}));
        let text: String = journal.iter().map(|line| format!("{line}\n")).collect();
        let spans = super::super::spans(text.as_bytes(), "binance-um", "BTCUSDT");
        Connections::read(text.as_bytes(), &spans)
    }

    /// The minutes of `lines` with depth connected all the time.
    fn minutes(lines: &str) -> BTreeMap<i64, Minute> {
        by_minute(&[parse(lines)], &connected(), &[], ALL)
    }

    #[test]
    fn a_minute_sums_its_ticks() {
        let lines: String = (0..120)
            .map(|s| tick(s * 1_000 + 20, (0, s as u64, 30 * s as u64)))
            .collect();
        let minutes = minutes(&lines);
        assert_eq!(minutes.len(), 2);
        let first = &minutes[&0];
        // The first tick is the baseline, so 59 deltas.
        assert_eq!((first.seconds, first.sampled), (60, 60));
        assert_eq!((first.out_of_order, first.segments), (59, 59 * 30));
        assert_eq!(first.bytes, 59 * 30_000);
        assert_eq!(first.unread_max, Some(0));
        assert_eq!(first.last_receive_ms, Some(40));
        assert_eq!(first.clock, Some((-7_000, -7_000)));
        assert_eq!(first.depth_delay_ns, 59 * 1_000_000);
        assert_eq!((minutes[&1].segments, minutes[&1].seconds), (1_800, 60));
        assert_eq!(first.pause_ms, None);
    }

    #[test]
    fn counter_reset() {
        // A new connection on the same port counts from zero again.
        let lines = [
            tick(20, (0, 10, 1_000)),
            tick(1_020, (0, 12, 1_100)),
            tick(2_020, (0, 1, 40)),
            tick(3_020, (0, 1, 70)),
        ]
        .concat();
        let minute = &minutes(&lines)[&0];
        assert_eq!((minute.out_of_order, minute.segments), (2, 130));
        assert_eq!(minute.segments_peak, 100, "not the last tick's");

        // The same with counters that did not get lower: the journal says
        // that it is another connection.
        let lines = [tick(20, (0, 0, 10)), tick(1_020, (0, 9, 500))].concat();
        let two = connections(&[(0, Some(PORT)), (900, Some(PORT))]);
        let minute = by_minute(&[parse(&lines)], &two, &[], ALL)[&0].clone();
        assert_eq!((minute.out_of_order, minute.segments), (0, 0));

        // Host counters after a reboot, and the uplink's after it became
        // another interface.
        let lines = [
            sys(20, 20, "5\t5\t1\t1\t900\t9", 0),
            sys(1_020, 1_020, "0\t0\t2\t1\t950\t70\t50", 0),
            sys(2_020, 2_020, "1\t2\t2\t1\t954\t100\t90", 0),
            sys(3_020, 3_020, "1\t2\t2\t1\t954\t-\t-", 0),
        ]
        .concat();
        let down = connections(&[]);
        let minute = by_minute(&[parse(&lines)], &down, &[], ALL)[&0].clone();
        assert_eq!((minute.socket_drops, minute.softnet_drops), (1, 2));
        assert_eq!((minute.link_drops, minute.link_bytes), (4, Some(30)));
        assert_eq!(minute.link_sent, Some(40));
        assert!(minute.link_changed);
    }

    /// Depth silent from 100 ms on, with nothing unread.
    #[test]
    fn a_silence_with_nothing_unread_is_dark() {
        let counted = |queues: &[u64], connections: &Connections, depth: &[i64]| {
            let lines: String = queues
                .iter()
                .enumerate()
                .map(|(s, q)| tick(s as i64 * 1_000 + 20, (*q, 0, s as u64)))
                .collect();
            let dark = dark(&[parse(&lines)], connections, depth, ALL);
            dark.get(&0).copied().unwrap_or(0)
        };
        // The ticks 2.02 s and more after the last message: 3 to 5.
        let quiet = [0; 6];
        assert_eq!(counted(&quiet, &connected(), &[1_000]), 3);
        assert_eq!(counted(&quiet, &connected(), &[1_021]), 2);
        assert_eq!(counted(&quiet, &connected(), &[1_000, 3_000]), 1);
        // A reader that stands still has it all waiting.
        let behind = [0, 0, 0, UNREAD_BYTES, UNREAD_BYTES, UNREAD_BYTES - 1];
        assert_eq!(counted(&behind, &connected(), &[1_000]), 1);
        // Another connection starts anew.
        let two = connections(&[(0, Some(PORT)), (2_500, Some(PORT))]);
        assert_eq!(counted(&quiet, &two, &[1_000]), 1);
        assert_eq!(counted(&quiet, &connections(&[]), &[1_000]), 0);
        // So does the first tick after a pause.
        let lines = [0, 1, 9, 10, 11].map(|s| tick(s * 1_000 + 20, (0, 0, 9)));
        let paused = dark(&[parse(&lines.concat())], &connected(), &[1_000], ALL);
        assert_eq!(paused, BTreeMap::from([(0, 1)]));
    }

    #[test]
    fn unread_bytes_count_on_two_consecutive_ticks() {
        let unread = |queues: &[u64]| {
            let lines: String = queues
                .iter()
                .enumerate()
                .map(|(s, q)| tick(s as i64 * 1_000 + 20, (*q, 0, s as u64)))
                .collect();
            minutes(&lines)[&0].unread
        };
        assert!(unread(&[0, UNREAD_BYTES, UNREAD_BYTES, 0]));
        assert!(!unread(&[0, UNREAD_BYTES, UNREAD_BYTES - 1, UNREAD_BYTES]));
        assert!(!unread(&[UNREAD_BYTES]));
        // Ticks with a pause of the script between them are not consecutive.
        let apart = |gap: i64| {
            let lines = [
                tick(20, (UNREAD_BYTES, 0, 1)),
                tick(20 + gap, (UNREAD_BYTES, 0, 2)),
            ];
            minutes(&lines.concat())[&0].unread
        };
        assert!(apart(PAUSE_MS - 1) && !apart(PAUSE_MS));
        // Across a minute's edge it is evidence of both minutes.
        let lines = [
            tick(59_020, (UNREAD_BYTES, 0, 1)),
            tick(60_020, (UNREAD_BYTES, 0, 1)),
        ]
        .concat();
        let minutes = minutes(&lines);
        assert!(minutes[&0].unread && minutes[&1].unread);
    }

    /// Every way a tick can lack something the rule needs.
    #[test]
    fn an_incomplete_tick_does_not_count() {
        let complete = tick(20, (0, 0, 7));
        assert_eq!(minutes(&complete)[&0].seconds, 1);
        for (from, to) in [
            // `ss` failed, or a `sock` line is missing.
            ("\t9\t1\n", "\t9\t-\n"),
            ("\t9\t1\n", "\t9\t2\n"),
            // The counters `ss` could not tell, the RTT aside.
            ("sock\t50001\t0\t0\t7", "sock\t50001\t0\t-\t7"),
            ("sock\t50001\t0\t0\t7", "sock\t50001\t0\t0\t-"),
            // Another socket than the journal's.
            ("sock\t50001", "sock\t50002"),
            ("sys\t7020", "sys\t-"),
            ("\t0\t0\t1\t1\t0\t9", "\t-\t0\t1\t1\t0\t9"),
            ("\t0\t0\t1\t1\t0\t9", "\t0\t-\t1\t1\t0\t9"),
            ("\t0\t0\t1\t1\t0\t9", "\t0\t0\t1\t-\t0\t9"),
            ("\t0\t0\t1\t1\t0\t9", "\t0\t0\t1\t1\t-\t-"),
        ] {
            let lines = complete.replace(from, to);
            assert_ne!(lines, complete, "{from:?}");
            let minutes = minutes(&lines);
            let seconds = minutes.get(&0).map_or(0, |minute| minute.seconds);
            assert_eq!(seconds, 0, "{to:?}");
        }
        // Two sockets on one port (different peers): which one is depth?
        let double = complete.replace("\t9\t1\n", "\t9\t2\n").replacen(
            "20\tthr",
            &format!("20\tsock\t{PORT}\t0\t0\t3\t9\t40\t-\n20\tthr"),
            1,
        );
        assert_eq!(minutes(&double)[&0].seconds, 0);
        // An unknown RTT is only an unknown RTT.
        let lines = complete.replace("\t240000\n", "\t-\n");
        assert_ne!(lines, complete);
        assert_eq!(minutes(&lines)[&0].seconds, 1);
        // The journal names no port, says nothing, or says "not connected".
        let seconds = |connections: &Connections| {
            by_minute(&[parse(&complete)], connections, &[], ALL)[&0].clone()
        };
        assert_eq!(seconds(&connections(&[(0, None)])).seconds, 0);
        assert_eq!(seconds(&Connections::default()).seconds, 0);
        let down = seconds(&connections(&[]));
        assert_eq!((down.seconds, down.sampled), (1, 0));
        // Down uplink: no interface, so no counters of one.
        let lines = complete.replace("\t0\t0\t1\t1\t0\t9", "\t0\t0\t1\t0\t-\t-");
        let minute = minutes(&lines)[&0].clone();
        assert_eq!((minute.seconds, minute.link_down), (1, 1));
        // Two files of one second are one second.
        let twice = [parse(&complete), parse(&complete)];
        assert_eq!(by_minute(&twice, &connected(), &[], ALL)[&0].seconds, 1);
    }

    #[test]
    fn a_pause_needs_a_capture_that_paused_too() {
        // Ticks at 10.02 s and `gap` later, messages at `arrivals`.
        let pause = |gap: i64, arrivals: &[i64]| {
            let lines = [tick(10_020, (0, 0, 1)), tick(10_020 + gap, (0, 0, 2))].concat();
            let minute = by_minute(&[parse(&lines)], &connected(), arrivals, ALL)[&0].clone();
            (minute.pause_ms, minute.refuted_pauses, minute.seconds)
        };
        assert_eq!(pause(2_999, &[]), (None, 0, 2));
        // The seconds of a confirmed pause are accounted for.
        assert_eq!(pause(3_000, &[]), (Some(3_000), 0, 4));
        // It may begin up to a tick after the last one, and no later.
        assert_eq!(pause(3_000, &[10_030, 11_010, 13_012]).0, Some(3_000));
        assert_eq!(pause(3_000, &[11_050, 13_010]), (None, 1, 2));
        // Depth at its usual rate through the gap: only the script stood.
        let steady: Vec<i64> = (0..200).map(|i| 5_000 + i * 100).collect();
        assert_eq!(pause(8_000, &steady), (None, 1, 2));
        // Outside the window, and where the journal knows no run, no message
        // could have been seen: nothing confirms the pause.
        let lines = [tick(10_020, (0, 0, 1)), tick(18_020, (0, 0, 2))].concat();
        let cut = |window| {
            let minutes = by_minute(&[parse(&lines)], &connected(), &[], window);
            minutes.get(&0).and_then(|minute| minute.pause_ms)
        };
        assert_eq!(cut((10_020, 18_021)), Some(8_000));
        assert_eq!(cut((10_021, 18_021)), None);
        assert_eq!(cut((10_020, 18_020)), None);
        let dead = by_minute(&[parse(&lines)], &Connections::default(), &[], ALL);
        assert_eq!((dead[&0].pause_ms, dead[&0].seconds), (None, 0));
        // So do the replies the ping printed meanwhile.
        let replies: String = (1..100)
            .map(|seq| format!("{}\tprobe\tnear\t{seq}\t20000\n", 5_000 + seq * 200))
            .collect();
        let lines = [
            tick(10_020, (0, 0, 1)),
            tick(18_020, (0, 0, 2)),
            format!("5000\tprobe\tnear\tstart\n{replies}"),
        ]
        .concat();
        let minute = minutes(&lines)[&0].clone();
        assert_eq!((minute.pause_ms, minute.refuted_pauses), (None, 1));
        // Replies sent up to 9.8 s, and again from 17.95 s on. A path that
        // was dark in between lost 40 requests: the host was running.
        let resumed = |number: i64| {
            let replies: String = (1..=50)
                .map(|seq| (seq, (seq - 1) * 200))
                .chain((0..20).map(|i| (number + i, 17_950 + i * 200)))
                .map(|(seq, sent)| format!("{}\tprobe\tnear\t{seq}\t20000\n", sent + 20))
                .collect();
            let lines = [
                tick(10_020, (0, 0, 1)),
                tick(18_020, (0, 0, 2)),
                format!("0\tprobe\tnear\tstart\n{replies}"),
            ];
            let minute = minutes(&lines.concat())[&0].clone();
            (minute.pause_ms, minute.paused, minute.refuted_pauses)
        };
        assert_eq!(resumed(91), (None, 0, 1));
        // The ping stood still as well: the next number follows, or some
        // that were under way got lost.
        assert_eq!(resumed(51), (Some(8_000), 7, 0));
        assert_eq!(resumed(55), (Some(8_000), 7, 0));
        // A pause across a minute's edge is one of both minutes.
        let lines = [tick(58_020, (0, 0, 1)), tick(68_020, (0, 0, 2))].concat();
        let both = minutes(&lines);
        assert_eq!(
            (both[&0].pause_ms, both[&1].pause_ms),
            (Some(10_000), Some(10_000))
        );
        assert_eq!((both[&0].seconds, both[&1].seconds), (2, 9));
    }

    #[test]
    fn a_clock_step_is_no_pause() {
        // UTC jumps 10 s ahead while the uptime goes on by one second.
        let lines = [
            sys(20, 5_020, "0\t0\t1\t1\t0\t9", 0),
            sys(11_020, 6_020, "0\t0\t1\t1\t0\t9", 0),
        ]
        .concat();
        let minute = by_minute(&[parse(&lines)], &connections(&[]), &[], ALL)[&0].clone();
        assert_eq!(minute.pause_ms, None);
        assert_eq!(minute.refuted_pauses, 0);
        assert_eq!(minute.clock, Some((-5_000, 5_000)));
    }

    /// Replies of the near target at `(sequence number, sent at)`, each
    /// after 20 ms.
    fn near(replies: impl IntoIterator<Item = (i64, i64)>, end: Option<i64>) -> Vec<Minute> {
        let mut lines = "0\tprobe\tnear\tstart\n".to_owned();
        for (seq, sent_at) in replies {
            let at = sent_at + 20;
            lines += &format!("{at}\tprobe\tnear\t{}\t20000\n", seq % 65_536);
        }
        if let Some(end) = end {
            lines += &format!("{end}\tprobe\tnear\tend\n");
        }
        minutes(&lines).into_values().collect()
    }

    fn counts(minutes: &[Minute]) -> Vec<(u64, u64)> {
        let near = |minute: &Minute| (minute.probes[0].sent, minute.probes[0].lost);
        minutes.iter().map(near).collect()
    }

    #[test]
    fn probe_losses_are_the_missing_sequence_numbers() {
        let sent = |seq: i64| (seq, (seq - 1) * 200);
        let all = near((1..=300).map(sent), Some(60_000));
        assert_eq!(counts(&all), [(300, 0)]);
        assert_eq!(all[0].probes[0].rtts_us, vec![20_000; 300]);
        assert_eq!(all[0].probes[1], Probe::default());
        // A gap of 150 numbers from 50 s on: 50 lost in the first minute,
        // 100 in the second.
        let gap = near(
            (1..=600).filter(|s| !(251..=400).contains(s)).map(sent),
            Some(120_000),
        );
        assert_eq!(counts(&gap), [(300, 50), (300, 100)]);
        // The first replies are missing: lost since the start.
        assert_eq!(counts(&near((51..=300).map(sent), None)), [(300, 50)]);
        // Out of order and doubled, but there.
        let mixed = [1, 2, 4, 3, 3, 5].map(sent);
        assert_eq!(counts(&near(mixed, None)), [(5, 0)]);
    }

    #[test]
    fn probe_sequence_wrap() {
        // Past 65 535 the number starts at 0 again, after 3 h 38 min.
        let sent = |seq: i64| (seq, (seq - 1) * 200);
        let wrapped = near((1..=66_000).map(sent), None);
        assert_eq!(wrapped.len(), 220);
        assert!(
            counts(&wrapped)
                .iter()
                .all(|(sent, lost)| (*sent, *lost) == (300, 0))
        );
        // A loss across the wrap is counted once and no more.
        let lossy = near(
            (1..=66_000)
                .filter(|s| !(65_530..=65_540).contains(s))
                .map(sent),
            None,
        );
        let lost: u64 = counts(&lossy).iter().map(|(_, lost)| lost).sum();
        assert_eq!(lost, 11);
    }

    #[test]
    fn probe_tail_loss() {
        // The last reply was sent at 9.8 s and the file goes on to 30 s:
        // requests up to 25 s are lost, the last 5 s are not judged.
        let sent = |seq: i64| (seq, (seq - 1) * 200);
        let mut lines = "0\tprobe\tnear\tstart\n".to_owned();
        for (seq, sent_at) in (1..=50).map(sent) {
            lines += &format!("{}\tprobe\tnear\t{seq}\t20000\n", sent_at + 20);
        }
        let tail = minutes(&(lines + &tick(30_000, (0, 0, 1))));
        assert_eq!(counts(&[tail[&0].clone()]), [(126, 76)]);
        // A target that never answered is lost as a whole, not absent.
        let none = minutes(&format!(
            "0\tprobe\tnear\tstart\n{}",
            tick(30_000, (0, 0, 1))
        ));
        let (all, lost) = counts(&[none[&0].clone()])[0];
        assert_eq!(all, lost);
        assert!((124..=126).contains(&lost), "{lost}");
        // A ping that ended sends nothing: no requests, so no losses.
        let ended = near((1..=50).map(sent), Some(10_000));
        assert_eq!(counts(&ended), [(50, 0)]);
        // A new ping counts from 1 again, on its own.
        let lines = "0\tprobe\tfar\tstart\n20\tprobe\tfar\t1\t20000\n220\tprobe\tfar\t2\t20000\n\
                     400\tprobe\tfar\tend\n1000\tprobe\tfar\tstart\n1020\tprobe\tfar\t1\t20000\n";
        let probe = minutes(lines)[&0].probes[1].clone();
        assert_eq!((probe.sent, probe.lost), (3, 0));
    }

    #[test]
    fn evidence_line_faults() {
        let good = tick(20, (0, 0, 1));
        let whole = parse(&good);
        assert_eq!(whole.skipped, 0);
        // An unknown kind is none of ours, now or later.
        let unknown = parse(&format!("5\tgpu\t1\t2\n{good}#note\n\n"));
        assert_eq!((unknown.skipped, &unknown.ticks), (0, &whole.ticks));
        // Torn by a kill, and damaged: counted, and the rest still reads.
        for bad in [
            "1020\tsys\t8020\t1.5",
            "1020\tsys\t8020\t1.5\t0.10\t-\t0.00\t0\t0\t1\t1\t0\t9\tone\n",
            "1020\tsys\t8020\t1.5\t0.10\t-\t0.00\t0\t0\t1\t1\t0\t9\tx\t0\n",
            "1020\tsys\t8020\t1.5\t0.10\t-\t0.00\t0\t0\t1\t1\t0\t9\t5\t5\t0\n",
            "1020\tsock\t70000\t0\t0\t7\t9\t40\t1\n",
            "1020\tprobe\tnear\t-7\t20\n",
            "1020\tprobe\tmiddle\t7\t20\n",
            "10x0\tthr\tmie-depth\t1\t2\n",
            "1020\tthr\tmie-depth\t1\n",
        ] {
            let read = parse(&format!("{good}{bad}"));
            assert_eq!((read.skipped, &read.ticks), (1, &whole.ticks), "{bad:?}");
        }
        // The last line without its line end may be cut inside a number.
        let cut = parse(&format!("{good}1020\tprobe\tnear\t7\t2000"));
        assert_eq!((cut.skipped, cut.replies_at.len()), (1, 0));
        // Not this format.
        for header in ["", "#mie-evidence 2\n", "#mie-evidence 10\n", "20\tsys\n"] {
            let error = Evidence::parse(format!("{header}{good}").as_bytes());
            assert!(error.is_err(), "{header:?}");
        }
        assert!(Evidence::parse(b"").is_err());
        assert!(
            Evidence::parse(HEADER.as_bytes()).is_err(),
            "cut in the header"
        );
    }

    #[test]
    fn only_the_uplink_s_type_is_read() {
        let at = |line: &str| {
            let read = parse(&format!(
                "{}{line}{}",
                tick(20, (0, 0, 1)),
                tick(1_020, (0, 0, 2))
            ));
            let minute = by_minute(std::slice::from_ref(&read), &connected(), &[], ALL)[&0].clone();
            (minute.uplink, read.skipped)
        };
        assert_eq!(at("1020\tlink\t1\tmobile\t1\n"), (Some("mobile"), 0));
        assert_eq!(at("1020\tlink\t1\tnone\t0\n"), (Some("none"), 0));
        assert_eq!(at("1020\tlink\t1\twlan0\t1\n"), (None, 1));
        assert_eq!(at(""), (None, 0));
    }

    #[test]
    fn minutes_add_up() {
        let mut sum = Minute::default();
        let probe = |sent, lost| Probe {
            sent,
            lost,
            rtts_us: vec![sent],
        };
        for i in 1..=2 {
            sum.add(&Minute {
                seconds: 60,
                sampled: 59,
                segments: 100 * i,
                out_of_order: i,
                rtts_us: vec![i],
                socket_drops: 1,
                softnet_drops: 3,
                segments_peak: 9,
                behind: 5,
                dark: 6,
                link_drops: 2,
                link_down: 3,
                probes: [probe(300, i), probe(200, 0)],
                ..Minute::default()
            });
        }
        assert_eq!((sum.seconds, sum.sampled), (120, 118));
        assert_eq!((sum.segments, sum.out_of_order), (300, 3));
        assert_eq!((sum.socket_drops, sum.softnet_drops), (2, 6));
        assert_eq!((sum.link_drops, sum.link_down), (4, 6));
        assert_eq!((sum.segments_peak, sum.behind, sum.dark), (9, 10, 12));
        assert_eq!(sum.rtts_us, [1, 2]);
        assert_eq!((sum.probes[0].sent, sum.probes[0].lost), (600, 3));
        assert_eq!(sum.probes[1].rtts_us, [200, 200]);
    }
}
