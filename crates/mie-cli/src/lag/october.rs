//! A model of the October episodes under the classification rule (ADR-069
//! D7): how many of them would have ended as a network stall?
//!
//! October has no evidence files, so this is a model and no measurement.
//! From the stored runs come the stalled minutes of every episode, each
//! session's share of late `markPrice` messages, taken as its loss (stalled
//! and other minutes), the median rate of depth in its stalled minutes, and
//! the median life of a connection, 78 s. Assumed are 1 400 B a segment, a
//! round trip of 240 ms, loss on the way that depth and both pings share,
//! bursts of 1 s on average, and 2 % of the script's ticks missing.
//!
//! What arrives out of order is not set but follows from the loss: a lost
//! segment comes a round trip and three segments later, or after timeouts
//! that double when its retransmission is lost too, and whatever arrives
//! before it is out of order. The evidence is then read and judged by the
//! code of the report.
//!
//! The other half of the model has the session's loss on the route of depth
//! alone, where no ping sees it. The uplink then loses its usual share, that
//! of the other minutes, in gaps of 2 s on average, for depth and both
//! pings. No such episode belongs to the uplink or to the way to the far
//! target, so a place on either is wrong.

use super::classify::{Class, Place, Stalled, Usual, classify, complete};
use super::connections::Connections;
use super::evidence::{Evidence, by_minute};
use serde_json::json;
use std::fmt::Write as _;

/// The session's name, its loss in stalled and in other minutes (percent),
/// its segments a second, and the stalled minutes of its episodes, whole
/// silent ones aside.
type Session = (&'static str, f64, f64, f64, &'static [usize]);

static SESSIONS: [Session; 4] = [
    (
        "s3",
        6.07,
        0.57,
        19.5,
        &[3, 2, 3, 6, 14, 2, 18, 2, 39, 28, 3, 3, 3],
    ),
    ("s4", 3.31, 0.07, 30.1, &[11, 2, 189, 7, 2]),
    ("s1r", 1.44, 0.07, 34.3, &[9, 7, 6, 5, 13]),
    ("s2r", 0.98, 0.13, 41.6, &[5, 19, 2, 6, 3, 7, 16, 3, 3, 6]),
];

/// The loss inside a burst, percent; 0 is loss without bursts.
const BURSTS: [f64; 3] = [0.0, 10.0, 30.0];
/// How likely a burst goes on for another tenth of a second is one minus
/// this: 1 s on average, and 2 s for a gap of the uplink.
const BURST_ENDS: f64 = 0.1;
const GAP_ENDS: f64 = 0.05;
const SEEDS: u64 = 4;
/// Minutes without a stall before each episode.
const BEFORE: usize = 6;

/// What `ping -i 0.2` really sends in a minute.
const PINGS: usize = 298;

const RTT_MS: f64 = 240.0;
const TIMEOUT_MS: f64 = RTT_MS + 200.0;

/// The minimal standard generator.
struct Random(u64);

impl Random {
    /// Uniform in (0, 1).
    fn uniform(&mut self) -> f64 {
        self.0 = self.0 * 48_271 % 2_147_483_647;
        self.0 as f64 / 2_147_483_647.0
    }

    fn happens(&mut self, share: f64) -> bool {
        self.uniform() < share
    }
}

/// Where the loss of the stalled minutes is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lost {
    /// On the way that depth and both pings share.
    Shared,
    /// On the route of depth alone.
    Route,
}

/// The loss on the way in every tenth of a second, 0 to 1.
fn losses(
    random: &mut Random,
    minutes: usize,
    (stalled, other): (f64, f64),
    (burst, ends): (f64, f64),
) -> Vec<f64> {
    let mut lossy = false;
    let slots = 0..(BEFORE + minutes) * 600;
    slots
        .map(|slot| {
            let mean = if slot < BEFORE * 600 { other } else { stalled } / 100.0;
            if burst == 0.0 {
                return mean;
            }
            // Bursts begin as often as the mean asks for.
            let share = mean / (burst / 100.0);
            let change = if lossy {
                ends
            } else {
                ends * share / (1.0 - share)
            };
            lossy ^= random.happens(change);
            if lossy { burst / 100.0 } else { 0.0 }
        })
        .collect()
}

/// When the segments of a connection up from `from` to `to` arrive, and
/// whether each is out of order.
fn segments(
    random: &mut Random,
    lost: impl Fn(f64) -> f64,
    rate: f64,
    (from, to): (f64, f64),
) -> Vec<(f64, bool)> {
    let step = 1_000.0 / rate;
    let mut arrivals = Vec::new();
    // The latest arrival of any segment sent before.
    let mut latest = from;
    let mut due = from + step;
    while due < to {
        let mut at = due;
        if random.happens(lost(at)) {
            at += RTT_MS + 3.0 * step;
            let mut timeout = TIMEOUT_MS;
            while random.happens(lost(at)) {
                at += timeout;
                timeout *= 2.0;
            }
        }
        if at < to {
            arrivals.push((at, at < latest));
        }
        latest = latest.max(at);
        due += step;
    }
    arrivals.sort_by(|a, b| a.0.total_cmp(&b.0));
    arrivals
}

/// The connection that is up: its port, its end, and its segments.
struct Connection {
    port: usize,
    to: f64,
    arrivals: Vec<(f64, bool)>,
}

/// The verdict on one episode of `minutes` stalled minutes.
fn episode(
    session: &Session,
    minutes: usize,
    (burst, place): (f64, Lost),
    seed: u64,
) -> super::classify::Verdict {
    let (_, stalled, other, rate, _) = *session;
    let mut random = Random(seed);
    let loss = losses(&mut random, minutes, (stalled, other), (burst, BURST_ENDS));
    let gaps = match place {
        Lost::Shared => Vec::new(),
        Lost::Route => losses(&mut random, minutes, (other, other), (100.0, GAP_ENDS)),
    };
    let on_the_way = |at: f64| loss[((at / 100.0) as usize).min(loss.len() - 1)];
    let gap = |at: f64| gaps.get((at / 100.0) as usize).copied().unwrap_or(0.0);
    let lost = |at: f64| on_the_way(at).max(gap(at));
    let ping_lost = |at: f64| match place {
        Lost::Shared => on_the_way(at),
        Lost::Route => gap(at),
    };
    let end = (BEFORE + minutes) as f64 * 60_000.0;

    // The connections: one for the minutes before, then one after another.
    let mut spans = Vec::new();
    let mut from = 0.0;
    let mut first = true;
    while from < end {
        let life = -random.uniform().ln() * 78_000.0 / std::f64::consts::LN_2;
        let life = if first {
            BEFORE as f64 * 60_000.0 + life
        } else {
            life
        };
        first = false;
        spans.push((from, (from + life).min(end)));
        from += life + 700.0;
    }
    let mut journal = vec![json!({"type": "run_start", "run_id": "a", "at_ms": 0})];
    let port = |number: usize| 40_000 + number;
    for (number, (from, to)) in spans.iter().enumerate() {
        let line = |kind: &str, at: f64| {
            json!({"type": kind, "run_id": "a", "at_ms": at.ceil() as i64, "stream": "depth",
                "local_port": port(number)})
        };
        journal.push(line("connected", *from));
        if *to < end {
            journal.push(line("disconnected", *to));
        }
    }
    journal.push(json!({"type": "run_end", "run_id": "a", "at_ms": end as i64}));
    let journal: String = journal.iter().map(|line| format!("{line}\n")).collect();

    let mut text = "#mie-evidence 1\n".to_owned();
    let mut spans = spans.into_iter().enumerate().peekable();
    let mut open: Option<Connection> = None;
    for second in 0..(BEFORE + minutes) * 60 {
        let at = second * 1_000 + 20;
        let now = at as f64;
        while let Some((number, span)) = spans.next_if(|(_, (from, _))| from.ceil() <= now) {
            open = Some(Connection {
                port: port(number),
                to: span.1,
                arrivals: segments(&mut random, lost, rate, span),
            });
        }
        if random.happens(0.02) {
            continue;
        }
        let up = open.as_ref().filter(|open| open.to.ceil() > now);
        if let Some(Connection { port, arrivals, .. }) = up {
            let seen = arrivals.partition_point(|(at, _)| *at <= now);
            let out_of_order = arrivals[..seen].iter().filter(|(_, late)| *late).count();
            let bytes = seen * 1_400;
            writeln!(
                text,
                "{at}\tsock\t{port}\t0\t{out_of_order}\t{seen}\t{bytes}\t40\t240000"
            )
            .unwrap();
        }
        let sockets = usize::from(up.is_some());
        writeln!(
            text,
            "{at}\tsys\t{at}\t1.5\t0\t0\t0\t0\t0\t1\t1\t0\t9\t{sockets}"
        )
        .unwrap();
    }
    for (target, rtt) in [("near", 20), ("far", 240)] {
        writeln!(text, "0\tprobe\t{target}\tstart").unwrap();
        for number in 0..(BEFORE + minutes) * PINGS {
            let sent = number * 60_000 / PINGS;
            if !random.happens(ping_lost(sent as f64)) {
                let (at, sequence) = (sent + rtt, (number + 1) % 65_536);
                writeln!(text, "{at}\tprobe\t{target}\t{sequence}\t{rtt}000").unwrap();
            }
        }
    }

    let runs = super::spans(journal.as_bytes(), "binance-um", "BTCUSDT");
    let connections = Connections::read(journal.as_bytes(), &runs);
    let evidence = Evidence::parse(text.as_bytes()).unwrap();
    assert_eq!(evidence.skipped, 0);
    let seen = by_minute(&[evidence], &connections, &[], (0, end as i64));
    let minute = |minute: usize| seen.get(&(minute as i64)).cloned().unwrap_or_default();
    let mut usual = Usual::default();
    for before in (0..BEFORE).map(minute).filter(complete) {
        usual.minutes += 1;
        usual.sum.add(&before);
    }
    let stalled: Vec<Stalled> = (BEFORE..BEFORE + minutes)
        .map(|number| Stalled {
            now: minute(number),
            before: minute(number - 1),
        })
        .collect();
    classify(&stalled, &usual)
}

/// Episodes, those that end as a network stall, those of them on the local
/// uplink or on the way to the far target, and those the pings confirmed
/// (N4).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Share {
    of: u32,
    network: u32,
    local: u32,
    transit: u32,
    confirmed: u32,
}

fn shares(session: &Session, burst: f64, place: Lost) -> Share {
    let mut share = Share::default();
    for seed in 1..=SEEDS {
        for (number, minutes) in session.4.iter().enumerate() {
            let seed = seed * 1_000 + number as u64;
            let verdict = episode(session, *minutes, (burst, place), seed);
            assert!(
                matches!(verdict.class, Class::Network | Class::Undetermined),
                "{verdict:?}"
            );
            share.of += 1;
            share.network += u32::from(verdict.class == Class::Network);
            share.local += u32::from(verdict.place == Some(Place::Local));
            share.transit += u32::from(verdict.place == Some(Place::Transit));
            let n4 = verdict
                .reasons
                .iter()
                .any(|reason| reason.starts_with("N4"));
            share.confirmed += u32::from(n4 && verdict.class == Class::Network);
        }
    }
    assert!(share.confirmed <= share.local && share.local <= share.network);
    assert!(share.network <= share.of);
    share
}

/// The shares by session and [`BURSTS`].
fn table(place: Lost) -> Vec<[Share; 3]> {
    std::thread::scope(|scope| {
        let rows: Vec<_> = SESSIONS
            .iter()
            .map(|session| scope.spawn(move || BURSTS.map(|burst| shares(session, burst, place))))
            .collect();
        rows.into_iter().map(|row| row.join().unwrap()).collect()
    })
}

#[test]
fn most_october_episodes_end_as_the_network() {
    let table = table(Lost::Shared);
    // How many of 52, 20, 20 and 40, as ADR-069 D7 has them. N4 alone finds
    // 8 of the third row and 9 of the last.
    let network: Vec<_> = table.iter().map(|row| row.map(|s| s.network)).collect();
    assert_eq!(
        network,
        [[52, 52, 52], [20, 20, 19], [20, 20, 16], [40, 27, 11]],
        "{table:?}"
    );
    let confirmed: Vec<_> = table.iter().map(|row| row.map(|s| s.confirmed)).collect();
    assert_eq!(confirmed, [[0; 3], [0; 3], [0, 0, 8], [0, 0, 9]]);
}

/// Loss that no ping sees, beside the ordinary gaps of the uplink: how many
/// of 52, 20, 20 and 40 are placed on the uplink all the same.
#[test]
fn loss_on_the_route_alone_is_rarely_placed_wrong() {
    let table = table(Lost::Route);
    let local: Vec<_> = table.iter().map(|row| row.map(|s| s.local)).collect();
    assert_eq!(local, [[1, 1, 2], [0; 3], [0; 3], [0; 3]], "{table:?}");
    let transit: Vec<_> = table.iter().map(|row| row.map(|s| s.transit)).collect();
    assert_eq!(transit, [[0; 3]; 4], "{table:?}");
}
