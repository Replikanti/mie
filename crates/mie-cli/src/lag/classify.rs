//! The stall classification rule of ADR-069: host, network or exchange.
//!
//! A pure function of the evidence of one episode. A wrong class is worse
//! than none (one classified episode ends the measurement of #236), so
//! every doubt is *undetermined*. In particular "exchange" is what is left
//! when nothing else shows, and nothing may be missing for it.

use super::evidence::{Minute, PINGS_PER_MINUTE, Probe, UNREAD_BYTES, median};

/// The share of an episode's seconds that need complete evidence, percent.
pub(super) const COMPLETE_PCT: u64 = 95;

/// UTC against uptime moved by this much: the clock was set, and every lag
/// around it is suspect.
const CLOCK_STEP_MS: i64 = 100;

/// Drops per data segment of the depth connection, per mille (H3).
const DROPS_PERMILLE: u64 = 10;

/// Out-of-order segments per data segment, per mille: a loss that stalls
/// (N1), and as good as none.
const LOSS_PERMILLE: u64 = 50;
const CLEAN_PERMILLE: u64 = 10;

/// Lost pings of the near target that mean the path is down, per mille (N2).
const DOWN_PERMILLE: u64 = 500;

/// A median RTT this much over the usual one is a queue (N3).
const QUEUE_US: u64 = 200_000;

/// Lost pings that place a loss, and that rule one out, per mille.
const PLACE_PERMILLE: u64 = 5;
const NO_LOSS_PERMILLE: u64 = 2;

/// A place needs this many stalled minutes and pings per target. As many
/// unstalled minutes are needed to say what is usual.
const PLACE_MINUTES: u64 = 3;
const PLACE_PINGS: u64 = 900;

/// The `markPrice` p99 that is late: the stall bound of the report.
const MARK_LATE_MS: i64 = super::STALL_P99_MS;

/// Nothing from depth for this long is a silence: a shorter one cannot make
/// a message late by the stall bound of the report.
const SILENT_MS: i64 = super::STALL_P99_MS;

/// Fewer segments cannot show a share of 1 %.
const SHARE_SEGMENTS: u64 = 1_000 / CLEAN_PERMILLE;

/// Where a stall came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Class {
    Host,
    Network,
    Exchange,
    Undetermined,
}

impl Class {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Host => "host",
            Self::Network => "network",
            Self::Exchange => "exchange",
            Self::Undetermined => "undetermined",
        }
    }
}

/// Where on the network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Place {
    /// The local uplink or its operator.
    Local,
    Transit,
    /// The route to the exchange, or its edge.
    Route,
    Undetermined,
}

impl Place {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Local => "local-uplink-or-operator",
            Self::Transit => "transit",
            Self::Route => "route-to-exchange-or-its-edge",
            Self::Undetermined => "undetermined",
        }
    }
}

/// One stalled minute, and the minute before it: a backlog outlives its
/// cause.
#[derive(Debug, Clone, Default)]
pub(super) struct Stalled {
    pub(super) now: Minute,
    pub(super) before: Minute,
}

/// The unstalled minutes outside episodes whose evidence is complete.
#[derive(Debug, Clone, Default)]
pub(super) struct Usual {
    pub(super) minutes: u64,
    pub(super) sum: Minute,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Verdict {
    pub(super) class: Class,
    /// Only a network class has one.
    pub(super) place: Option<Place>,
    pub(super) reasons: Vec<String>,
}

/// Whether the minute has evidence for enough of its seconds.
pub(super) fn complete(minute: &Minute) -> bool {
    minute.seconds * 100 >= COMPLETE_PCT * 60
}

/// Whether `part` of `whole` is at least `permille` of it. A part of
/// nothing is.
fn reaches(part: u64, whole: u64, permille: u64) -> bool {
    part > 0 && part.saturating_mul(1_000) >= whole.saturating_mul(permille)
}

/// Whether the share `part` of `whole` is at least `permille` over the
/// usual share; `false` when either share is not known.
fn stands_out(part: u64, whole: u64, usual: (u64, u64), permille: u64) -> bool {
    let [part, whole, usual_part, usual_whole, permille] =
        [part, whole, usual.0, usual.1, permille].map(i128::from);
    whole > 0
        && usual_whole > 0
        && (part * usual_whole - usual_part * whole) * 1_000 >= permille * whole * usual_whole
}

/// Whether the pings of `minutes` minutes were sent, so that a loss would
/// show.
fn probed(probe: &Probe, minutes: u64) -> bool {
    probe.sent * 100 >= COMPLETE_PCT * PINGS_PER_MINUTE * minutes && probe.sent > 0
}

/// A share in percent, for the reasons.
fn pct(part: u64, whole: u64) -> String {
    if whole == 0 {
        return "-".to_owned();
    }
    let hundredths = u128::from(part) * 10_000 / u128::from(whole);
    format!("{}.{:02} %", hundredths / 100, hundredths % 100)
}

impl Minute {
    fn drops(&self) -> u64 {
        self.local_drops + self.link_drops
    }

    /// Whether the depth reader or the whole host stood still.
    fn held_up(&self) -> bool {
        self.unread || self.pause_ms.is_some()
    }

    /// Whether the path was down: nothing got through, on any connection.
    fn path_down(&self) -> bool {
        let near = &self.probes[0];
        self.wide && (self.link_down > 0 || reaches(near.lost, near.sent, DOWN_PERMILLE))
    }

    /// Whether the reader never was a second behind: less was unread at every
    /// tick than arrived in a second, and less than H1 asks for twice.
    fn kept_up(&self) -> bool {
        self.unread_max
            .is_some_and(|unread| unread < UNREAD_BYTES && unread * 60 < self.bytes)
    }

    /// Whether the thin stream of the same route arrived whole and in time:
    /// `markPrice` is pushed once a second.
    fn mark_on_time(&self) -> bool {
        !self.wide
            && self.mark.is_some_and(|(messages, p99)| {
                messages * 100 >= COMPLETE_PCT * 60 && p99 < MARK_LATE_MS
            })
    }

    /// Whether the depth connection received enough to show a loss, and
    /// shows none.
    fn no_loss(&self) -> bool {
        self.segments >= SHARE_SEGMENTS
            && !reaches(self.out_of_order, self.segments, CLEAN_PERMILLE)
    }
}

/// The signals of an episode against the unstalled minutes.
struct Signals<'a> {
    stalled: &'a [Stalled],
    /// The sum of the stalled minutes.
    sum: Minute,
    /// The sum of the unstalled ones, when there are enough.
    usual: Option<&'a Minute>,
}

impl Signals<'_> {
    /// Whether each stalled minute, or the minute before it, passes `test`.
    fn covers(&self, test: impl Fn(&Minute) -> bool) -> bool {
        self.stalled.iter().all(|s| test(&s.now) || test(&s.before))
    }

    fn any(&self, test: impl Fn(&Minute) -> bool) -> bool {
        self.stalled.iter().any(|s| test(&s.now))
    }

    /// Whether the median of `rtts_us` is a queue over the usual one.
    /// `None` when either is not known.
    fn queued(&self, rtts_us: impl Fn(&Minute) -> &[u64], minute: &Minute) -> Option<bool> {
        let usual = median(rtts_us(self.usual?))?;
        Some(median(rtts_us(minute))? >= usual + QUEUE_US)
    }

    fn near_queue(&self, minute: &Minute) -> bool {
        self.queued(|m| &m.probes[0].rtts_us, minute) == Some(true)
    }

    /// H3 stands out from the usual drops.
    fn unusual_drops(&self) -> bool {
        self.usual.is_some_and(|usual| {
            let share = (usual.drops(), usual.segments);
            stands_out(self.sum.drops(), self.sum.segments, share, DROPS_PERMILLE)
        })
    }

    /// N1 stands out from the usual share.
    fn unusual_loss(&self) -> bool {
        self.usual.is_some_and(|usual| {
            let share = (usual.out_of_order, usual.segments);
            stands_out(
                self.sum.out_of_order,
                self.sum.segments,
                share,
                LOSS_PERMILLE,
            )
        })
    }

    /// N2 in one minute, and not usual.
    fn unusual_outage(&self, minute: &Minute) -> bool {
        self.usual.is_some_and(|usual| {
            let near = &minute.probes[0];
            let share = (usual.probes[0].lost, usual.probes[0].sent);
            minute.path_down()
                && ((minute.link_down > 0 && usual.link_down == 0)
                    || stands_out(near.lost, near.sent, share, DOWN_PERMILLE))
        })
    }

    /// What speaks against "exchange": every piece of evidence that is
    /// missing, and every trace of something else. Empty when nothing does.
    fn against_exchange(&self) -> Vec<String> {
        let mut against = Vec::new();
        let mut check = |passes: bool, reason: &str| {
            if !passes {
                against.push(reason.to_owned());
            }
        };
        let all = |test: &dyn Fn(&Minute) -> bool| self.stalled.iter().all(|s| test(&s.now));
        let count = self.stalled.len() as u64;
        // With the minute before the episode: it may hold the cause.
        let mut longer = self.sum.clone();
        for first in self.stalled.iter().take(1) {
            longer.add(&first.before);
        }
        check(
            self.sum.sampled * 100 >= COMPLETE_PCT * 60 * count,
            "the depth connection was not up all the time",
        );
        check(
            all(&Minute::no_loss),
            "a stalled minute with too few segments, or 1 % or more of them out of order",
        );
        check(
            all(&|m| m.clock.is_some()),
            "a stalled minute without evidence",
        );
        for (target, name) in [(0, "near"), (1, "far")] {
            let probe = &self.sum.probes[target];
            check(
                all(&|m| probed(&m.probes[target], 1)),
                &format!("pings to the {name} target are missing"),
            );
            let with_before = &longer.probes[target];
            check(
                !reaches(probe.lost, probe.sent, NO_LOSS_PERMILLE)
                    && !reaches(with_before.lost, with_before.sent, NO_LOSS_PERMILLE),
                &format!("{} {name} pings lost", pct(probe.lost, probe.sent)),
            );
            check(
                self.queued(|m| &m.probes[target].rtts_us, &self.sum) == Some(false),
                &format!("the {name} round trip is not known to be as usual"),
            );
        }
        check(
            all(&|m| !m.rtts_us.is_empty())
                && self.queued(|m| &m.rtts_us, &self.sum) == Some(false),
            "the round trip of the depth connection is not known to be as usual",
        );
        check(
            all(&Minute::mark_on_time),
            "markPrice was late or missing too",
        );
        check(
            all(&|m| m.depth_messages > 0),
            "a stalled minute without a depth message",
        );
        // Nothing arrives, so nothing shows a loss either: a stream the
        // exchange holds back looks like one that is lost on the way.
        check(
            all(&|m| m.depth_gap_ms.is_some_and(|gap| gap < SILENT_MS)),
            "the depth connection fell silent, which a blackout of its route does too",
        );
        check(
            all(&Minute::kept_up),
            "a second's worth of bytes or more was unread once",
        );
        check(
            all(&|m| m.refuted_pauses == 0),
            "the script stood still for a while",
        );
        // The minute before each stalled one, and so the one before the
        // episode, holds no other cause either.
        let quiet = |m: &Minute| {
            m.link_down == 0
                && !m.link_changed
                && !m.held_up()
                && m.probes.iter().all(|probe| probed(probe, 1))
                && !reaches(m.out_of_order, m.segments, CLEAN_PERMILLE)
        };
        check(
            self.stalled
                .iter()
                .all(|s| quiet(&s.now) && quiet(&s.before) && complete(&s.before)),
            "something else happened in the episode or the minute before it, or that minute \
             lacks evidence",
        );
        against
    }

    /// Where on the network a stall came from.
    fn place(&self) -> (Place, String) {
        let [near, far] = &self.sum.probes;
        let minutes = self.stalled.len() as u64;
        let losses = format!(
            "pings lost: near {} of {}, far {} of {}",
            near.lost, near.sent, far.lost, far.sent
        );
        let enough = |probe: &Probe| probe.sent >= PLACE_PINGS && probed(probe, minutes);
        if minutes < PLACE_MINUTES || !enough(near) || !enough(far) {
            let few = format!("{losses}, too few to place the loss");
            return (Place::Undetermined, few);
        }
        let lossy = |target: usize| {
            let probe = &self.sum.probes[target];
            self.usual.is_some_and(|usual| {
                let share = (usual.probes[target].lost, usual.probes[target].sent);
                stands_out(probe.lost, probe.sent, share, PLACE_PERMILLE)
            })
        };
        let clean = |probe: &Probe| !reaches(probe.lost, probe.sent, NO_LOSS_PERMILLE);
        let place = if lossy(0) {
            Place::Local
        } else if clean(near) && lossy(1) {
            Place::Transit
        } else if clean(near) && clean(far) {
            Place::Route
        } else {
            Place::Undetermined
        };
        (place, losses)
    }
}

/// UTC against uptime over the episode and the minute before it: how far
/// apart its smallest and largest difference are.
fn clock_step(stalled: &[Stalled]) -> i64 {
    let clocks = stalled
        .iter()
        .flat_map(|s| [s.before.clock, s.now.clock])
        .flatten();
    let (low, high) = clocks.fold((i64::MAX, i64::MIN), |(low, high), clock| {
        (low.min(clock.0), high.max(clock.1))
    });
    high.saturating_sub(low).max(0)
}

/// The rule.
pub(super) fn classify(stalled: &[Stalled], usual: &Usual) -> Verdict {
    let undetermined = |reasons: Vec<String>| Verdict {
        class: Class::Undetermined,
        place: None,
        reasons,
    };
    let mut sum = Minute::default();
    for minute in stalled {
        sum.add(&minute.now);
    }
    let expected = 60 * stalled.len() as u64;
    if sum.seconds == 0 {
        return undetermined(vec!["no evidence".to_owned()]);
    }
    if sum.seconds * 100 < COMPLETE_PCT * expected {
        return undetermined(vec![format!(
            "complete evidence for {} of {expected} seconds",
            sum.seconds
        )]);
    }
    let step = clock_step(stalled);
    if step >= CLOCK_STEP_MS {
        return undetermined(vec![format!("the clock was set by {step} ms")]);
    }

    let signals = Signals {
        stalled,
        sum,
        usual: (usual.minutes >= PLACE_MINUTES).then_some(&usual.sum),
    };
    let sum = &signals.sum;
    let unread = signals.any(|m| m.unread);
    let paused = signals.any(|m| m.pause_ms.is_some());
    let drops = reaches(sum.drops(), sum.segments, DROPS_PERMILLE);
    let loss = reaches(sum.out_of_order, sum.segments, LOSS_PERMILLE);
    let outage = signals.any(Minute::path_down);
    let queue = signals.near_queue(sum);

    let share = pct(sum.out_of_order, sum.segments);
    let mut reasons = Vec::new();
    if unread {
        let most = stalled.iter().filter_map(|s| s.now.unread_max).max();
        reasons.push(format!("H1: up to {} bytes unread", most.unwrap_or(0)));
    }
    if paused {
        let longest = stalled.iter().filter_map(|s| s.now.pause_ms).max();
        reasons.push(format!(
            "H2: the host paused for {} ms",
            longest.unwrap_or(0)
        ));
    }
    if drops {
        reasons.push(format!(
            "H3: the host dropped {} packets for {} data segments",
            sum.drops(),
            sum.segments
        ));
    }
    if loss {
        reasons.push(format!("N1: {share} of the segments out of order"));
    }
    if outage {
        reasons.push("N2: the path was down".to_owned());
    }
    if queue {
        reasons.push("N3: the near round trip shows a queue".to_owned());
    }
    let mut end = |class: Class, place: Option<Place>, reason: String| {
        reasons.push(reason);
        Verdict {
            class,
            place,
            reasons: std::mem::take(&mut reasons),
        }
    };

    let host = unread || paused || drops;
    if host && (outage || queue || (loss && !drops)) {
        let both = "host and network signals at once";
        return end(Class::Undetermined, None, both.to_owned());
    }
    if host {
        if !drops && reaches(sum.out_of_order, sum.segments, CLEAN_PERMILLE) {
            let lossy = format!("but {share} of the segments out of order");
            return end(Class::Undetermined, None, lossy);
        }
        // A share that is not unusual explains nothing, here and below.
        let dropped = drops && signals.unusual_drops();
        if drops && !dropped {
            let usual = "but the drops do not stand out from the unstalled minutes";
            return end(Class::Undetermined, None, usual.to_owned());
        }
        let covered = signals
            .covers(|m| m.held_up() || (dropped && reaches(m.drops(), m.segments, DROPS_PERMILLE)));
        return if covered {
            let covers = "in every stalled minute or the one before";
            end(Class::Host, None, covers.to_owned())
        } else {
            let part = "but not in every stalled minute";
            end(Class::Undetermined, None, part.to_owned())
        };
    }
    if loss || outage || queue {
        let lossy = loss && signals.unusual_loss();
        let covered = signals.covers(|m| {
            (lossy && reaches(m.out_of_order, m.segments, CLEAN_PERMILLE))
                || signals.unusual_outage(m)
                || (queue && signals.near_queue(m))
        });
        return if covered {
            let (place, why) = signals.place();
            end(Class::Network, Some(place), why)
        } else {
            let part = "but not in every stalled minute, or no more than in unstalled ones";
            end(Class::Undetermined, None, part.to_owned())
        };
    }
    let against = signals.against_exchange();
    if against.is_empty() {
        let clean = format!("no other signal: {share} of the segments out of order, no ping loss");
        end(Class::Exchange, None, clean)
    } else {
        let doubts = format!("no signal, and not the exchange: {}", against.join(", "));
        end(Class::Undetermined, None, doubts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a case changes in a minute, and its name.
    type Change = (&'static str, fn(&mut Minute));

    /// A complete minute without any signal: 2 000 segments, both targets
    /// answer, `markPrice` on time.
    fn clean() -> Minute {
        let probe = |rtt_us| Probe {
            sent: 300,
            lost: 0,
            rtts_us: vec![rtt_us; 300],
        };
        Minute {
            seconds: 60,
            sampled: 60,
            unread_max: Some(0),
            segments: 2_000,
            bytes: 1_800_000,
            last_receive_ms: Some(100),
            rtts_us: vec![240_000; 60],
            clock: Some((1_000, 1_000)),
            probes: [probe(20_000), probe(250_000)],
            mark: Some((60, 180)),
            depth_messages: 600,
            depth_gap_ms: Some(120),
            ..Minute::default()
        }
    }

    fn usual_of(minute: &Minute, minutes: u64) -> Usual {
        let mut sum = Minute::default();
        for _ in 0..minutes {
            sum.add(minute);
        }
        Usual { minutes, sum }
    }

    fn usual() -> Usual {
        usual_of(&clean(), 100)
    }

    /// `n` stalled minutes changed by `change`, after a clean minute.
    fn episode(n: usize, change: impl Fn(&mut Minute)) -> Vec<Stalled> {
        let mut now = clean();
        change(&mut now);
        let mut minutes = vec![
            Stalled {
                now,
                before: clean()
            };
            n
        ];
        for i in 1..n {
            minutes[i].before = minutes[i - 1].now.clone();
        }
        minutes
    }

    /// The class and place of four such minutes.
    fn judge(change: impl Fn(&mut Minute)) -> (Class, Option<Place>) {
        let verdict = classify(&episode(4, change), &usual());
        assert!(!verdict.reasons.is_empty(), "a verdict says why");
        (verdict.class, verdict.place)
    }

    fn class(change: impl Fn(&mut Minute)) -> Class {
        judge(change).0
    }

    // The signals, as minutes show them.
    fn h1(m: &mut Minute) {
        m.unread = true;
        m.unread_max = Some(97_312);
    }
    fn pause(m: &mut Minute) {
        m.pause_ms = Some(8_000);
    }
    /// 1 % drops of 2 000 segments.
    fn h3(m: &mut Minute) {
        m.local_drops = 12;
        m.link_drops = 8;
    }
    /// 16 % out of order.
    fn n1(m: &mut Minute) {
        m.out_of_order = 320;
    }
    fn n2(m: &mut Minute) {
        m.wide = true;
        m.mark = None;
        m.depth_messages = 0;
        lose(&mut m.probes[0], 300);
        lose(&mut m.probes[1], 300);
    }
    fn n3(m: &mut Minute) {
        m.probes[0].rtts_us = vec![400_000; 300];
    }
    fn lose(probe: &mut Probe, lost: u64) {
        probe.lost = lost;
        probe.rtts_us.truncate((probe.sent - lost) as usize);
    }

    #[test]
    fn classify_table() {
        use Class::{Exchange, Host, Network, Undetermined};
        // H1, or H2 as a pause, alone.
        assert_eq!(judge(h1), (Host, None));
        assert_eq!(judge(pause), (Host, None));
        // Local drops cause out-of-order segments as well.
        assert_eq!(class(h3), Host);
        assert_eq!(class(|m| (h3(m), n1(m)).0), Host);
        assert_eq!(class(|m| (h3(m), h1(m), n1(m)).0), Host);
        // Any network signal.
        assert_eq!(class(n1), Network);
        assert_eq!(class(n2), Network);
        assert_eq!(class(n3), Network);
        // The uplink itself is down.
        let down = |m: &mut Minute| {
            m.wide = true;
            m.mark = None;
            m.link_down = 60;
        };
        assert_eq!(class(down), Network);
        // Nothing at all.
        assert_eq!(judge(|_| ()), (Exchange, None));
        // Both sides.
        for host in [h1, pause] {
            for network in [n1, n2, n3] {
                assert_eq!(class(|m| (host(m), network(m)).0), Undetermined);
            }
        }
        // Drops explain out-of-order segments, not a dead path or a queue.
        assert_eq!(class(|m| (h3(m), n2(m)).0), Undetermined);
        assert_eq!(class(|m| (h3(m), n3(m)).0), Undetermined);
        // A clock step, whatever else.
        for signal in [h1, n1, |_: &mut Minute| ()] {
            let stepped = |m: &mut Minute| {
                signal(m);
                m.clock = Some((1_000, 1_100));
            };
            assert_eq!(class(stepped), Undetermined);
        }
        // Between loss and no loss.
        assert_eq!(class(|m| m.out_of_order = 60), Undetermined);
        // No evidence.
        let nothing = classify(&vec![Stalled::default(); 4], &Usual::default());
        assert_eq!(nothing.class, Undetermined);
        assert_eq!(classify(&[], &usual()).class, Undetermined);
    }

    #[test]
    fn classify_thresholds() {
        use Class::{Exchange, Host, Network, Undetermined};
        // H3: 19 and 20 drops of 2 000 segments.
        assert_eq!(class(|m| m.local_drops = 19), Exchange);
        assert_eq!(class(|m| m.local_drops = 20), Host);
        assert_eq!(class(|m| m.link_drops = 20), Host);
        // N1: 99 and 100 of 2 000 out of order.
        assert_eq!(class(|m| m.out_of_order = 99), Undetermined);
        assert_eq!(class(|m| m.out_of_order = 100), Network);
        // X: 19 and 20.
        assert_eq!(class(|m| m.out_of_order = 19), Exchange);
        assert_eq!(class(|m| m.out_of_order = 20), Undetermined);
        // N2: 149 and 150 of 300 lost in a wide minute; not without it.
        let near = |lost, wide| {
            class(move |m: &mut Minute| {
                lose(&mut m.probes[0], lost);
                m.wide = wide;
            })
        };
        assert_eq!(near(149, true), Undetermined);
        assert_eq!(near(150, true), Network);
        assert_eq!(near(300, false), Undetermined);
        // N3: a median of 20 ms, plus 199.999 and 200 ms.
        let queue = |rtt_us| class(move |m| m.probes[0].rtts_us = vec![rtt_us; 300]);
        assert_eq!(queue(219_999), Exchange);
        assert_eq!(queue(220_000), Network);
        // The clock: 99 and 100 ms, forwards in one minute or slowly.
        assert_eq!(class(|m| m.clock = Some((1_000, 1_099))), Exchange);
        assert_eq!(class(|m| m.clock = Some((1_000, 1_100))), Undetermined);
        let mut slow = episode(3, h1);
        slow[2].now.clock = Some((1_100, 1_100));
        assert_eq!(classify(&slow, &usual()).class, Undetermined);
        // Set in the minute before the first stalled one.
        let mut earlier = episode(3, |_| ());
        earlier[0].before.clock = Some((900, 1_000));
        assert_eq!(classify(&earlier, &usual()).class, Undetermined);
        // X: near and far loss below 0.2 % of 1 200.
        for target in 0..2 {
            let mut minutes = episode(4, |_| ());
            minutes[0].now.probes[target].lost = 2;
            assert_eq!(classify(&minutes, &usual()).class, Exchange);
            minutes[0].now.probes[target].lost = 3;
            assert_eq!(classify(&minutes, &usual()).class, Undetermined);
        }
    }

    #[test]
    fn evidence_completeness() {
        use Class::{Exchange, Host, Network, Undetermined};
        // 57 of 60 seconds are 95 %.
        for (signal, class_of) in [
            (h1 as fn(&mut Minute), Host),
            (n1, Network),
            (|_| (), Exchange),
        ] {
            let with = |seconds| {
                class(move |m: &mut Minute| {
                    signal(m);
                    m.seconds = seconds;
                    m.sampled = seconds;
                })
            };
            assert_eq!(with(57), class_of);
            assert_eq!(with(56), Undetermined);
        }
        assert!(complete(&Minute {
            seconds: 57,
            ..Minute::default()
        }));
        assert!(!complete(&Minute {
            seconds: 56,
            ..Minute::default()
        }));
    }

    /// One minute of the episode lacks one thing: never "exchange".
    #[test]
    fn exchange_needs_every_piece_of_evidence() {
        let gone: [Change; 24] = [
            ("the whole minute", |m| *m = Minute::default()),
            ("the depth socket", |m| m.sampled = 40),
            ("segments", |m| m.segments = 0),
            ("enough segments", |m| m.segments = 99),
            ("a clean share", |m| m.out_of_order = 20),
            ("the RTT", |m| m.rtts_us.clear()),
            ("the clock", |m| m.clock = None),
            ("near pings", |m| m.probes[0] = Probe::default()),
            ("far pings", |m| m.probes[1] = Probe::default()),
            ("some near pings", |m| m.probes[0].sent = 200),
            ("some far pings", |m| m.probes[1].sent = 200),
            ("markPrice", |m| m.mark = None),
            ("all of markPrice", |m| m.mark = Some((56, 180))),
            ("markPrice on time", |m| m.mark = Some((60, 1_000))),
            ("depth messages", |m| m.depth_messages = 0),
            ("message times", |m| m.depth_gap_ms = None),
            // A connection that is silent says nothing about its path: held
            // back by the exchange or lost on the way looks the same.
            ("a steady stream", |m| m.depth_gap_ms = Some(1_000)),
            ("byte counts", |m| m.bytes = 0),
            // 30 000 bytes a second: one second of them was unread once.
            ("a reader that keeps up", |m| m.unread_max = Some(30_000)),
            ("a small Recv-Q", |m| {
                m.unread_max = Some(32 * 1024);
                m.bytes *= 10;
            }),
            ("a path that is up", |m| m.wide = true),
            ("an uplink that is up", |m| m.link_down = 1),
            ("one uplink", |m| m.link_changed = true),
            ("a steady script", |m| m.refuted_pauses = 1),
        ];
        let whole = episode(4, |_| ());
        assert_eq!(classify(&whole, &usual()).class, Class::Exchange);
        for (what, take) in gone {
            for at in 0..4 {
                let mut minutes = whole.clone();
                take(&mut minutes[at].now);
                if at < 3 {
                    minutes[at + 1].before = minutes[at].now.clone();
                }
                let verdict = classify(&minutes, &usual());
                assert_ne!(
                    verdict.class,
                    Class::Exchange,
                    "without {what} in minute {at}"
                );
                assert!(!verdict.reasons.is_empty());
            }
        }
        let steady = episode(4, |m| m.depth_gap_ms = Some(999));
        assert_eq!(classify(&steady, &usual()).class, Class::Exchange);
        let short_queue = episode(4, |m| m.unread_max = Some(29_999));
        assert_eq!(classify(&short_queue, &usual()).class, Class::Exchange);
        // The minute before the first stalled one can hold the cause.
        for change in [
            (|m| *m = Minute::default()) as fn(&mut Minute),
            h1,
            pause,
            n1,
            |m| m.link_changed = true,
            |m| m.link_down = 1,
            |m| m.out_of_order = 20,
            |m| m.probes[0] = Probe::default(),
            |m| m.probes[1].sent = 200,
            |m| lose(&mut m.probes[0], 3),
        ] {
            let mut minutes = whole.clone();
            change(&mut minutes[0].before);
            assert_ne!(classify(&minutes, &usual()).class, Class::Exchange);
        }
        // Nothing usual to compare the round trips with.
        for few in [Usual::default(), usual_of(&clean(), 2)] {
            assert_ne!(classify(&whole, &few).class, Class::Exchange);
        }
        // Round trips over the usual: a queue the near target does not see.
        for (rtt, far) in [(440_000, 250_000), (240_000, 450_000)] {
            let queued = episode(4, |m| {
                m.rtts_us = vec![rtt; 60];
                m.probes[1].rtts_us = vec![far; 300];
            });
            assert_eq!(classify(&queued, &usual()).class, Class::Undetermined);
        }
    }

    /// A signal that is there in unstalled minutes too explains nothing.
    #[test]
    fn a_signal_must_stand_out_from_the_usual() {
        for signal in [h3 as fn(&mut Minute), n1, n2] {
            let mut same = clean();
            signal(&mut same);
            same.wide = false;
            let verdict = classify(&episode(4, signal), &usual_of(&same, 100));
            assert_eq!(verdict.class, Class::Undetermined, "{:?}", verdict.reasons);
        }
        // An uplink that is reported down while depth flows.
        let down = |m: &mut Minute| m.link_down = 60;
        let mut usual_down = clean();
        down(&mut usual_down);
        let wide = episode(4, |m| (down(m), m.wide = true).0);
        assert_eq!(
            classify(&wide, &usual_of(&usual_down, 100)).class,
            Class::Undetermined
        );
        // Nor without unstalled minutes to compare with.
        for signal in [h3 as fn(&mut Minute), n1, n2, n3] {
            for few in [Usual::default(), usual_of(&clean(), 2)] {
                let verdict = classify(&episode(4, signal), &few);
                assert_eq!(verdict.class, Class::Undetermined, "{:?}", verdict.reasons);
            }
            let three = usual_of(&clean(), 3);
            assert_ne!(
                classify(&episode(4, signal), &three).class,
                Class::Undetermined
            );
        }
        // Over the usual by the signal's own size: 10 % usual, 14.95 % and
        // 15 % in the episode.
        let mut lossy = clean();
        lossy.out_of_order = 200;
        for (ooo, class) in [(299, Class::Undetermined), (300, Class::Network)] {
            let minutes = episode(4, |m| m.out_of_order = ooo);
            assert_eq!(classify(&minutes, &usual_of(&lossy, 100)).class, class);
        }
    }

    /// One signal in one minute of a long stall explains that minute only.
    #[test]
    fn a_signal_must_cover_every_stalled_minute() {
        let stalls = |signal: fn(&mut Minute), minutes: &[usize]| {
            let mut all = episode(8, |_| ());
            for at in minutes {
                signal(&mut all[*at].now);
                if at + 1 < all.len() {
                    all[at + 1].before = all[*at].now.clone();
                }
            }
            classify(&all, &usual()).class
        };
        for (signal, class) in [
            (h1 as fn(&mut Minute), Class::Host),
            (pause, Class::Host),
            (n2, Class::Network),
        ] {
            assert_eq!(stalls(signal, &[3]), Class::Undetermined);
            // A backlog may drain in the minute after its cause.
            assert_eq!(stalls(signal, &[0, 2, 4, 6]), class);
            assert_eq!(stalls(signal, &[0, 2, 4]), Class::Undetermined);
        }
        // Loss in half of the minutes, none in the other half.
        let heavy = |m: &mut Minute| m.out_of_order = 800;
        assert_eq!(stalls(heavy, &[0, 1, 2, 3]), Class::Undetermined);
        assert_eq!(stalls(heavy, &[0, 1, 2, 3, 4, 5, 6]), Class::Network);
        // The cause just before the first stalled minute.
        let mut before = episode(1, |_| ());
        h1(&mut before[0].before);
        assert_eq!(
            classify(&before, &usual()).class,
            Class::Undetermined,
            "no H signal inside"
        );
    }

    /// Host signals beside a share that is not clean contradict each other.
    #[test]
    fn a_host_stall_has_no_loss() {
        let with = |ooo| {
            class(move |m: &mut Minute| {
                h1(m);
                m.out_of_order = ooo;
            })
        };
        assert_eq!(with(19), Class::Host);
        assert_eq!(with(20), Class::Undetermined);
    }

    #[test]
    fn a_network_stall_is_placed_by_the_probes() {
        let place = |minutes: usize, near: u64, far: u64| {
            let mut all = episode(minutes, n1);
            all[0].now.probes[0].lost = near;
            all[0].now.probes[1].lost = far;
            let verdict = classify(&all, &usual());
            assert_eq!(verdict.class, Class::Network, "{:?}", verdict.reasons);
            verdict.place.unwrap()
        };
        // Of 1 200 pings: 0.5 % are 6, 0.2 % are 2.4.
        assert_eq!(place(4, 6, 6), Place::Local);
        assert_eq!(place(4, 6, 0), Place::Local);
        assert_eq!(place(4, 5, 6), Place::Undetermined);
        assert_eq!(place(4, 3, 6), Place::Undetermined);
        assert_eq!(place(4, 2, 6), Place::Transit);
        assert_eq!(place(4, 2, 5), Place::Undetermined);
        assert_eq!(place(4, 2, 2), Place::Route);
        // Three minutes, 900 pings.
        assert_eq!(place(3, 5, 0), Place::Local);
        assert_eq!(place(2, 5, 0), Place::Undetermined);
        let placed = |change: fn(&mut Minute), usual: &Usual| {
            let mut all = episode(4, n1);
            for stalled in &mut all {
                change(&mut stalled.now);
            }
            classify(&all, usual).place
        };
        let local: fn(&mut Minute) = |m| m.probes[0].lost = 30;
        let transit: fn(&mut Minute) = |m| m.probes[1].lost = 30;
        assert_eq!(placed(local, &usual()), Some(Place::Local));
        assert_eq!(placed(transit, &usual()), Some(Place::Transit));
        // Targets that did not answer much, or lose as much all the time.
        for (what, change) in [
            (
                "no near",
                (|m| m.probes[0] = Probe::default()) as fn(&mut Minute),
            ),
            ("no far", |m| m.probes[1] = Probe::default()),
            ("few near", |m| m.probes[0].sent = 200),
            ("few far", |m| m.probes[1].sent = 200),
        ] {
            assert_eq!(
                placed(change, &usual()),
                Some(Place::Undetermined),
                "{what}"
            );
        }
        for change in [local, transit] {
            let mut same = clean();
            change(&mut same);
            assert_eq!(
                placed(change, &usual_of(&same, 100)),
                Some(Place::Undetermined)
            );
        }
        // Only a network stall has a place.
        assert_eq!(judge(h1).1, None);
        assert_eq!(judge(|_| ()).1, None);
    }
}
