//! Joins the evidence with the per-minute series and prints the classes
//! (ADR-069).

use super::classify::{Stalled, Usual, classify, complete};
use super::connections::{Connections, Depth};
use super::evidence::{Evidence, Minute, by_minute, dark, median};
use super::{Cell, MINUTE_MS, Series, episodes, minute_utc, or_dash, percentile, stalled, wide};
use mie_adapter_binance::BinanceStream;
use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;

/// Reads the evidence files.
///
/// # Errors
///
/// A description naming a file that cannot be read, is no evidence, or is
/// given twice.
pub(super) fn read(paths: &[PathBuf]) -> Result<Vec<Evidence>, String> {
    let mut contents: Vec<Vec<u8>> = Vec::new();
    let mut files = Vec::new();
    for path in paths {
        let failed = |e: String| format!("evidence {}: {e}", path.display());
        let bytes = std::fs::read(path).map_err(|e| failed(e.to_string()))?;
        if contents.contains(&bytes) {
            return Err(failed("the same content as another evidence file".into()));
        }
        files.push(Evidence::parse(&bytes).map_err(failed)?);
        contents.push(bytes);
    }
    Ok(files)
}

/// The receive times (ms) of the messages of a window.
#[derive(Debug, Default)]
pub(super) struct Arrivals {
    pub(super) all: Vec<i64>,
    pub(super) depth: Vec<i64>,
}

/// The evidence of a window beside its series.
pub(super) struct Judged<'a> {
    series: &'a Series,
    files: &'a [Evidence],
    connections: &'a Connections,
    /// What was sampled, by minute.
    sampled: BTreeMap<i64, Minute>,
    /// The longest time between two depth messages, by every minute it
    /// touches.
    gaps: BTreeMap<i64, i64>,
    /// The ticks at which depth was silent and nothing was unread.
    dark: BTreeMap<i64, u64>,
}

impl<'a> Judged<'a> {
    /// Joins the evidence `files` with the finished `series` of `window`.
    pub(super) fn new(
        series: &'a Series,
        files: &'a [Evidence],
        connections: &'a Connections,
        arrivals: &Arrivals,
        window: (i64, i64),
    ) -> Self {
        let mut depth = arrivals.depth.clone();
        depth.sort_unstable();
        let mut gaps = BTreeMap::new();
        for pair in depth.windows(2) {
            let minutes = pair[0].div_euclid(MINUTE_MS)..=pair[1].div_euclid(MINUTE_MS);
            for minute in minutes {
                let longest = gaps.entry(minute).or_insert(0);
                *longest = (pair[1] - pair[0]).max(*longest);
            }
        }
        Self {
            series,
            files,
            connections,
            sampled: by_minute(files, connections, &arrivals.all, window),
            gaps,
            dark: dark(files, connections, &depth, window),
        }
    }

    fn cell(&self, minute: i64, stream: BinanceStream) -> Option<&Cell> {
        let index = self.series.index_of(stream)?;
        Some(&self.series.minutes.get(&minute)?[index])
    }

    fn dark(&self, minute: i64) -> u64 {
        self.dark.get(&minute).copied().unwrap_or(0)
    }

    /// The evidence of a minute with what the series knows about it. A
    /// minute the store may hold in part has none: what the capture did in
    /// it is not known, so nothing sampled in it can be confirmed.
    fn facts(&self, minute: i64) -> Minute {
        let Some(depth) = self.cell(minute, BinanceStream::Depth) else {
            return Minute::default();
        };
        if depth.unknown {
            return Minute::default();
        }
        let mark = self.cell(minute, BinanceStream::MarkPrice);
        Minute {
            wide: mark.is_some_and(wide),
            mark: mark.and_then(|cell| Some((cell.n, percentile(&cell.lags, 99)?))),
            depth_messages: depth.n,
            depth_p50_ms: percentile(&depth.lags, 50),
            depth_gap_ms: self.gaps.get(&minute).copied(),
            dark: self.dark(minute),
            ..self.sampled.get(&minute).cloned().unwrap_or_default()
        }
    }

    /// The minutes that show what is usual: covered as a whole, with depth
    /// records and complete evidence, and neither stalled, wide, nor inside
    /// an episode.
    fn usual(&self, episodes: &[Vec<i64>]) -> Usual {
        let mut usual = Usual::default();
        for minute in self.series.minutes.keys() {
            let inside =
                |episode: &Vec<i64>| episode[0] <= *minute && *minute <= episode[episode.len() - 1];
            let whole = self
                .cell(*minute, BinanceStream::Depth)
                .is_some_and(|depth| depth.whole && depth.n > 0);
            let facts = self.facts(*minute);
            if whole && complete(&facts) && !facts.wide && !episodes.iter().any(inside) {
                usual.minutes += 1;
                usual.sum.add(&facts);
            }
        }
        usual
    }

    /// Whether the journal has a depth connection without a port in one of
    /// `minutes`.
    fn no_port(&self, minutes: &[i64]) -> bool {
        minutes.iter().any(|minute| {
            (0..60).any(|second| {
                let at = minute * MINUTE_MS + second * 1_000;
                matches!(self.connections.at(at), Depth::Up(_, None))
            })
        })
    }

    /// Writes the `EVIDENCE` rows, the `COVERAGE` row, and one `CLASS` row
    /// per episode of two stalled minutes or more.
    pub(super) fn write(&self, out: &mut dyn Write) -> std::io::Result<()> {
        let depth = self.series.index_of(BinanceStream::Depth);
        let stalled = self.series.minutes_where(depth, stalled);
        let unknown = self.series.minutes_where(depth, Cell::unknown);
        let episodes = episodes(&stalled, &unknown);
        let usual = self.usual(&episodes);
        self.write_minutes(out)?;
        self.write_coverage(&usual, out)?;
        writeln!(
            out,
            "#CLASS\tfirst_minute_ms\tfirst_minute_utc\tlast_minute_utc\tclass\tplace\treasons"
        )?;
        for episode in episodes.iter().filter(|episode| episode.len() > 1) {
            let minutes: Vec<Stalled> = episode
                .iter()
                .map(|minute| Stalled {
                    now: self.facts(*minute),
                    before: self.facts(minute - 1),
                })
                .collect();
            let mut verdict = classify(&minutes, &usual);
            if self.no_port(episode) {
                let old = "the journal names no local port for the depth connection";
                verdict.reasons.push(old.to_owned());
            }
            writeln!(
                out,
                "CLASS\t{}\t{}\t{}\t{}\t{}\t{}",
                episode[0] * MINUTE_MS,
                minute_utc(episode[0]),
                minute_utc(episode[episode.len() - 1]),
                verdict.class.name(),
                or_dash(verdict.place.map(|place| place.name())),
                verdict.reasons.join("; ")
            )?;
        }
        Ok(())
    }

    fn write_minutes(&self, out: &mut dyn Write) -> std::io::Result<()> {
        writeln!(
            out,
            "#EVIDENCE\tminute_ms\tminute_utc\tseconds\tdepth_seconds\tunread_max_bytes\t\
             unread\tsegments\tout_of_order\tout_of_order_pct\tdepth_silence_max_ms\tdepth_message_gap_max_ms\t\
             depth_rtt_p50_ms\tdepth_rtt_max_ms\tdepth_run_delay_ms\tpause_ms\tscript_gaps\tclock_moved_ms\t\
             local_drops\tuplink_drops\tuplink\tuplink_down\tnear_sent\tnear_lost\t\
             near_rtt_p50_ms\tfar_sent\tfar_lost\tfar_rtt_p50_ms\t\
             socket_drops\tsegments_peak\tunread_seconds\tsilent_and_read_seconds\t\
             uplink_received_bytes\tuplink_sent_bytes"
        )?;
        for (minute, seen) in &self.sampled {
            let ms = |values: &[u64]| or_dash(median(values).map(|us| us / 1_000));
            let share = (seen.segments > 0).then(|| {
                let hundredths = seen.out_of_order * 10_000 / seen.segments;
                format!("{}.{:02}", hundredths / 100, hundredths % 100)
            });
            write!(
                out,
                "EVIDENCE\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                minute * MINUTE_MS,
                minute_utc(*minute),
                seen.seconds,
                seen.sampled,
                or_dash(seen.unread_max),
                u8::from(seen.unread),
                seen.segments,
                seen.out_of_order,
                or_dash(share),
                or_dash(seen.last_receive_ms),
                or_dash(self.gaps.get(minute)),
                ms(&seen.rtts_us),
                or_dash(seen.rtts_us.iter().max().map(|us| us / 1_000)),
                seen.depth_delay_ns / 1_000_000,
                or_dash(seen.pause_ms),
                seen.refuted_pauses,
                or_dash(seen.clock.map(|(low, high)| high - low)),
                seen.socket_drops + seen.softnet_drops,
                seen.link_drops,
                or_dash(seen.uplink),
                seen.link_down,
            )?;
            for probe in &seen.probes {
                write!(
                    out,
                    "\t{}\t{}\t{}",
                    probe.sent,
                    probe.lost,
                    ms(&probe.rtts_us)
                )?;
            }
            writeln!(
                out,
                "\t{}\t{}\t{}\t{}\t{}\t{}",
                seen.socket_drops,
                seen.segments_peak,
                seen.behind,
                self.dark(*minute),
                or_dash(seen.link_bytes),
                or_dash(seen.link_sent)
            )?;
        }
        Ok(())
    }

    /// How much of the window has evidence, to judge whether a session
    /// counts (#236).
    fn write_coverage(&self, usual: &Usual, out: &mut dyn Write) -> std::io::Result<()> {
        let minutes = self.series.minutes.keys();
        let both = minutes.filter(|minute| {
            let facts = self.facts(**minute);
            facts.depth_messages > 0 && complete(&facts)
        });
        writeln!(
            out,
            "#COVERAGE\tevidence_files\tskipped_lines\tminutes\tdepth_and_evidence_minutes\t\
             usual_minutes"
        )?;
        writeln!(
            out,
            "COVERAGE\t{}\t{}\t{}\t{}\t{}",
            self.files.len(),
            self.files.iter().map(|file| file.skipped).sum::<u64>(),
            self.series.minutes.len(),
            both.count(),
            usual.minutes
        )
    }
}
