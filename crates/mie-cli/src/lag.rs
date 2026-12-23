//! `mie capture-lag`: the per-minute receive lag of a capture window (#236).
//!
//! The lag of a message is the host's receive time minus the push time `E`
//! the exchange stamped on it ([`push_time`]). The report reads the sealed
//! raw records *received* in `[from, to)` and prints them per UTC minute and
//! WebSocket stream, so a delivery stall can be dated and compared across
//! streams. It is read-only and works on every stored live run.
//!
//! **Runs.** A run spans from its `run_start` to its `run_end`, or to its
//! last journal line when it was killed or still runs. The series holds
//! every minute the span of a run touches and every minute with a record; a
//! minute between two runs belongs to neither and is not printed. The
//! streams of a run are those its `run_start` lists, whatever today's
//! configuration captures: only they can be silent, and a stream without a
//! row in a minute was not captured in it. A run without depth fails the
//! report, since nothing can be judged about it.
//!
//! **What the store can hold.** The report reads sealed files, and a
//! capture seals every 300 s but flushes its journal every 60 s. The
//! journal of a run without `run_end` therefore reaches past its data: the
//! last records were lost with the kill, or are not sealed yet. The
//! `sealed` line of a run is written after a pass over the open files of
//! *every* stream, so up to the last one a missing record was never
//! received (or still queued for the store, which hides a whole minute only
//! if the pass takes a minute). After it, absence says nothing, and such a
//! minute is *unknown* (below). A file alone moves the boundary for no
//! stream: a pass that was cut short, or a rotation by size, seals one
//! stream and not the others. The boundary errs towards unknown: a pass
//! with nothing to seal writes no line, so an outage that lasts until the
//! kill is unknown too. A run whose `run_end` has exit code 0 sealed
//! everything before it, and all of its span counts. Any other `run_end`
//! ends the span but proves no last seal pass: a failed write or seal stops
//! the capture with exit code 1 and loses the tail. Such a run, and one
//! whose exit code cannot be read, is known up to its last `sealed` line.
//!
//! **Selection.** Raw files are selected by event time, which is not the
//! receive time: the window is widened by [`BEFORE_MS`] and [`AFTER_MS`] and
//! the records are then filtered by receive time.
//!
//! **Definitions.**
//!
//! - *Unknown* minute of a stream: no record in the store, and part of the
//!   run's time in it lies after the last seal pass of a run that did not end
//!   cleanly. It prints `n` `unknown`, is never silent, stalled or wide,
//!   and never lies inside an episode.
//! - *Silent* minute of a stream: no record, although the known span of a
//!   run that captured the stream, and the window, cover the whole minute. A
//!   minute covered in part (the first or last of a run) prints `n` 0 but is
//!   not silent: a run that starts at :59.9 says nothing about the feed.
//! - *Stalled* minute: depth p99 of at least [`STALL_P99_MS`], or a silent
//!   depth minute. Only depth is pushed at a fixed rate of ten a second;
//!   `aggTrade` and `forceOrder` are event-driven, so their silence is none.
//! - *Episode*: stalled minutes with at most [`MERGE_GAP`] other minutes
//!   between neighbours. A single stalled minute is listed as `short`.
//! - *Wide* minute: `markPrice` is silent, or its largest lag is at least
//!   [`WIDE_LAG_MS`]: the whole path stopped, not one connection.
//!
//! Quantiles are nearest-rank. Output is TSV: `LAG`, `EPISODE` and one
//! `SESSION` row, each kind after a `#` header line that names its columns.
//! It holds no path, so it can be posted.
//!
//! **Classes** (ADR-069). With the evidence files `tools/capture-evidence.sh`
//! wrote beside the capture, every episode also gets a `CLASS` row: `host`,
//! `network`, `exchange` or `undetermined`, with the reasons, after one
//! `EVIDENCE` row per minute sampled and one `COVERAGE` row. The rows above
//! do not depend on the evidence, and without it they are all there is.
//!
//! The journal is read as `capture-report` reads it (ADR-068, *Reader
//! verdicts*): this is a report, not a recompute, so it is not gated on the
//! line check, and a line that is not JSON is skipped. A lost `run_start`
//! shows as records of an unknown run, which fail the report.

mod classify;
mod connections;
mod evidence;
mod judge;
#[cfg(test)]
mod october;

use crate::config::IngestConfig;
use connections::Connections;
use judge::Arrivals;
use mie_adapter_binance::BinanceStream;
use mie_adapter_binance::normalize::push_time;
use mie_adapter_parquet::ParquetRawStore;
use mie_app::alert::utc;
use mie_domain::time::EventTime;
use mie_ports::outbound::ReplayWindow;
use mie_ports::raw::{RawRecordSource, RawSelection, RawStreamKey};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::io::Write;
use std::path::PathBuf;

const MINUTE_MS: i64 = 60_000;

/// How far before the window files are selected: a record received at `from`
/// carries an older event time. The largest lag stored so far is 122.6 s
/// (#99), so ten minutes hold it almost five times.
const BEFORE_MS: i64 = 10 * MINUTE_MS;

/// How far after the window files are selected: the event time of an open
/// kline is its close time, up to 60 s ahead of its receipt.
const AFTER_MS: i64 = 2 * MINUTE_MS;

/// A depth p99 from here on is a stall: the bound of #236's third
/// acceptance criterion.
const STALL_P99_MS: i64 = 1_000;

/// The most minutes without a stall inside one episode.
const MERGE_GAP: i64 = 2;

/// Messages later than this are counted: the late `markPrice` messages of
/// #99 lie at the steps of TCP's retransmission timers, above it.
const LATE_MS: i64 = 400;

/// A `markPrice` lag from here on makes a minute wide. Its largest lag while
/// only depth stalled was 3.6 s in the 2026-10-15 session of #99.
const WIDE_LAG_MS: i64 = 10_000;

/// The WebSocket streams, whose messages carry a push time.
fn ws_streams() -> impl Iterator<Item = BinanceStream> {
    BinanceStream::ALL
        .into_iter()
        .filter(|s| s.ws_route().is_some())
}

/// Writes the report on `[from_ms, to_ms)` to `out`; returns whether every
/// run of the window captured depth and has records, and every record a run.
///
/// `config` names the store, the journal and the instrument; its stream list
/// is not read. `evidence` are files of `tools/capture-evidence.sh`.
///
/// # Errors
///
/// A description of a failure to read the journal, the store or an evidence
/// file, or to write the report.
pub fn run(
    config: &IngestConfig,
    from_ms: i64,
    to_ms: i64,
    evidence: &[PathBuf],
    out: &mut dyn Write,
) -> Result<bool, String> {
    let evidence = judge::read(evidence)?;
    let path = &config.paths.journal;
    let journal =
        std::fs::read(path).map_err(|e| format!("read journal {}: {e}", path.display()))?;
    let mut spans = spans(
        &journal,
        &config.instrument.source,
        &config.instrument.symbol,
    );

    let mut series = Series::new();
    let store = crate::store::raw_store(&config.paths.raw_root, &config.paths.cold_roots)?;
    let mut arrivals = Arrivals::default();
    let received = read_records(&store, config, from_ms, to_ms, &mut series, &mut arrivals)?;

    let mut problems = Vec::new();
    for (run, records) in &received {
        if !spans.contains_key(run) {
            problems.push(format!(
                "{records} records of run {run}, which has no run_start in the journal"
            ));
        }
    }
    // A run whose span misses the window still counts when it has records in
    // it: a crash can lose the journal's tail but not the sealed files.
    spans.retain(|run, span| span.overlaps(from_ms, to_ms) || received.contains_key(run));
    if spans.is_empty() && received.is_empty() {
        problems.push(format!("no capture run in [{from_ms}, {to_ms})"));
    }
    for (run, span) in &spans {
        series.cover(span, from_ms, to_ms);
        if !received.contains_key(run) {
            problems.push(format!(
                "run {run}: no WebSocket record received in [{from_ms}, {to_ms})"
            ));
        }
        if !span.streams.contains(&BinanceStream::Depth) {
            problems.push(format!(
                "run {run} captured no depth stream, so its minutes are not judged"
            ));
        }
    }

    let io = |e: std::io::Error| e.to_string();
    if !series.minutes.is_empty() {
        let runs: BTreeSet<&str> = spans
            .keys()
            .chain(received.keys())
            .map(String::as_str)
            .collect();
        let runs: Vec<&str> = runs.into_iter().collect();
        series.finish();
        series
            .write(&runs.join(","), from_ms, to_ms, out)
            .map_err(io)?;
        if !evidence.is_empty() {
            let connections = Connections::read(&journal, &spans);
            let window = (from_ms, to_ms);
            judge::Judged::new(&series, &evidence, &connections, &arrivals, window)
                .write(out)
                .map_err(io)?;
        }
    }
    for problem in &problems {
        writeln!(out, "FAIL: {problem}").map_err(io)?;
    }
    out.flush().map_err(io)?;
    Ok(problems.is_empty())
}

/// Adds every record received in the window to `series` and its receive time
/// (ms) to `arrivals`; returns the number of records per run (the
/// `session_id` prefix).
fn read_records(
    store: &ParquetRawStore,
    config: &IngestConfig,
    from_ms: i64,
    to_ms: i64,
    series: &mut Series,
    arrivals: &mut Arrivals,
) -> Result<BTreeMap<String, u64>, String> {
    let window = ReplayWindow {
        start: EventTime::from_millis(from_ms.saturating_sub(BEFORE_MS)),
        end: EventTime::from_millis(to_ms.saturating_add(AFTER_MS)),
    };
    let mut received: BTreeMap<String, u64> = BTreeMap::new();
    for (index, stream) in ws_streams().enumerate() {
        let key = RawStreamKey::new(
            &config.instrument.source,
            &config.instrument.symbol,
            stream.raw_name(),
        )
        .map_err(|e| e.to_string())?;
        let selection =
            RawSelection::new(BTreeSet::from([key]), window).map_err(|e| e.to_string())?;
        let dataset = store.select(&selection).map_err(|e| e.to_string())?;
        for file in &dataset.files {
            for record in store.read(file).map_err(|e| e.to_string())? {
                let Some(capture) = record.capture else {
                    continue;
                };
                let receive_ms = capture.receive_time_ns.div_euclid(1_000_000);
                if !(from_ms..to_ms).contains(&receive_ms) {
                    continue;
                }
                let run = capture.session_id.split('/').next().unwrap_or_default();
                match received.get_mut(run) {
                    Some(records) => *records += 1,
                    None => {
                        received.insert(run.to_owned(), 1);
                    }
                }
                series.add(receive_ms, index, &record.payload);
                arrivals.all.push(receive_ms);
                if stream == BinanceStream::Depth {
                    arrivals.depth.push(receive_ms);
                }
            }
        }
    }
    Ok(received)
}

/// The wall-clock span of one run, both ends inclusive, in ms.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Span {
    start: i64,
    /// `run_end`, or the run's last journal line so far.
    end: i64,
    /// `run_end` was read: a replication line after it does not move `end`.
    ended: bool,
    /// That `run_end` has exit code 0, so the run sealed all it received.
    clean: bool,
    /// The last `sealed` line.
    sealed: Option<i64>,
    /// The streams its `run_start` lists.
    streams: BTreeSet<BinanceStream>,
}

impl Span {
    /// Whether the run was up in `[from, to)`. A run that ended at `from`
    /// was not.
    fn overlaps(&self, from: i64, to: i64) -> bool {
        self.start < to && (self.end > from || self.start >= from)
    }

    /// The last ms up to which a record missing in the store was never
    /// received (module docs); `None` when no part of the run is that well
    /// known.
    fn known_until(&self) -> Option<i64> {
        if self.clean {
            Some(self.end)
        } else {
            self.sealed
        }
    }
}

/// The span of every run of `source`/`symbol` in the journal, by run id.
/// Lines without a type, a run and a time are skipped (module docs).
fn spans(journal: &[u8], source: &str, symbol: &str) -> BTreeMap<String, Span> {
    let mut spans: BTreeMap<String, Span> = BTreeMap::new();
    for line in journal.split(|b| *b == b'\n') {
        let Ok(value) = serde_json::from_slice::<Value>(line) else {
            continue;
        };
        let (Some(kind), Some(run), Some(at)) = (
            value["type"].as_str(),
            value["run_id"].as_str(),
            value["at_ms"].as_i64(),
        ) else {
            continue;
        };
        if kind == "run_start" {
            let other = |field: &str, own: &str| value[field].as_str().is_some_and(|v| v != own);
            if other("source", source) || other("symbol", symbol) {
                continue;
            }
            // Restarts within one second share a run id (ADR-032).
            let span = spans.entry(run.to_owned()).or_insert(Span {
                start: at,
                end: at,
                ended: false,
                clean: false,
                sealed: None,
                streams: BTreeSet::new(),
            });
            span.end = at;
            span.ended = false;
            span.clean = false;
            let listed = value["streams"].as_array().into_iter().flatten();
            span.streams.extend(
                listed
                    .filter_map(Value::as_str)
                    .filter_map(BinanceStream::from_raw_name),
            );
        } else if let Some(span) = spans.get_mut(run)
            && !span.ended
        {
            span.end = at;
            span.ended = kind == "run_end";
            span.clean = span.ended && value["exit_code"].as_i64() == Some(0);
            if kind == "sealed" {
                span.sealed = Some(at);
            }
        }
    }
    spans
}

/// The messages of one stream received in one minute.
#[derive(Debug, Clone, Default)]
struct Cell {
    /// A run that touches the minute captured the stream.
    captured: bool,
    /// The known span of such a run and the window cover the whole minute.
    whole: bool,
    /// Part of the minute lies after what is known of such a run.
    unknown: bool,
    /// Every message, also one without a push time.
    n: u64,
    /// One lag per message with a push time; sorted by [`Series::finish`].
    lags: Vec<i64>,
    /// Payload bytes.
    bytes: u64,
    /// Messages without a readable `E`.
    no_push_time: u64,
}

impl Cell {
    fn max(&self) -> Option<i64> {
        self.lags.last().copied()
    }

    /// Whether the stream has a row in this minute.
    fn present(&self) -> bool {
        self.captured || self.n > 0
    }

    fn silent(&self) -> bool {
        self.n == 0 && self.whole
    }

    fn unknown(&self) -> bool {
        self.n == 0 && self.unknown
    }
}

/// The per-minute series: minutes since the epoch, one cell per stream of
/// [`ws_streams`].
struct Series {
    minutes: BTreeMap<i64, Vec<Cell>>,
}

impl Series {
    fn new() -> Self {
        Self {
            minutes: BTreeMap::new(),
        }
    }

    fn minute(&mut self, minute: i64) -> &mut Vec<Cell> {
        self.minutes
            .entry(minute)
            .or_insert_with(|| vec![Cell::default(); ws_streams().count()])
    }

    /// Adds one payload of `stream` (an index) to its receive minute. The
    /// lag may be negative: a host clock behind the exchange is a finding,
    /// not a zero.
    fn add(&mut self, receive_ms: i64, stream: usize, payload: &[u8]) {
        let push = push_time(payload);
        let cell = &mut self.minute(receive_ms.div_euclid(MINUTE_MS))[stream];
        cell.n += 1;
        cell.bytes += payload.len() as u64;
        match push {
            Some(push) => cell.lags.push(receive_ms.saturating_sub(push.as_millis())),
            None => cell.no_push_time += 1,
        }
    }

    /// Adds the minutes `span` touches inside `[from, to)`.
    fn cover(&mut self, span: &Span, from: i64, to: i64) {
        let (first, last) = (span.start.max(from), span.end.min(to - 1));
        if first > last {
            return;
        }
        let known = span.known_until().map(|until| until.min(last));
        for minute in first.div_euclid(MINUTE_MS)..=last.div_euclid(MINUTE_MS) {
            let opens = minute * MINUTE_MS;
            let closes = opens + MINUTE_MS - 1;
            let whole = first <= opens && known.is_some_and(|until| until >= closes);
            let unknown = known.is_none_or(|until| until < closes.min(last));
            for (cell, stream) in self.minute(minute).iter_mut().zip(ws_streams()) {
                if span.streams.contains(&stream) {
                    cell.captured = true;
                    cell.whole |= whole;
                    cell.unknown |= unknown;
                }
            }
        }
    }

    /// Sorts the lags, which every quantile below relies on.
    fn finish(&mut self) {
        for cell in self.minutes.values_mut().flatten() {
            cell.lags.sort_unstable();
        }
    }

    /// The index of `stream`; `None` when no minute has a row of it.
    fn index_of(&self, stream: BinanceStream) -> Option<usize> {
        let index = ws_streams().position(|s| s == stream)?;
        let present = self.minutes.values().any(|cells| cells[index].present());
        present.then_some(index)
    }

    /// The minutes whose cell of `stream` (an index) passes `test`, in order.
    fn minutes_where(&self, stream: Option<usize>, test: impl Fn(&Cell) -> bool) -> Vec<i64> {
        let Some(stream) = stream else {
            return Vec::new();
        };
        self.minutes
            .iter()
            .filter(|(_, cells)| test(&cells[stream]))
            .map(|(minute, _)| *minute)
            .collect()
    }

    /// How many of `minutes` have a cell of `stream` (an index) that passes
    /// `test`; `None` without the stream.
    fn count<'a>(
        &self,
        stream: Option<usize>,
        minutes: impl IntoIterator<Item = &'a i64>,
        test: impl Fn(&Cell) -> bool,
    ) -> Option<usize> {
        let stream = stream?;
        let cells = minutes
            .into_iter()
            .filter_map(|minute| self.minutes.get(minute));
        Some(cells.filter(|cells| test(&cells[stream])).count())
    }

    /// The sorted depth lags of `minutes`.
    fn depth_lags<'a>(&self, minutes: impl IntoIterator<Item = &'a i64>) -> Vec<i64> {
        let Some(depth) = self.index_of(BinanceStream::Depth) else {
            return Vec::new();
        };
        let mut lags: Vec<i64> = minutes
            .into_iter()
            .filter_map(|minute| self.minutes.get(minute))
            .flat_map(|cells| cells[depth].lags.iter().copied())
            .collect();
        lags.sort_unstable();
        lags
    }

    /// Writes the rows of a finished series.
    fn write(&self, runs: &str, from: i64, to: i64, out: &mut dyn Write) -> std::io::Result<()> {
        writeln!(
            out,
            "#LAG\tminute_ms\tminute_utc\tstream\tn\tp50_ms\tp99_ms\tmax_ms\tover_{LATE_MS}ms\t\
             bytes\tno_push_time"
        )?;
        for (minute, cells) in &self.minutes {
            for (stream, cell) in ws_streams().zip(cells).filter(|(_, cell)| cell.present()) {
                write!(
                    out,
                    "LAG\t{}\t{}\t{}\t",
                    minute * MINUTE_MS,
                    minute_utc(*minute),
                    stream.raw_name()
                )?;
                if cell.unknown() {
                    writeln!(out, "unknown\t-\t-\t-\t-\t-\t-")?;
                    continue;
                }
                writeln!(
                    out,
                    "{}\t{}\t{}\t{}\t{}\t{}\t{}",
                    cell.n,
                    or_dash(percentile(&cell.lags, 50)),
                    or_dash(percentile(&cell.lags, 99)),
                    or_dash(cell.max()),
                    cell.lags.iter().filter(|lag| **lag > LATE_MS).count(),
                    cell.bytes,
                    cell.no_push_time
                )?;
            }
        }

        let depth = self.index_of(BinanceStream::Depth);
        let mark = self.index_of(BinanceStream::MarkPrice);
        let stalled = self.minutes_where(depth, stalled);
        let unknown = self.minutes_where(depth, Cell::unknown);
        let episodes = episodes(&stalled, &unknown);
        writeln!(
            out,
            "#EPISODE\tfirst_minute_ms\tfirst_minute_utc\tlast_minute_utc\tkind\tminutes\tstalled\t\
             silent\twide\tdepth_p99_ms\tdepth_max_ms"
        )?;
        for episode in &episodes {
            let (first, last) = (episode[0], episode[episode.len() - 1]);
            let lags = self.depth_lags(episode);
            writeln!(
                out,
                "EPISODE\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                first * MINUTE_MS,
                minute_utc(first),
                minute_utc(last),
                if episode.len() > 1 {
                    "episode"
                } else {
                    "short"
                },
                last - first + 1,
                episode.len(),
                or_dash(self.count(depth, episode, Cell::silent)),
                or_dash(self.count(mark, episode, wide)),
                or_dash(percentile(&lags, 99)),
                or_dash(lags.last())
            )?;
        }

        // Without a depth stream nothing was judged: a dash, not a zero.
        let judged = |count: usize| or_dash(depth.map(|_| count));
        let short = episodes.iter().filter(|e| e.len() == 1).count();
        let mut depth_bytes: Vec<u64> = depth.map_or_else(Vec::new, |depth| {
            self.minutes
                .values()
                .map(|cells| &cells[depth])
                .filter(|cell| cell.n > 0)
                .map(|cell| cell.bytes)
                .collect()
        });
        depth_bytes.sort_unstable();
        let lags = self.depth_lags(self.minutes.keys());
        writeln!(
            out,
            "#SESSION\tfrom_ms\tto_ms\truns\tminutes\tdepth_minutes\tdepth_p99_ms\tdepth_max_ms\t\
             depth_p50_bytes_per_minute\tstalled\tsilent\tunknown\tepisodes\tshort\twide"
        )?;
        writeln!(
            out,
            "SESSION\t{from}\t{to}\t{runs}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            self.minutes.len(),
            judged(depth_bytes.len()),
            or_dash(percentile(&lags, 99)),
            or_dash(lags.last()),
            or_dash(percentile(&depth_bytes, 50)),
            judged(stalled.len()),
            or_dash(self.count(depth, self.minutes.keys(), Cell::silent)),
            judged(unknown.len()),
            judged(episodes.len() - short),
            judged(short),
            or_dash(self.count(mark, self.minutes.keys(), wide))
        )
    }
}

/// Whether a depth cell makes its minute stalled.
fn stalled(depth: &Cell) -> bool {
    depth.silent() || percentile(&depth.lags, 99).is_some_and(|p| p >= STALL_P99_MS)
}

/// Whether a `markPrice` cell makes its minute wide.
fn wide(mark: &Cell) -> bool {
    mark.silent() || mark.max().is_some_and(|lag| lag >= WIDE_LAG_MS)
}

/// Groups sorted stalled minutes into episodes: neighbours with at most
/// [`MERGE_GAP`] minutes between them, none of them unknown, belong together.
fn episodes(stalled: &[i64], unknown: &[i64]) -> Vec<Vec<i64>> {
    stalled
        .chunk_by(|a, b| b - a - 1 <= MERGE_GAP && !unknown.iter().any(|m| a < m && m < b))
        .map(<[i64]>::to_vec)
        .collect()
}

/// The nearest-rank percentile `pct` (1 to 100) of `sorted`; `None` for no
/// values.
fn percentile<T: Copy>(sorted: &[T], pct: usize) -> Option<T> {
    let rank = (pct * sorted.len()).div_ceil(100).max(1);
    sorted.get(rank - 1).copied()
}

/// The start of a minute since the epoch, `YYYY-MM-DD HH:MM:SS UTC`.
fn minute_utc(minute: i64) -> String {
    utc(EventTime::from_millis(minute * MINUTE_MS))
}

fn or_dash<T: Display>(value: Option<T>) -> String {
    value.map_or_else(|| "-".to_owned(), |v| v.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    const MARK: usize = 1;
    const DEPTH: usize = 4;
    const MIN: i64 = MINUTE_MS;

    /// The minutes `0..minutes` of one ended run, no record yet.
    fn series(minutes: i64) -> Series {
        let mut series = Series::new();
        series.cover(&span(0, minutes * MIN), 0, minutes * MIN);
        series
    }

    /// An ended run that captured `markPrice` and depth.
    fn span(start: i64, end: i64) -> Span {
        Span {
            start,
            end,
            ended: true,
            clean: true,
            sealed: None,
            streams: BTreeSet::from([BinanceStream::MarkPrice, BinanceStream::Depth]),
        }
    }

    fn stalled_minutes(series: &Series) -> Vec<i64> {
        series.minutes_where(Some(DEPTH), stalled)
    }

    #[test]
    fn the_indexes_name_their_streams() {
        let streams: Vec<_> = ws_streams().collect();
        assert_eq!(streams[MARK], BinanceStream::MarkPrice);
        assert_eq!(streams[DEPTH], BinanceStream::Depth);
    }

    /// Adds one message received at `receive_ms` with `lag`.
    fn add(series: &mut Series, stream: usize, receive_ms: i64, lag: i64) {
        let payload = format!(r#"{{"E":{}}}"#, receive_ms - lag);
        series.add(receive_ms, stream, payload.as_bytes());
    }

    #[test]
    fn single_record_minute() {
        let mut s = series(1);
        add(&mut s, DEPTH, 30_000, 77);
        s.finish();
        let cell = &s.minutes[&0][DEPTH];
        assert_eq!(cell.n, 1);
        assert_eq!(percentile(&cell.lags, 50), Some(77));
        assert_eq!(percentile(&cell.lags, 99), Some(77));
        assert_eq!(cell.max(), Some(77));
    }

    #[test]
    fn nearest_rank_positions() {
        let values = |n: i64| (1..=n).collect::<Vec<i64>>();
        assert_eq!(percentile(&values(100), 99), Some(99));
        assert_eq!(percentile(&values(588), 99), Some(583));
        assert_eq!(percentile(&values(100), 50), Some(50));
        assert_eq!(percentile(&values(101), 99), Some(100));
        assert_eq!(percentile(&values(3), 50), Some(2));
        assert_eq!(percentile::<i64>(&[], 99), None);
    }

    #[test]
    fn stall_threshold_is_inclusive() {
        let mut s = series(2);
        add(&mut s, DEPTH, 10, 999);
        add(&mut s, DEPTH, MIN + 10, 1_000);
        s.finish();
        assert_eq!(stalled_minutes(&s), [1]);
    }

    #[test]
    fn episode_merge_gap() {
        // Two minutes between 10 and 13, three between 13 and 17.
        assert_eq!(episodes(&[10, 13, 17], &[]), [vec![10, 13], vec![17]]);
        assert_eq!(episodes(&[10, 11, 12], &[]), [vec![10, 11, 12]]);
        assert!(episodes(&[], &[]).is_empty());
        // An unknown minute splits, one outside changes nothing.
        assert_eq!(episodes(&[10, 13], &[12]), [vec![10], vec![13]]);
        assert_eq!(episodes(&[10, 13], &[9, 14]), [vec![10, 13]]);
    }

    #[test]
    fn negative_lag_is_kept() {
        let mut s = series(1);
        add(&mut s, DEPTH, 1_000, -250);
        add(&mut s, DEPTH, 1_100, 40);
        s.finish();
        assert_eq!(s.minutes[&0][DEPTH].lags, [-250, 40]);
        assert!(stalled_minutes(&s).is_empty());
    }

    /// Only a minute covered as a whole can be silent.
    #[test]
    fn a_minute_covered_in_part_is_not_silent() {
        let mut s = Series::new();
        // Up from 0:59.999 to 3:59.998: minutes 1 and 2 as a whole.
        s.cover(&span(MIN - 1, 4 * MIN - 2), 0, 10 * MIN);
        s.finish();
        assert_eq!(s.minutes.keys().copied().collect::<Vec<_>>(), [0, 1, 2, 3]);
        assert_eq!(stalled_minutes(&s), [1, 2]);
        // One millisecond more covers minute 3 too.
        s.cover(&span(MIN - 1, 4 * MIN - 1), 0, 10 * MIN);
        assert_eq!(stalled_minutes(&s), [1, 2, 3]);
        // The window's edge clips a minute like a run's.
        let mut s = Series::new();
        s.cover(&span(0, 10 * MIN), 1, 2 * MIN);
        assert_eq!(s.minutes.keys().copied().collect::<Vec<_>>(), [0, 1]);
        assert_eq!(stalled_minutes(&s), [1]);
    }

    #[test]
    fn wide_minutes_need_mark_price_silence_or_ten_seconds() {
        let mut s = series(3);
        add(&mut s, MARK, 10, 9_999);
        add(&mut s, MARK, MIN + 10, 10_000);
        s.finish();
        assert_eq!(s.minutes_where(Some(MARK), wide), [1, 2]);
        assert_eq!(s.count(Some(MARK), &[0, 1], wide), Some(1));
        assert_eq!(s.count(None, &[0, 1], wide), None);
    }

    fn journal(lines: &[Value]) -> Vec<u8> {
        let text: String = lines.iter().map(|l| format!("{l}\n")).collect();
        text.into_bytes()
    }

    fn line(kind: &str, run: &str, at_ms: i64) -> Value {
        serde_json::json!({"type": kind, "run_id": run, "at_ms": at_ms})
    }

    /// The `run_end` of a clean run.
    fn run_end(run: &str, at_ms: i64) -> Value {
        let mut end = line("run_end", run, at_ms);
        end["exit_code"] = serde_json::json!(0);
        end
    }

    #[test]
    fn a_run_ends_at_run_end_or_at_its_last_line() {
        let mut bytes = journal(&[
            line("run_start", "a", 100),
            line("stats", "a", 200),
            run_end("a", 300),
            // The final replication pass lands after `run_end`.
            line("replication", "a", 900),
            line("run_start", "b", 1_000),
            line("stats", "b", 1_500),
        ]);
        bytes.extend_from_slice(br#"{"type":"stats","run_id":"b","at_ms":1700,"no"#);
        let spans = spans(&bytes, "binance-um", "BTCUSDT");
        assert_eq!(spans.len(), 2);
        let of = |run: &str| (spans[run].start, spans[run].end, spans[run].known_until());
        assert_eq!(of("a"), (100, 300, Some(300)));
        assert_eq!(of("b"), (1_000, 1_500, None));
    }

    #[test]
    fn a_run_without_run_end_is_known_up_to_its_last_seal_pass() {
        let mut start = line("run_start", "a", 100);
        start["streams"] = serde_json::json!(["depth", "openInterest", "no such stream"]);
        let mut lines = vec![
            start,
            line("sealed", "a", 400),
            line("sealed", "a", 700),
            line("stats", "a", 900),
        ];
        let parsed = spans(&journal(&lines), "binance-um", "BTCUSDT");
        assert_eq!(
            (parsed["a"].end, parsed["a"].known_until()),
            (900, Some(700))
        );
        assert_eq!(
            parsed["a"].streams,
            BTreeSet::from([BinanceStream::OpenInterest, BinanceStream::Depth])
        );
        let mut known_after = |run_end: Value| {
            lines.push(run_end);
            let parsed = spans(&journal(&lines), "binance-um", "BTCUSDT");
            lines.pop();
            (parsed["a"].end, parsed["a"].known_until())
        };
        assert_eq!(known_after(run_end("a", 950)), (950, Some(950)));
        // Not clean, or not known to be: it may have sealed nothing more.
        assert_eq!(known_after(line("run_end", "a", 950)), (950, Some(700)));
        let mut failed = run_end("a", 950);
        failed["exit_code"] = serde_json::json!(1);
        assert_eq!(known_after(failed), (950, Some(700)));
    }

    /// The boundary is exact: a minute is known once the seal pass came at
    /// or after its last millisecond.
    #[test]
    fn a_minute_is_unknown_when_the_seal_pass_came_inside_it() {
        let state = |sealed: i64| {
            let mut s = Series::new();
            let run = Span {
                ended: false,
                clean: false,
                sealed: Some(sealed),
                ..span(0, 3 * MIN - 1)
            };
            s.cover(&run, 0, 10 * MIN);
            (
                stalled_minutes(&s),
                s.minutes_where(Some(DEPTH), Cell::unknown),
            )
        };
        assert_eq!(state(2 * MIN - 1), (vec![0, 1], vec![2]));
        assert_eq!(state(2 * MIN - 2), (vec![0], vec![1, 2]));
        assert_eq!(state(3 * MIN - 1), (vec![0, 1, 2], vec![]));
    }

    #[test]
    fn runs_of_another_instrument_are_not_listed() {
        let mut other = line("run_start", "a", 100);
        other["symbol"] = "ETHUSDT".into();
        let mut own = line("run_start", "b", 100);
        own["symbol"] = "BTCUSDT".into();
        own["source"] = "binance-um".into();
        let bytes = journal(&[other, line("run_end", "a", 200), own]);
        let spans = spans(&bytes, "binance-um", "BTCUSDT");
        assert_eq!(spans.keys().collect::<Vec<_>>(), ["b"]);
    }

    #[test]
    fn a_run_that_ended_at_from_is_not_in_the_window() {
        assert!(!span(0, 100).overlaps(100, 200));
        assert!(span(0, 101).overlaps(100, 200));
        // Crashed right after its `run_start`.
        assert!(span(100, 100).overlaps(100, 200));
        assert!(span(199, 500).overlaps(100, 200));
        assert!(!span(200, 500).overlaps(100, 200));
    }
}
