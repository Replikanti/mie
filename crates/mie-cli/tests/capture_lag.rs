//! `mie capture-lag` over captures written directly (#236), and over evidence
//! files as `tools/capture-evidence.sh` writes them (ADR-069).

mod common;

use common::{D0, HOUR, RawLine, TempDir, config, write_received};
use mie_adapter_binance::BinanceStream;
use mie_adapter_binance::normalize::record_time;
use mie_cli::config::IngestConfig;
use mie_cli::lag;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::PathBuf;

const MIN: i64 = 60_000;
/// The start of the fixtures' run and window.
const T0: i64 = D0 + HOUR;
const RUN: &str = "20261006T010000Z";
const ALL_WS: [&str; 5] = ["aggTrade", "markPrice", "forceOrder", "kline_1m", "depth"];

/// One message of `stream` in `run`, received at `receive_ms`, pushed `lag`
/// before, filed under the event time live capture gives it.
fn message(run: &str, stream: &'static str, receive_ms: i64, lag: i64) -> (i64, RawLine) {
    let push = receive_ms - lag;
    let payload = match stream {
        "forceOrder" => format!(
            r#"{{"e":"forceOrder","E":{push},"o":{{"T":{}}}}}"#,
            push - 3
        ),
        // An open bar: its ordering time is its close time.
        "kline_1m" => format!(
            r#"{{"e":"kline","E":{push},"k":{{"T":{},"x":false}}}}"#,
            push.div_euclid(MIN) * MIN + MIN - 1
        ),
        "markPrice" => format!(
            r#"{{"e":"markPriceUpdate","E":{push},"T":{}}}"#,
            push + HOUR
        ),
        other => format!(r#"{{"e":"{other}","E":{push},"T":{}}}"#, push - 4),
    };
    raw(run, stream, receive_ms, payload)
}

fn raw(run: &str, stream: &'static str, receive_ms: i64, payload: String) -> (i64, RawLine) {
    let kind = BinanceStream::from_raw_name(stream).unwrap();
    let event_time_ms =
        record_time(kind, payload.as_bytes()).map_or(receive_ms, |time| time.as_millis());
    let line = RawLine {
        stream,
        receive_seq: 0,
        session_id: format!("{run}/{stream}/1"),
        event_time_ms,
        payload,
    };
    (receive_ms, line)
}

/// The `run_start` of a run that captured `streams`. Every configuration
/// here ([`config`]) captures `aggTrade` alone: the report goes by the
/// journal, not by today's configuration.
fn start(run: &str, at_ms: i64, streams: &[&str]) -> Value {
    json!({"type": "run_start", "run_id": run, "at_ms": at_ms, "symbol": "BTCUSDT",
        "source": "binance-um", "streams": streams, "hold_back_ms": 2000, "seeds": {}})
}

fn stats(run: &str, at_ms: i64) -> Value {
    json!({"type": "stats", "run_id": run, "at_ms": at_ms})
}

/// A seal pass over every stream, journaled at `at_ms`.
fn sealed(run: &str, at_ms: i64) -> Value {
    json!({"type": "sealed", "run_id": run, "at_ms": at_ms, "files": []})
}

fn end(run: &str, at_ms: i64) -> Value {
    json!({"type": "run_end", "run_id": run, "at_ms": at_ms, "exit_code": 0})
}

/// Numbers the records in receive order, as a capture does.
fn write(config: &IngestConfig, mut records: Vec<(i64, RawLine)>, journal: &[Value]) {
    records.sort_by_key(|(at, _)| *at);
    for (seq, (_, line)) in records.iter_mut().enumerate() {
        line.receive_seq = seq as u64;
    }
    write_received(config, &records, journal);
}

fn capture_lag(config: &IngestConfig, from: i64, to: i64) -> (bool, String) {
    with_evidence(config, from, to, &[])
}

fn with_evidence(config: &IngestConfig, from: i64, to: i64, files: &[PathBuf]) -> (bool, String) {
    let mut out = Vec::new();
    let pass = lag::run(config, from, to, files, &mut out).expect("the report runs");
    (pass, String::from_utf8(out).unwrap())
}

/// The rows of `kind`, each by column name.
fn rows(text: &str, kind: &str) -> Vec<BTreeMap<String, String>> {
    let header = text
        .lines()
        .find_map(|line| line.strip_prefix(&format!("#{kind}\t")))
        .unwrap_or_else(|| panic!("no {kind} header in {text}"));
    let names: Vec<&str> = header.split('\t').collect();
    text.lines()
        .filter_map(|line| line.strip_prefix(&format!("{kind}\t")))
        .map(|row| {
            let values: Vec<&str> = row.split('\t').collect();
            assert_eq!(values.len(), names.len(), "{row}");
            names
                .iter()
                .zip(values)
                .map(|(name, value)| ((*name).to_owned(), value.to_owned()))
                .collect()
        })
        .collect()
}

/// The LAG row of `stream` in the minute opening at `minute_ms`.
fn lag_row(text: &str, stream: &str, minute_ms: i64) -> BTreeMap<String, String> {
    rows(text, "LAG")
        .into_iter()
        .find(|row| row["stream"] == stream && row["minute_ms"] == minute_ms.to_string())
        .unwrap_or_else(|| panic!("no {stream} row at {minute_ms} in {text}"))
}

fn session(text: &str) -> BTreeMap<String, String> {
    let mut rows = rows(text, "SESSION");
    assert_eq!(rows.len(), 1, "{text}");
    rows.remove(0)
}

/// The columns `names` of `row`.
fn pick<'a>(row: &'a BTreeMap<String, String>, names: &[&str]) -> Vec<&'a str> {
    names.iter().map(|name| row[*name].as_str()).collect()
}

#[test]
fn a_clean_window_prints_every_minute_and_stream() {
    let dir = TempDir::new("lag-clean");
    let config = config(dir.path());
    let mut records = Vec::new();
    for minute in 0..3 {
        for stream in ALL_WS {
            records.push(message(RUN, stream, T0 + minute * MIN + 500, 400));
            records.push(message(RUN, stream, T0 + minute * MIN + 900, 401));
        }
    }
    let bytes: usize = records[0].1.payload.len() + records[1].1.payload.len();
    write(
        &config,
        records,
        &[start(RUN, T0, &ALL_WS), end(RUN, T0 + 3 * MIN)],
    );
    let (pass, text) = capture_lag(&config, T0, T0 + 3 * MIN);
    assert!(pass, "{text}");
    assert_eq!(rows(&text, "LAG").len(), 15, "{text}");
    let row = lag_row(&text, "aggTrade", T0 + MIN);
    assert_eq!(row["minute_utc"], "2026-10-06 01:01:00 UTC");
    assert_eq!(
        pick(&row, &["n", "p50_ms", "p99_ms", "max_ms", "over_400ms"]),
        ["2", "400", "401", "401", "1"]
    );
    assert_eq!(row["bytes"], bytes.to_string());
    assert!(rows(&text, "EPISODE").is_empty(), "{text}");
    let session = session(&text);
    assert_eq!(session["runs"], RUN);
    assert_eq!(
        pick(
            &session,
            &[
                "minutes",
                "depth_minutes",
                "depth_p99_ms",
                "stalled",
                "silent",
                "episodes",
                "short"
            ]
        ),
        ["3", "3", "401", "0", "0", "0", "0"]
    );
    // Postable: no path in it.
    assert!(!text.contains(&dir.path().display().to_string()), "{text}");
}

#[test]
fn no_run_in_window_is_an_error() {
    let dir = TempDir::new("lag-no-run");
    let config = config(dir.path());
    write(
        &config,
        vec![message(RUN, "depth", T0 + 500, 100)],
        &[start(RUN, T0, &["depth"]), end(RUN, T0 + 5 * MIN)],
    );
    let (from, to) = (T0 + HOUR, T0 + 2 * HOUR);
    let (pass, text) = capture_lag(&config, from, to);
    assert!(!pass);
    assert_eq!(text, format!("FAIL: no capture run in [{from}, {to})\n"));

    // A run up in the window, but without a record in it.
    let (from, to) = (T0 + 2 * MIN, T0 + 4 * MIN);
    let (pass, text) = capture_lag(&config, from, to);
    assert!(!pass);
    assert!(
        text.ends_with(&format!(
            "FAIL: run {RUN}: no WebSocket record received in [{from}, {to})\n"
        )),
        "{text}"
    );

    // The exit codes of the binary: 1 for both, 0 with the record, 2 for an
    // empty window.
    let path = dir.path().join("ingest.toml");
    std::fs::write(
        &path,
        format!(
            "[instrument]\nsymbol = \"BTCUSDT\"\nsource = \"binance-um\"\n\n[paths]\n\
             raw_root = \"{}\"\njournal = \"{}\"\n\n[binance]\n\
             ws_base_url = \"wss://fake.invalid/ws\"\n\
             rest_base_url = \"https://fake.invalid\"\nstreams = [\"aggTrade\"]\n",
            config.paths.raw_root.display(),
            config.paths.journal.display()
        ),
    )
    .unwrap();
    let exit = |from: i64, to: i64| {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_mie"))
            .args(["capture-lag", "--config"])
            .arg(&path)
            .args(["--from", &from.to_string(), "--to", &to.to_string()])
            .output()
            .unwrap();
        (
            output.status.code(),
            String::from_utf8(output.stdout).unwrap(),
        )
    };
    let (code, stdout) = exit(T0 + HOUR, T0 + 2 * HOUR);
    assert_eq!(code, Some(1), "{stdout}");
    assert!(stdout.starts_with("FAIL: no capture run in ["), "{stdout}");
    assert_eq!(exit(from, to).0, Some(1));
    assert_eq!(exit(T0, T0 + MIN).0, Some(0));
    assert_eq!(exit(T0, T0).0, Some(2));
}

#[test]
fn records_of_a_run_the_journal_does_not_hold_fail() {
    let dir = TempDir::new("lag-unknown-run");
    let config = config(dir.path());
    let lost = "20261006T013000Z";
    write(
        &config,
        vec![
            message(RUN, "depth", T0 + 500, 100),
            message(lost, "depth", T0 + 30 * MIN, 100),
        ],
        &[start(RUN, T0, &["depth"]), end(RUN, T0 + MIN)],
    );
    let (pass, text) = capture_lag(&config, T0, T0 + HOUR);
    assert!(!pass);
    assert!(
        text.ends_with(&format!(
            "FAIL: 1 records of run {lost}, which has no run_start in the journal\n"
        )),
        "{text}"
    );
}

#[test]
fn minute_and_window_bounds() {
    let dir = TempDir::new("lag-bounds");
    let config = config(dir.path());
    let (from, to) = (T0 + MIN, T0 + 3 * MIN);
    let records = [from - 1, from, from + MIN - 1, from + MIN, to - 1, to]
        .into_iter()
        .enumerate()
        .map(|(i, at)| message(RUN, "depth", at, 100 + i as i64))
        .collect();
    write(
        &config,
        records,
        &[start(RUN, T0, &["depth"]), end(RUN, T0 + HOUR)],
    );
    let (pass, text) = capture_lag(&config, from, to);
    assert!(pass, "{text}");
    // `from` is in, `to` and the millisecond before `from` are out, and a
    // message on a minute's edge belongs to the later minute.
    let minutes: Vec<_> = rows(&text, "LAG")
        .iter()
        .map(|row| pick(row, &["minute_ms", "n", "p50_ms", "max_ms"]).join(" "))
        .collect();
    assert_eq!(
        minutes,
        [
            format!("{from} 2 101 102"),
            format!("{} 2 103 104", from + MIN)
        ]
    );
}

#[test]
fn silent_tail_is_stalled() {
    // 2026-10-20: the uplink dropped, no stream delivered again, and the run
    // went on to its `run_end`.
    let dir = TempDir::new("lag-tail");
    let config = config(dir.path());
    let mut records = Vec::new();
    for minute in 0..2 {
        for stream in ["markPrice", "depth"] {
            records.push(message(RUN, stream, T0 + minute * MIN + 500, 100));
        }
    }
    write(
        &config,
        records,
        &[
            start(RUN, T0, &["markPrice", "depth"]),
            end(RUN, T0 + 5 * MIN),
        ],
    );
    let (pass, text) = capture_lag(&config, T0, T0 + 5 * MIN);
    assert!(pass, "{text}");
    let row = lag_row(&text, "depth", T0 + 4 * MIN);
    assert_eq!(
        pick(&row, &["n", "p50_ms", "p99_ms", "max_ms", "bytes"]),
        ["0", "-", "-", "-", "0"]
    );
    let episodes = rows(&text, "EPISODE");
    assert_eq!(episodes.len(), 1, "{text}");
    let minute_2 = (T0 + 2 * MIN).to_string();
    assert_eq!(
        pick(
            &episodes[0],
            &[
                "first_minute_ms",
                "kind",
                "minutes",
                "stalled",
                "silent",
                "wide",
                "depth_p99_ms"
            ]
        ),
        [minute_2.as_str(), "episode", "3", "3", "3", "3", "-"]
    );
    assert_eq!(
        pick(
            &session(&text),
            &["minutes", "depth_minutes", "stalled", "silent", "wide"]
        ),
        ["5", "2", "3", "3", "3"]
    );
}

#[test]
fn event_driven_silence_is_not_a_stall() {
    let dir = TempDir::new("lag-event-driven");
    let config = config(dir.path());
    let records = (0..3)
        .map(|minute| message(RUN, "depth", T0 + minute * MIN + 500, 100))
        .collect();
    write(
        &config,
        records,
        &[
            start(RUN, T0, &["aggTrade", "forceOrder", "depth"]),
            end(RUN, T0 + 3 * MIN),
        ],
    );
    let (pass, text) = capture_lag(&config, T0, T0 + 3 * MIN);
    assert!(pass, "{text}");
    for stream in ["aggTrade", "forceOrder"] {
        assert_eq!(lag_row(&text, stream, T0 + MIN)["n"], "0");
    }
    assert!(rows(&text, "EPISODE").is_empty(), "{text}");
    assert_eq!(session(&text)["stalled"], "0");
}

#[test]
fn lag_across_midnight() {
    // Pushed at 23:59 of the day before, received after midnight: filed in
    // the older date partition, counted in the minute of its receipt.
    let dir = TempDir::new("lag-midnight");
    let config = config(dir.path());
    let run = "20261005T235000Z";
    let records = vec![
        message(run, "depth", D0 + 30_000, 61_000),
        // The largest lag of #99.
        message(run, "depth", D0 + MIN + 1_000, 122_573),
    ];
    assert!(records.iter().all(|(_, line)| line.event_time_ms < D0));
    write(
        &config,
        records,
        &[
            start(run, D0 - 10 * MIN, &["depth"]),
            end(run, D0 + 10 * MIN),
        ],
    );
    let (pass, text) = capture_lag(&config, D0, D0 + 2 * MIN);
    assert!(pass, "{text}");
    assert_eq!(lag_row(&text, "depth", D0)["max_ms"], "61000");
    assert_eq!(lag_row(&text, "depth", D0 + MIN)["max_ms"], "122573");
    // The file's newest event lies 91 s before this window.
    let (pass, text) = capture_lag(&config, D0 + MIN, D0 + 2 * MIN);
    assert!(pass, "{text}");
    assert_eq!(lag_row(&text, "depth", D0 + MIN)["max_ms"], "122573");
}

#[test]
fn kline_lag_uses_push_time() {
    // Received 58 s before its bar closes, at the window's last minute: the
    // record's event time lies after the window.
    let dir = TempDir::new("lag-kline");
    let config = config(dir.path());
    let to = T0 + MIN + 2_000;
    let records = vec![message(RUN, "kline_1m", to - 1, 150)];
    assert!(records[0].1.event_time_ms > to);
    write(
        &config,
        records,
        &[start(RUN, T0, &["kline_1m"]), end(RUN, T0 + HOUR)],
    );
    let (pass, text) = capture_lag(&config, T0, to);
    let row = lag_row(&text, "kline_1m", T0 + MIN);
    assert_eq!(pick(&row, &["n", "p50_ms", "max_ms"]), ["1", "150", "150"]);
    // Without a depth stream nothing is judged, and the report says so.
    assert!(!pass, "{text}");
    assert!(
        text.ends_with(&format!(
            "FAIL: run {RUN} captured no depth stream, so its minutes are not judged\n"
        )),
        "{text}"
    );
    assert_eq!(
        pick(
            &session(&text),
            &["depth_p99_ms", "stalled", "silent", "episodes", "wide"]
        ),
        ["-", "-", "-", "-", "-"]
    );
}

#[test]
fn payload_without_push_time() {
    let dir = TempDir::new("lag-no-push");
    let config = config(dir.path());
    let records = vec![
        message(RUN, "depth", T0 + 500, 100),
        raw(RUN, "depth", T0 + 600, format!(r#"{{"T":{}}}"#, T0 + 400)),
        raw(RUN, "depth", T0 + 700, "not json".to_owned()),
        // Nothing but such messages: received, so not silent.
        raw(RUN, "depth", T0 + MIN + 700, "not json".to_owned()),
    ];
    write(
        &config,
        records,
        &[start(RUN, T0, &["depth"]), end(RUN, T0 + 2 * MIN)],
    );
    let (pass, text) = capture_lag(&config, T0, T0 + 2 * MIN);
    assert!(pass, "{text}");
    let columns = ["n", "p99_ms", "max_ms", "no_push_time"];
    assert_eq!(
        pick(&lag_row(&text, "depth", T0), &columns),
        ["3", "100", "100", "2"]
    );
    assert_eq!(
        pick(&lag_row(&text, "depth", T0 + MIN), &columns),
        ["1", "-", "-", "1"]
    );
    assert_eq!(session(&text)["stalled"], "0");
}

#[test]
fn restart_gap_is_not_silence() {
    // Run A ends at minute 2, run B starts at minute 5 and ends at 7.
    let dir = TempDir::new("lag-restart");
    let config = config(dir.path());
    let second = "20261006T010500Z";
    let records = [(RUN, 0), (RUN, 1), (second, 5), (second, 6)]
        .into_iter()
        .map(|(run, minute)| message(run, "depth", T0 + minute * MIN + 500, 100))
        .collect();
    write(
        &config,
        records,
        &[
            start(RUN, T0, &["depth"]),
            end(RUN, T0 + 2 * MIN - 1),
            start(second, T0 + 5 * MIN, &["depth"]),
            end(second, T0 + 7 * MIN - 1),
        ],
    );
    let (pass, text) = capture_lag(&config, T0, T0 + HOUR);
    assert!(pass, "{text}");
    let minutes: Vec<_> = rows(&text, "LAG")
        .iter()
        .map(|row| row["minute_ms"].parse::<i64>().unwrap())
        .collect();
    assert_eq!(minutes, [0, 1, 5, 6].map(|minute| T0 + minute * MIN));
    let session = session(&text);
    assert_eq!(session["runs"], format!("{RUN},{second}"));
    assert_eq!(pick(&session, &["minutes", "stalled"]), ["4", "0"]);
}

#[test]
fn crashed_run_span() {
    // No `run_end`: the run was up until its last journal line, but the
    // store holds its records only up to the last seal pass. Minutes 2 and
    // 3 are silent, 4 and 5 are unknown, and 6 belongs to no run.
    let dir = TempDir::new("lag-crash");
    let config = config(dir.path());
    let records = (0..2)
        .map(|minute| message(RUN, "depth", T0 + minute * MIN + 500, 100))
        .collect();
    let journal = [
        start(RUN, T0, &["depth"]),
        sealed(RUN, T0 + 4 * MIN - 1),
        stats(RUN, T0 + 6 * MIN - 1),
    ];
    write(&config, records, &journal);
    let (pass, text) = capture_lag(&config, T0, T0 + HOUR);
    assert!(pass, "{text}");
    let counts: Vec<_> = rows(&text, "LAG").iter().map(|r| r["n"].clone()).collect();
    assert_eq!(counts, ["1", "1", "0", "0", "unknown", "unknown"], "{text}");
    let episodes = rows(&text, "EPISODE");
    assert_eq!(episodes.len(), 1, "{text}");
    let minute_2 = (T0 + 2 * MIN).to_string();
    assert_eq!(
        pick(&episodes[0], &["first_minute_ms", "minutes", "silent"]),
        [minute_2.as_str(), "2", "2"]
    );
    assert_eq!(
        pick(
            &session(&text),
            &["minutes", "stalled", "silent", "unknown"]
        ),
        ["6", "2", "2", "2"]
    );

    // Sealed records can outlive the journal's unflushed tail: what the
    // store holds is judged, also after the last journaled seal pass.
    let dir = TempDir::new("lag-crash-tail");
    let config = common::config(dir.path());
    write(
        &config,
        vec![message(RUN, "depth", T0 + 2 * MIN + 500, 1_500)],
        &[start(RUN, T0, &["depth"])],
    );
    let (pass, text) = capture_lag(&config, T0 + MIN, T0 + HOUR);
    assert!(pass, "{text}");
    assert_eq!(rows(&text, "LAG").len(), 1, "{text}");
    assert_eq!(pick(&session(&text), &["stalled", "unknown"]), ["1", "0"]);
}

/// Every WebSocket stream once a minute over `minutes`.
fn every_stream(minutes: std::ops::Range<i64>) -> Vec<(i64, RawLine)> {
    minutes
        .flat_map(|minute| ALL_WS.map(|s| message(RUN, s, T0 + minute * MIN + 500, 100)))
        .collect()
}

#[test]
fn the_unsealed_tail_of_a_killed_run_is_unknown() {
    // A clean run as a kill leaves it: sealed after five minutes, its
    // journal flushed with every `stats` line for three more.
    let dir = TempDir::new("lag-killed");
    let config = config(dir.path());
    let mut journal = vec![start(RUN, T0, &ALL_WS)];
    for minute in 1..=8 {
        if minute == 5 {
            journal.push(sealed(RUN, T0 + 5 * MIN + 100));
        }
        journal.push(stats(RUN, T0 + minute * MIN + 200));
    }
    write(&config, every_stream(0..5), &journal);
    let (pass, text) = capture_lag(&config, T0, T0 + HOUR);
    assert!(pass, "{text}");
    assert!(rows(&text, "EPISODE").is_empty(), "{text}");
    assert_eq!(
        pick(
            &session(&text),
            &[
                "minutes",
                "depth_minutes",
                "stalled",
                "silent",
                "unknown",
                "wide"
            ]
        ),
        ["9", "5", "0", "0", "4", "0"]
    );
    for stream in ALL_WS {
        let row = lag_row(&text, stream, T0 + 6 * MIN);
        assert_eq!(pick(&row, &["n", "p99_ms", "bytes"]), ["unknown", "-", "-"]);
    }

    // A run that never sealed: nothing about it is known.
    let dir = TempDir::new("lag-never-sealed");
    let config = common::config(dir.path());
    write(
        &config,
        Vec::new(),
        &[journal[0].clone(), journal[3].clone()],
    );
    let (pass, text) = capture_lag(&config, T0, T0 + HOUR);
    assert!(!pass, "{text}");
    assert!(rows(&text, "EPISODE").is_empty(), "{text}");
    assert!(text.contains("no WebSocket record received"), "{text}");
    assert_eq!(
        pick(&session(&text), &["minutes", "stalled", "unknown"]),
        ["4", "0", "4"]
    );

    // The same capture with a `run_end` had a store that holds it all.
    let dir = TempDir::new("lag-not-killed");
    let config = common::config(dir.path());
    journal.push(end(RUN, T0 + 8 * MIN + 300));
    write(&config, every_stream(0..5), &journal);
    let (pass, text) = capture_lag(&config, T0, T0 + HOUR);
    assert!(pass, "{text}");
    assert_eq!(
        pick(&session(&text), &["stalled", "silent", "unknown", "wide"]),
        ["3", "3", "0", "3"]
    );
}

#[test]
fn the_lost_tail_of_a_failed_run_is_unknown() {
    // A failed write or seal stops the capture without a last seal pass, and
    // `run_end` says so. Without a readable exit code nothing says that the
    // run sealed its tail.
    for exit_code in [json!(1), json!(-1), json!("0"), Value::Null] {
        let dir = TempDir::new("lag-failed");
        let config = config(dir.path());
        let mut failed = end(RUN, T0 + 9 * MIN - 1);
        failed["exit_code"] = exit_code;
        let journal = [
            start(RUN, T0, &ALL_WS),
            sealed(RUN, T0 + 5 * MIN),
            failed,
            // The final replication pass; the run ended before it.
            json!({"type": "replication", "run_id": RUN, "at_ms": T0 + 12 * MIN}),
        ];
        write(&config, every_stream(0..5), &journal);
        let (pass, text) = capture_lag(&config, T0, T0 + HOUR);
        assert!(pass, "{text}");
        assert!(rows(&text, "EPISODE").is_empty(), "{text}");
        assert_eq!(
            pick(
                &session(&text),
                &["minutes", "stalled", "silent", "unknown", "wide"]
            ),
            ["9", "0", "0", "4", "0"],
            "{text}"
        );
    }
}

#[test]
fn another_streams_later_file_does_not_prove_depth_silence() {
    // Killed inside a seal pass: `aggTrade` was sealed up to minute 7, depth
    // was not, and no `sealed` line says the pass was complete.
    let dir = TempDir::new("lag-half-pass");
    let config = config(dir.path());
    let mut records = every_stream(0..5);
    for minute in 5..8 {
        records.push(message(RUN, "aggTrade", T0 + minute * MIN + 500, 100));
    }
    let journal = [
        start(RUN, T0, &ALL_WS),
        sealed(RUN, T0 + 5 * MIN),
        stats(RUN, T0 + 8 * MIN - 1),
    ];
    write(&config, records, &journal);
    let (pass, text) = capture_lag(&config, T0, T0 + HOUR);
    assert!(pass, "{text}");
    assert_eq!(lag_row(&text, "aggTrade", T0 + 6 * MIN)["n"], "1");
    assert_eq!(lag_row(&text, "depth", T0 + 6 * MIN)["n"], "unknown");
    assert_eq!(
        pick(&session(&text), &["stalled", "silent", "unknown", "wide"]),
        ["0", "0", "3", "0"]
    );
}

#[test]
fn an_unknown_minute_is_never_inside_an_episode() {
    // Stalled before the kill and right after the restart, two minutes
    // apart: what lies between is unknown, so these are two episodes.
    let dir = TempDir::new("lag-unknown-between");
    let config = config(dir.path());
    let second = "20261006T010300Z";
    let records = vec![
        message(RUN, "depth", T0 + 500, 1_500),
        message(second, "depth", T0 + 3 * MIN + 500, 1_500),
    ];
    let journal = [
        start(RUN, T0, &["depth"]),
        sealed(RUN, T0 + MIN - 1),
        stats(RUN, T0 + 3 * MIN - 1),
        start(second, T0 + 3 * MIN, &["depth"]),
        end(second, T0 + 4 * MIN - 1),
    ];
    write(&config, records, &journal);
    let (pass, text) = capture_lag(&config, T0, T0 + HOUR);
    assert!(pass, "{text}");
    assert_eq!(
        pick(
            &session(&text),
            &["stalled", "unknown", "episodes", "short"]
        ),
        ["2", "2", "0", "2"]
    );
}

#[test]
fn streams_come_from_the_run_not_from_the_configuration() {
    // The first run captured no depth, the second one did.
    let dir = TempDir::new("lag-streams");
    let config = config(dir.path());
    let second = "20261006T010300Z";
    let mut records = vec![message(second, "depth", T0 + 3 * MIN + 500, 100)];
    for minute in 0..3 {
        records.push(message(RUN, "markPrice", T0 + minute * MIN + 500, 100));
    }
    let journal = [
        start(RUN, T0, &["markPrice", "openInterest"]),
        end(RUN, T0 + 3 * MIN - 1),
        start(second, T0 + 3 * MIN, &["depth", "depthSnapshot"]),
        end(second, T0 + 4 * MIN - 1),
    ];
    write(&config, records, &journal);
    let (pass, text) = capture_lag(&config, T0, T0 + HOUR);
    assert!(!pass, "{text}");
    assert!(
        text.ends_with(&format!(
            "FAIL: run {RUN} captured no depth stream, so its minutes are not judged\n"
        )),
        "{text}"
    );
    assert!(rows(&text, "EPISODE").is_empty(), "{text}");
    // Only what a run captured has a row.
    let captured: Vec<_> = rows(&text, "LAG")
        .iter()
        .map(|row| row["stream"].clone())
        .collect();
    assert_eq!(captured, ["markPrice", "markPrice", "markPrice", "depth"]);
    assert_eq!(
        pick(
            &session(&text),
            &["minutes", "depth_minutes", "stalled", "wide"]
        ),
        ["4", "1", "0", "0"]
    );
}

#[test]
fn records_of_an_unknown_run_alone_still_print_the_series() {
    let dir = TempDir::new("lag-only-unknown");
    let config = config(dir.path());
    write(&config, vec![message(RUN, "depth", T0 + 500, 1_500)], &[]);
    let (pass, text) = capture_lag(&config, T0, T0 + HOUR);
    assert!(!pass, "{text}");
    assert_eq!(lag_row(&text, "depth", T0)["max_ms"], "1500");
    assert_eq!(pick(&session(&text), &["runs", "stalled"]), [RUN, "1"]);
    assert!(
        text.ends_with(&format!(
            "FAIL: 1 records of run {RUN}, which has no run_start in the journal\n"
        )),
        "{text}"
    );
    assert!(!text.contains("no capture run"), "{text}");
}

// ---------------------------------------------------------------------------
// Evidence and classes (ADR-069).

const PORT: u16 = 50_001;
/// The fixtures' run: ten minutes, minutes 4 to 7 stalled.
const MINUTES: i64 = 10;
const STALLED: std::ops::Range<i64> = 4..8;

/// Depth 2 s late in the stalled minutes, `markPrice` on time.
fn stalled_capture() -> Vec<(i64, RawLine)> {
    capture(MINUTES, |minute, _| {
        let depth = if STALLED.contains(&minute) {
            2_000
        } else {
            100
        };
        (depth, 120)
    })
}

/// Depth ten times and `markPrice` once a second, with the lags `lags`
/// gives for a minute and a second.
fn capture(minutes: i64, mut lags: impl FnMut(i64, i64) -> (i64, i64)) -> Vec<(i64, RawLine)> {
    let mut records = Vec::new();
    for second in 0..minutes * 60 {
        let at = T0 + second * 1_000;
        let (depth, mark) = lags(second / 60, second % 60);
        for i in 0..10 {
            records.push(message(RUN, "depth", at + i * 100 + 50, depth));
        }
        records.push(message(RUN, "markPrice", at + 500, mark));
    }
    records
}

/// Holds what arrives in `held` ms of every stalled minute back until its
/// end; depth alone, or every stream.
fn hold(records: &mut [(i64, RawLine)], held: std::ops::Range<i64>, depth_alone: bool) {
    for (at, line) in records {
        let (minute, ms) = ((*at - T0).div_euclid(MIN), (*at - T0).rem_euclid(MIN));
        let concerned = !depth_alone || line.stream == "depth";
        if concerned && STALLED.contains(&minute) && held.contains(&ms) {
            *at += held.end - ms;
        }
    }
}

fn connected(at_ms: i64, stream: &str, port: Value) -> Value {
    json!({"type": "connected", "run_id": RUN, "at_ms": at_ms, "stream": stream,
        "session_id": format!("{RUN}/{stream}/1"), "local_port": port})
}

fn stalled_journal() -> Vec<Value> {
    vec![
        start(RUN, T0, &["markPrice", "depth"]),
        connected(T0 + 1, "depth", json!(PORT)),
        connected(T0 + 1, "markPrice", json!(PORT + 1)),
        end(RUN, T0 + MINUTES * MIN),
    ]
}

/// What the script saw in one second. The counters are of that second.
struct Second {
    /// The depth socket, and other sockets by port with their out-of-order
    /// segments.
    port: u16,
    recvq: u64,
    out_of_order: u64,
    others: Vec<(u16, u64)>,
    /// The smoothed RTT of the depth connection.
    rtt_ms: i64,
    /// Packets the sockets of the host dropped, and its uplink.
    drops: u64,
    link_drops: u64,
    /// Bytes the uplink received and sent, for whomever.
    link_bytes: u64,
    link_sent: u64,
    /// How many of the five pings to each target were lost, and the round
    /// trip of the others.
    near_lost: i64,
    far_lost: i64,
    near_rtt_ms: i64,
    far_rtt_ms: i64,
    /// The script was awake, and the pings were.
    ticked: bool,
    pinged: bool,
}

/// The evidence file of the fixtures' run, each second changed by `change`,
/// which gets the minute and the second.
fn evidence(change: impl FnMut(i64, i64, &mut Second)) -> String {
    evidence_of(MINUTES, change)
}

fn evidence_of(minutes: i64, mut change: impl FnMut(i64, i64, &mut Second)) -> String {
    let mut text = format!("#mie-evidence 1\n{T0}\tprobe\tnear\tstart\n{T0}\tprobe\tfar\tstart\n");
    let mut totals: BTreeMap<u16, u64> = BTreeMap::new();
    let (mut drops, mut link_drops, mut sequence) = (5, 0, 0);
    let (mut link_bytes, mut link_sent) = (0, 0);
    for second in 0..minutes * 60 {
        let mut seen = Second {
            port: PORT,
            recvq: 0,
            out_of_order: 0,
            others: vec![(PORT + 1, 0)],
            rtt_ms: 240,
            drops: 0,
            link_drops: 0,
            link_bytes: 40_000,
            link_sent: 20_000,
            near_lost: 0,
            far_lost: 0,
            near_rtt_ms: 20,
            far_rtt_ms: 240,
            ticked: true,
            pinged: true,
        };
        change(second / 60, second % 60, &mut seen);
        let at = T0 + second * 1_000 + 20;
        seen.others.push((seen.port, seen.out_of_order));
        drops += seen.drops;
        link_drops += seen.link_drops;
        link_bytes += seen.link_bytes;
        link_sent += seen.link_sent;
        for (port, out_of_order) in &seen.others {
            let total = totals.entry(*port).or_default();
            *total += out_of_order;
            let recvq = if *port == seen.port { seen.recvq } else { 0 };
            let segments = 30 * (second + 1);
            if seen.ticked {
                text += &format!(
                    "{at}\tsock\t{port}\t{recvq}\t{total}\t{segments}\t{}\t40\t{}\n",
                    segments * 1_000,
                    seen.rtt_ms * 1_000
                );
            }
        }
        if seen.ticked {
            text += &format!(
                "{at}\tthr\tmie-depth\t{}\t1\n{at}\tlink\t1\tmobile\t1\n\
                 {at}\tsys\t{}\t1.50\t0.10\t0.00\t0.00\t{drops}\t0\t1\t1\t{link_drops}\t{link_bytes}\t{link_sent}\t{}\n",
                second * 1_000_000,
                second * 1_000 + 9_000,
                seen.others.len()
            );
        }
        for i in (0..5).filter(|_| seen.pinged) {
            sequence += 1;
            for (target, lost, rtt_ms) in [
                ("near", seen.near_lost, seen.near_rtt_ms),
                ("far", seen.far_lost, seen.far_rtt_ms),
            ] {
                if i >= lost {
                    let at = T0 + second * 1_000 + i * 200 + rtt_ms;
                    text += &format!("{at}\tprobe\t{target}\t{sequence}\t{rtt_ms}000\n");
                }
            }
        }
    }
    text
}

/// Nothing but the stall itself: the exchange.
fn quiet(_: i64, _: i64, _: &mut Second) {}

struct Fixture {
    dir: TempDir,
    config: IngestConfig,
    minutes: i64,
}

impl Fixture {
    fn new(tag: &str, records: Vec<(i64, RawLine)>, journal: &[Value]) -> Self {
        let dir = TempDir::new(tag);
        let config = config(dir.path());
        write(&config, records, journal);
        Self {
            dir,
            config,
            minutes: MINUTES,
        }
    }

    fn stalled(tag: &str) -> Self {
        Self::new(tag, stalled_capture(), &stalled_journal())
    }

    fn file(&self, name: &str, text: &str) -> PathBuf {
        let path = self.dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        path
    }

    /// The report with one evidence file.
    fn report(&self, text: &str) -> String {
        let file = self.file("evidence.tsv", text);
        let (pass, out) = with_evidence(&self.config, T0, T0 + self.minutes * MIN, &[file]);
        assert!(pass, "{out}");
        out
    }

    /// The class row of its one episode.
    fn class(&self, text: &str) -> BTreeMap<String, String> {
        only_class(&self.report(text))
    }
}

fn only_class(report: &str) -> BTreeMap<String, String> {
    let mut rows = rows(report, "CLASS");
    assert_eq!(rows.len(), 1, "{report}");
    rows.remove(0)
}

#[test]
fn a_stall_is_classified_from_its_evidence() {
    let fixture = Fixture::stalled("lag-class");
    let inside = |minute: i64| STALLED.contains(&minute);

    let host = fixture.report(&evidence(|minute, _, seen| {
        seen.recvq = if inside(minute) { 97_312 } else { 0 };
    }));
    let class = only_class(&host);
    let minute_4 = (T0 + 4 * MIN).to_string();
    assert_eq!(
        pick(&class, &["first_minute_ms", "class", "place"]),
        [minute_4.as_str(), "host", "-"]
    );
    assert!(class["reasons"].contains("97312 bytes unread"), "{class:?}");

    // Six of 30 segments out of order, and one second in 20 of the near
    // pings lost.
    let network = evidence(|minute, second, seen| {
        seen.out_of_order = if inside(minute) { 6 } else { 0 };
        seen.near_lost = if inside(minute) && second % 20 == 0 {
            5
        } else {
            0
        };
        seen.far_lost = seen.near_lost;
    });
    let network = fixture.report(&network);
    assert_eq!(
        pick(&only_class(&network), &["class", "place"]),
        ["network", "local-uplink-or-operator"]
    );
    let minute = rows(&network, "EVIDENCE")
        .into_iter()
        .find(|row| row["minute_ms"] == minute_4)
        .unwrap();
    assert_eq!(
        pick(
            &minute,
            &[
                "seconds",
                "depth_seconds",
                "segments",
                "out_of_order",
                "out_of_order_pct",
                "near_sent",
                "near_lost",
                "near_rtt_p50_ms",
                "far_lost",
                "far_rtt_p50_ms",
                "uplink",
                "clock_moved_ms",
                "depth_run_delay_ms",
                "pause_ms",
            ]
        ),
        [
            "60", "60", "1800", "360", "20.00", "300", "15", "20", "15", "240", "mobile", "0",
            "60", "-"
        ]
    );

    let exchange = fixture.report(&evidence(quiet));
    assert_eq!(
        pick(&only_class(&exchange), &["class", "place"]),
        ["exchange", "-"],
        "{exchange}"
    );
    let coverage = rows(&exchange, "COVERAGE");
    assert_eq!(
        pick(
            &coverage[0],
            &[
                "evidence_files",
                "skipped_lines",
                "minutes",
                "depth_and_evidence_minutes",
                "usual_minutes"
            ]
        ),
        ["1", "0", "10", "10", "6"]
    );

    // The evidence changes nothing of the series, and no path is printed.
    let (_, bare) = capture_lag(&fixture.config, T0, T0 + MINUTES * MIN);
    let series = |text: &str| -> Vec<String> {
        let own = ["LAG", "EPISODE", "SESSION"];
        text.lines()
            .filter(|line| own.contains(&line.trim_start_matches('#').split('\t').next().unwrap()))
            .map(str::to_owned)
            .collect()
    };
    for report in [&host, &network, &exchange] {
        assert_eq!(series(report), series(&bare));
        assert!(!report.contains(&fixture.dir.path().display().to_string()));
    }
}

/// Without `--evidence` the report is what it was before there was any.
#[test]
fn without_evidence_the_output_is_the_series_alone() {
    let fixture = Fixture::stalled("lag-bare");
    let (pass, bare) = capture_lag(&fixture.config, T0, T0 + MINUTES * MIN);
    assert!(pass, "{bare}");
    assert_eq!(rows(&bare, "EPISODE").len(), 1);
    for line in bare.lines() {
        let kind = line.trim_start_matches('#').split('\t').next().unwrap();
        assert!(["LAG", "EPISODE", "SESSION"].contains(&kind), "{line}");
    }
    // With a file that says nothing there is a class, and no guess.
    let class = fixture.class("#mie-evidence 1\n");
    assert_eq!(class["class"], "undetermined");
    assert!(class["reasons"].contains("no evidence"), "{class:?}");
}

#[test]
fn a_short_stall_has_no_class() {
    let records = vec![
        message(RUN, "depth", T0 + 500, 1_500),
        message(RUN, "depth", T0 + MIN + 500, 100),
    ];
    let journal = [start(RUN, T0, &["depth"]), end(RUN, T0 + 2 * MIN)];
    let fixture = Fixture::new("lag-short", records, &journal);
    let file = fixture.file("empty.tsv", "#mie-evidence 1\n");
    let (_, text) = with_evidence(&fixture.config, T0, T0 + 2 * MIN, &[file]);
    assert_eq!(rows(&text, "EPISODE").len(), 1);
    assert!(rows(&text, "CLASS").is_empty(), "{text}");
}

#[test]
fn old_journal_is_undetermined() {
    let mut journal = stalled_journal();
    for line in &mut journal {
        line.as_object_mut().unwrap().remove("local_port");
    }
    let fixture = Fixture::new("lag-old", stalled_capture(), &journal);
    let text = evidence(quiet);
    let class = fixture.class(&text);
    assert_eq!(class["class"], "undetermined");
    assert!(
        class["reasons"].contains("the journal names no local port"),
        "{class:?}"
    );
    // The series is there as before.
    let report = fixture.report(&text);
    assert_eq!(lag_row(&report, "depth", T0 + 4 * MIN)["p99_ms"], "2000");
}

#[test]
fn reused_port_maps_by_time() {
    // Depth moves to another port in minute 5 and `aggTrade` takes the old
    // one over. What happens on that port is not depth's, before and after.
    let moved = T0 + 5 * MIN + 30_000;
    let mut journal = stalled_journal();
    let mut closed = connected(moved, "depth", Value::Null);
    closed["type"] = json!("disconnected");
    journal.insert(3, closed);
    journal.insert(4, connected(moved, "depth", json!(PORT + 7)));
    journal.insert(5, connected(moved + 5_000, "aggTrade", json!(PORT)));
    let fixture = Fixture::new("lag-reused", stalled_capture(), &journal);
    let after = |minute: i64, second: i64| minute * 60 + second >= 5 * 60 + 30;
    let on_old_port = evidence(|minute, second, seen| {
        if after(minute, second) {
            seen.port = PORT + 7;
            seen.others = vec![(PORT, 20), (PORT + 1, 0)];
        } else {
            seen.others = vec![(PORT + 7, 20), (PORT + 1, 0)];
        }
    });
    assert_eq!(fixture.class(&on_old_port)["class"], "exchange");
    // The same loss on depth's own port, wherever it is.
    let on_depth = evidence(|minute, second, seen| {
        let loss = if STALLED.contains(&minute) { 6 } else { 0 };
        seen.out_of_order = loss;
        if after(minute, second) {
            seen.port = PORT + 7;
            seen.others = vec![(PORT, 0)];
        }
    });
    assert_eq!(fixture.class(&on_depth)["class"], "network");
}

/// The exchange is what is left when nothing else shows, so whatever is
/// missing must not lead there.
#[test]
fn missing_evidence_is_never_the_exchange() {
    let fixture = Fixture::stalled("lag-missing");
    let whole = evidence(quiet);
    assert_eq!(fixture.class(&whole)["class"], "exchange");
    let time = |line: &str| line.split('\t').next().unwrap().parse::<i64>().unwrap_or(0);
    let without = |gone: &dyn Fn(&str) -> bool| -> String {
        whole
            .split_inclusive('\n')
            .filter(|line| line.starts_with('#') || !gone(line))
            .collect()
    };
    let depth_socket = format!("\tsock\t{PORT}\t");
    let in_minute = |line: &str, minute: i64| (time(line) - T0).div_euclid(MIN) == minute;
    let mut files: Vec<(String, String)> = vec![
        (
            "no socket lines".into(),
            without(&|l| l.contains("\tsock\t")),
        ),
        (
            "no depth socket".into(),
            without(&|l| l.contains(&depth_socket)),
        ),
        ("no sys lines".into(), without(&|l| l.contains("\tsys\t"))),
        (
            "no near target".into(),
            without(&|l| l.contains("\tnear\t")),
        ),
        ("no far target".into(), without(&|l| l.contains("\tfar\t"))),
        (
            "the far target never answers".into(),
            without(&|l| l.contains("\tfar\t") && !l.contains("start")),
        ),
        (
            "started in the stall".into(),
            without(&|l| time(l) < T0 + 4 * MIN + 10_000),
        ),
        ("only the header".into(), "#mie-evidence 1\n".into()),
        (
            "counters `ss` does not know".into(),
            whole.replace("\t0\t", "\t-\t"),
        ),
        (
            "out-of-order counter not known".into(),
            whole
                .split_inclusive('\n')
                .map(|line| {
                    let mut fields: Vec<&str> = line.split('\t').collect();
                    if fields.get(1) == Some(&"sock") {
                        fields[4] = "-";
                    }
                    fields.join("\t")
                })
                .collect(),
        ),
    ];
    for minute in 3..8 {
        for kind in ["\tsys\t", "\tsock\t", "\tnear\t", "\tfar\t", "\t"] {
            files.push((
                format!("no {kind:?} in minute {minute}"),
                without(&|l| in_minute(l, minute) && l.contains(kind)),
            ));
        }
        let end = whole
            .find(&format!("{}\tsys", T0 + minute * MIN + 30_020))
            .unwrap();
        files.push((
            format!("ended in minute {minute}"),
            whole[..end + 9].to_owned(),
        ));
    }
    for (what, text) in &files {
        let class = fixture.class(text);
        assert_ne!(class["class"], "exchange", "{what}: {class:?}");
        assert!(!class["reasons"].is_empty());
    }

    // The journal or the store lacks something, the evidence nothing.
    let judged = |tag: &str, records: Vec<(i64, RawLine)>, journal: &[Value]| {
        Fixture::new(tag, records, journal).class(&whole)["class"].clone()
    };
    let mut journal = stalled_journal();
    journal[1]["local_port"] = Value::Null;
    assert_eq!(
        judged("lag-null", stalled_capture(), &journal),
        "undetermined"
    );
    journal[1]["local_port"] = json!(PORT + 9);
    assert_eq!(
        judged("lag-other", stalled_capture(), &journal),
        "undetermined"
    );
    journal.remove(1);
    assert_eq!(
        judged("lag-lost", stalled_capture(), &journal),
        "undetermined"
    );
    // `markPrice` was not captured, or stopped with depth.
    let mut records = stalled_capture();
    records.retain(|(_, line)| line.stream == "depth");
    assert_eq!(
        judged("lag-no-mark", records, &stalled_journal()),
        "undetermined"
    );
    let mut records = stalled_capture();
    let mark_gap = T0 + 5 * MIN..T0 + 5 * MIN + 20_000;
    records.retain(|(at, line)| line.stream == "depth" || !mark_gap.contains(at));
    assert_eq!(
        judged("lag-mark-gap", records, &stalled_journal()),
        "undetermined"
    );
    // Nothing on the depth connection for eight seconds of each stalled
    // minute, and then all of it at once, as after a blackout of this one
    // connection. The other connection and the pings show nothing.
    let mut records = stalled_capture();
    hold(&mut records, 20_000..28_000, true);
    let held = judged("lag-held", records, &stalled_journal());
    assert_eq!(held, "undetermined");
    // A minute without any depth message although segments arrived.
    let mut records = stalled_capture();
    let silent = T0 + 5 * MIN..T0 + 6 * MIN;
    records.retain(|(at, line)| line.stream != "depth" || !silent.contains(at));
    assert_eq!(
        judged("lag-silent", records, &stalled_journal()),
        "undetermined"
    );
}

#[test]
fn unknown_minutes_are_no_evidence() {
    // Killed: the last seal pass came at the end of minute 5, so what the
    // store holds of minutes 6 and 7 may be a part, and 8 and 9 are unknown.
    let mut journal = stalled_journal();
    journal.pop();
    journal.push(sealed(RUN, T0 + 6 * MIN - 1));
    journal.push(stats(RUN, T0 + MINUTES * MIN - 1));
    let mut records = stalled_capture();
    records.retain(|(at, _)| *at < T0 + 8 * MIN);
    let fixture = Fixture::new("lag-unknown-evidence", records, &journal);
    // Signals of a host stall in every minute, unknown ones included.
    let report = fixture.report(&evidence(|minute, _, seen| {
        seen.recvq = if minute >= 4 { 97_312 } else { 0 };
    }));
    let class = only_class(&report);
    assert_eq!(class["class"], "undetermined", "{class:?}");
    // Minutes 0 to 3 are the usual ones: 8 and 9 have evidence, but nobody
    // knows whether they stalled.
    let coverage = rows(&report, "COVERAGE");
    assert_eq!(
        pick(
            &coverage[0],
            &["minutes", "depth_and_evidence_minutes", "usual_minutes"]
        ),
        ["10", "6", "4"]
    );

    // Unknown minutes alone are no episode, whatever the evidence says.
    let mut records = stalled_capture();
    records.retain(|(at, _)| *at < T0 + 4 * MIN);
    journal[3] = sealed(RUN, T0 + 4 * MIN);
    let fixture = Fixture::new("lag-unknown-only", records, &journal);
    let report = fixture.report(&evidence(|_, _, seen| seen.recvq = 97_312));
    assert!(rows(&report, "CLASS").is_empty(), "{report}");
    assert_eq!(session(&report)["unknown"], "6");
}

/// `markPrice` ten seconds late: the path stood still for all streams, so
/// the minute does not show what is usual, whatever depth did in it.
#[test]
fn a_wide_minute_is_not_a_usual_one() {
    let records = capture(MINUTES, |minute, second| {
        let depth = if STALLED.contains(&minute) {
            2_000
        } else {
            100
        };
        let mark = if (minute, second) == (1, 30) {
            10_000
        } else {
            120
        };
        (depth, mark)
    });
    let fixture = Fixture::new("lag-wide", records, &stalled_journal());
    let coverage = rows(&fixture.report(&evidence(quiet)), "COVERAGE");
    assert_eq!(coverage[0]["usual_minutes"], "5");
}

#[test]
fn a_restart_has_one_evidence_file_per_run() {
    // The second half of the run's evidence comes from a new script.
    let fixture = Fixture::stalled("lag-two-files");
    let whole = evidence(quiet);
    let cut = whole.find(&format!("{}\tsock", T0 + 5 * MIN + 20)).unwrap();
    let cut_at = T0 + 5 * MIN;
    let first = fixture.file("a.tsv", &whole[..cut]);
    let second = format!(
        "#mie-evidence 1\n{cut_at}\tprobe\tnear\tstart\n{cut_at}\tprobe\tfar\tstart\n{}",
        &whole[cut..]
    );
    // A new ping counts from 1.
    let second: String = second
        .split_inclusive('\n')
        .map(|line| {
            let mut fields: Vec<String> = line.split('\t').map(str::to_owned).collect();
            if fields.len() == 5 && fields[1] == "probe" {
                fields[3] = (fields[3].parse::<i64>().unwrap() - 1_500).to_string();
            }
            fields.join("\t")
        })
        .collect();
    let second = fixture.file("b.tsv", &second);
    let (from, to) = (T0, T0 + MINUTES * MIN);
    let files = [first.clone(), second];
    let (_, report) = with_evidence(&fixture.config, from, to, &files);
    assert_eq!(only_class(&report)["class"], "exchange", "{report}");
    let (_, half) = with_evidence(&fixture.config, from, to, &files[..1]);
    assert_eq!(only_class(&half)["class"], "undetermined", "{half}");

    // The same file twice would count everything twice; a file that is no
    // evidence is refused.
    let mut out = Vec::new();
    let mut refused =
        |files: &[PathBuf]| lag::run(&fixture.config, from, to, files, &mut out).unwrap_err();
    assert!(refused(&[first.clone(), first.clone()]).contains("same"));
    let other = fixture.file("c.tsv", "#mie-evidence 2\n");
    assert!(refused(&[other]).contains("the first line is not"));
    assert!(refused(&[fixture.dir.path().join("none.tsv")]).contains("none.tsv"));
}

/// The class and place of a stalled capture with this evidence.
fn judged(tag: &str, change: impl FnMut(i64, i64, &mut Second)) -> (String, String) {
    let class = Fixture::stalled(tag).class(&evidence(change));
    (class["class"].clone(), class["place"].clone())
}

fn stalls(minute: i64) -> bool {
    STALLED.contains(&minute)
}

/// Six of 30 segments out of order: what 3 % of loss leaves.
const LOSSY: u64 = 6;

/// A queue on the way to the near target loses no ping, and is no evidence
/// of a cause behind that target.
#[test]
fn a_queue_is_placed_on_its_path() {
    let near = judged("lag-near-queue", |minute, _, seen| {
        if stalls(minute) {
            (seen.near_rtt_ms, seen.far_rtt_ms) = (1_020, 1_240);
        }
    });
    let local = "local-uplink-or-operator";
    assert_eq!((near.0.as_str(), near.1.as_str()), ("network", local));
    // Loss, and a queue that only the far target shows.
    let far = judged("lag-far-queue", |minute, _, seen| {
        if stalls(minute) {
            (seen.out_of_order, seen.far_rtt_ms) = (LOSSY, 700);
        }
    });
    assert_eq!((far.0.as_str(), far.1.as_str()), ("network", "transit"));
    // Near replies late for less than half of each minute: not a queue for
    // N3, and no clean path either.
    let part = judged("lag-part-queue", |minute, second, seen| {
        if stalls(minute) {
            seen.out_of_order = LOSSY;
            if second < 20 {
                (seen.near_rtt_ms, seen.far_rtt_ms) = (420, 640);
            }
        }
    });
    let open = "undetermined";
    assert_eq!((part.0.as_str(), part.1.as_str()), ("network", open));
}

/// Small pings that all come back do not say where large segments get lost:
/// a radio link can drop these alone.
#[test]
fn loss_that_no_ping_shows_names_no_route() {
    let place = judged("lag-large-loss", |minute, _, seen| {
        seen.out_of_order = if stalls(minute) { LOSSY } else { 0 };
    });
    let unseen = "not-seen-by-pings";
    assert_eq!((place.0.as_str(), place.1.as_str()), ("network", unseen));
}

/// Four silences of 0.96 s a minute: each is too short for a silence, and
/// makes messages 1 s late all the same. A reader that stops does this, and
/// a blackout of the depth connection.
#[test]
fn short_silences_are_not_the_exchange() {
    let mut records = capture(MINUTES, |_, _| (250, 120));
    for second in [10, 25, 40, 55] {
        let from = second * 1_000 + 60;
        hold(&mut records, from..from + 950, true);
    }
    let fixture = Fixture::new("lag-short-silences", records, &stalled_journal());
    let report = fixture.report(&evidence(quiet));
    assert_eq!(lag_row(&report, "depth", T0 + 4 * MIN)["p99_ms"], "1010");
    assert_ne!(only_class(&report)["class"], "exchange", "{report}");
}

/// One second in which every round trip took a second longer.
#[test]
fn a_short_queue_is_not_the_exchange() {
    let inside = |minute, second| stalls(minute) && second == 30;
    let records = capture(MINUTES, |minute, second| {
        (if inside(minute, second) { 1_500 } else { 100 }, 120)
    });
    let fixture = Fixture::new("lag-short-queue", records, &stalled_journal());
    let class = fixture.class(&evidence(|minute, second, seen| {
        if inside(minute, second) {
            (seen.near_rtt_ms, seen.far_rtt_ms) = (1_200, 1_400);
        }
    }));
    assert_ne!(class["class"], "exchange", "{class:?}");
}

/// 0.8 s more on every path for 29 s of each minute, `markPrice` just under
/// its bound: the medians stay as usual.
#[test]
fn a_queue_of_half_a_minute_is_not_the_exchange() {
    let inside = |minute, second| stalls(minute) && second < 29;
    let records = capture(MINUTES, |minute, second| {
        if inside(minute, second) {
            (1_200, 980)
        } else {
            (100, 120)
        }
    });
    let fixture = Fixture::new("lag-half-queue", records, &stalled_journal());
    let class = fixture.class(&evidence(|minute, second, seen| {
        if inside(minute, second) {
            (seen.near_rtt_ms, seen.far_rtt_ms) = (820, 1_040);
        }
    }));
    assert_ne!(class["class"], "exchange", "{class:?}");
}

/// A queue of 850 ms for the depth connection alone, over a stall of two
/// minutes. The kernel takes an eighth of each new sample, one in 30 s.
#[test]
fn a_queue_for_depth_alone_is_not_the_exchange() {
    let records = capture(MINUTES, |minute, _| {
        (if (4..6).contains(&minute) { 1_100 } else { 100 }, 120)
    });
    let fixture = Fixture::new("lag-depth-queue", records, &stalled_journal());
    let class = fixture.class(&evidence(|minute, second, seen| {
        if (4..6).contains(&minute) {
            let sample = (minute - 4) * 2 + second / 30;
            seen.rtt_ms = [346, 439, 521, 592][sample as usize];
        }
    }));
    assert_ne!(class["class"], "exchange", "{class:?}");
}

/// The near path is dark for 28 s of each minute, and the reader is behind
/// at two ticks.
#[test]
fn lost_pings_speak_against_the_host() {
    let (class, _) = judged("lag-host-dark", |minute, second, seen| {
        if stalls(minute) {
            seen.near_lost = if (10..38).contains(&second) { 5 } else { 0 };
            seen.recvq = if (20..22).contains(&second) {
                97_312
            } else {
                0
            };
        }
    });
    assert_eq!(class, "undetermined");
}

/// Nothing arrives for 10 s, and the script misses four ticks meanwhile. A
/// host that stood still would not have sent the pings that got lost.
#[test]
fn a_blackout_is_no_pause_of_the_host() {
    let mut records = stalled_capture();
    hold(&mut records, 28_000..38_000, false);
    let fixture = Fixture::new("lag-blackout", records, &stalled_journal());
    let report = fixture.report(&evidence(|minute, second, seen| {
        if stalls(minute) && (28..38).contains(&second) {
            (seen.near_lost, seen.far_lost) = (5, 5);
            seen.ticked = !(30..34).contains(&second);
        }
    }));
    assert_eq!(only_class(&report)["class"], "undetermined", "{report}");
    let minute = &rows(&report, "EVIDENCE")[4];
    assert_eq!(pick(minute, &["pause_ms", "script_gaps"]), ["-", "1"]);
}

/// The same silence with the pings standing still as well: the host.
#[test]
fn a_pause_of_the_host_is_the_host() {
    let mut records = capture(MINUTES, |_, _| (100, 120));
    hold(&mut records, 30_000..38_000, false);
    let fixture = Fixture::new("lag-pause", records, &stalled_journal());
    let report = fixture.report(&evidence(|minute, second, seen| {
        if stalls(minute) && (30..38).contains(&second) {
            seen.pinged = false;
            seen.ticked = second == 30;
        }
    }));
    assert_eq!(only_class(&report)["class"], "host", "{report}");
    let minute = &rows(&report, "EVIDENCE")[4];
    assert_eq!(pick(minute, &["pause_ms", "near_lost"]), ["8000", "0"]);
}

/// 20 packets a minute dropped somewhere on the host do not explain 300
/// segments of depth out of order.
#[test]
fn unrelated_drops_do_not_make_a_host_stall() {
    for (tag, near_lost) in [("lag-drops-lost", 5), ("lag-drops-clean", 0)] {
        let (class, _) = judged(tag, |minute, second, seen| {
            if stalls(minute) {
                seen.out_of_order = 5;
                seen.drops = u64::from(second % 3 == 0);
                seen.near_lost = if second % 30 == 15 { near_lost } else { 0 };
            }
        });
        assert_eq!(class, "undetermined", "{tag}");
    }
}

/// The cause may lie in the minute before the episode, so that one must be
/// as quiet as the stalled ones.
#[test]
fn the_minute_before_an_exchange_stall_is_quiet() {
    let drops = judged("lag-before-drops", |minute, second, seen| {
        seen.drops = u64::from(minute == 3 && second % 3 == 0);
    });
    let queue = judged("lag-before-queue", |minute, _, seen| {
        if minute == 3 {
            (seen.near_rtt_ms, seen.far_rtt_ms) = (420, 640);
        }
    });
    let mark = |tag: &str, late: i64| {
        let records = capture(MINUTES, |minute, second| {
            let depth = if stalls(minute) { 2_000 } else { 100 };
            (
                depth,
                if (minute, second) == (3, 40) {
                    late
                } else {
                    120
                },
            )
        });
        let fixture = Fixture::new(tag, records, &stalled_journal());
        fixture.class(&evidence(quiet))["class"].clone()
    };
    let classes = [
        drops.0,
        queue.0,
        mark("lag-before-late", 1_000),
        mark("lag-before-wide", 10_000),
    ];
    assert_eq!(classes, ["undetermined"; 4]);
    assert_eq!(mark("lag-before-quiet", 999), "exchange");
}

/// The October sessions as far as they are known: 1 to 6 % of loss for
/// twelve minutes, both targets losing pings, `markPrice` with late tails,
/// and a depth connection that falls behind until the far side closes it,
/// every 78 s, and comes back on a new port. The out-of-order share per loss
/// is that of the test link (16 % at 2 %, 30 % at 7 %).
#[test]
fn an_october_stall_is_the_network() {
    const LONG: i64 = 24;
    let slow = 8..20_i64;
    let first = slow.start * 60;
    // The connection of a second: its number, and its age.
    let connection = |second: i64| ((second - first) / 78, (second - first) % 78);
    for permille in [10_u64, 20, 40, 60] {
        let mut state = permille;
        // The minimal standard generator: the same evidence every time.
        let mut happens = move |permille: u64| {
            state = state * 48_271 % 2_147_483_647;
            state % 1_000 < permille
        };
        let mut records = capture(LONG, |minute, second| {
            let (_, age) = connection(minute * 60 + second);
            let behind = slow.contains(&minute);
            let late = behind && happens(permille);
            (
                if behind { 200 + age * 375 } else { 150 },
                if late { 640 + age * 5 } else { 120 },
            )
        });
        let mut journal = vec![
            start(RUN, T0, &["markPrice", "depth"]),
            connected(T0 + 1, "depth", json!(PORT)),
            connected(T0 + 2, "markPrice", json!(PORT + 1)),
        ];
        let port = |number: i64| PORT + 10 + u16::try_from(number).unwrap();
        let mut downs = Vec::new();
        for (number, second) in (first..slow.end * 60).step_by(78).enumerate() {
            let closed = T0 + second * 1_000 + 300;
            let mut line = connected(closed, "depth", Value::Null);
            line["type"] = json!("disconnected");
            journal.push(line);
            let new = port(number as i64);
            journal.push(connected(closed + 700, "depth", json!(new)));
            downs.push(closed..closed + 700);
        }
        journal.push(end(RUN, T0 + LONG * MIN));
        let down = |at: &i64| downs.iter().any(|down| down.contains(at));
        records.retain(|(at, line)| line.stream != "depth" || !down(at));
        let text = evidence_of(LONG, |minute, second, seen| {
            let second = minute * 60 + second;
            if second > first {
                // `ss` finds the new socket one tick after the journal.
                let known = (second - 2).max(first - 1);
                seen.port = if known < first {
                    PORT
                } else {
                    port(connection(known.min(slow.end * 60 - 1)).0)
                };
            }
            // The script misses a tick now and then.
            seen.ticked = second % 47 != 5;
            if slow.contains(&minute) {
                let mut count = |of: i64, permille| (0..of).filter(|_| happens(permille)).count();
                seen.out_of_order = count(30, (8 * permille).min(300)) as u64;
                seen.near_lost = count(5, permille) as i64;
                seen.far_lost = count(5, permille) as i64;
            }
        });
        let mut fixture = Fixture::new(&format!("lag-october-{permille}"), records, &journal);
        fixture.minutes = LONG;
        let class = fixture.class(&text);
        assert_eq!(
            pick(&class, &["class", "place"]),
            ["network", "local-uplink-or-operator"],
            "{permille}: {class:?}"
        );
    }
}

/// Eight packets a minute that the host drops can put all of 180 segments
/// out of order, and lose the pings as well.
#[test]
fn drops_of_the_host_are_no_loss_on_the_network() {
    let class = Fixture::stalled("lag-own-drops").class(&evidence(|minute, second, seen| {
        if stalls(minute) {
            seen.out_of_order = 3;
            seen.drops = u64::from(second % 8 == 0);
            seen.near_lost = i64::from(second % 30 == 10);
        }
    }));
    assert_eq!(class["class"], "undetermined", "{class:?}");
    assert!(class["reasons"].contains("dropped 32 packets"), "{class:?}");
}

/// A host that drops as many all the time does not hide a loss.
#[test]
fn usual_drops_do_not_hide_a_loss() {
    let class = Fixture::stalled("lag-usual-drops").class(&evidence(|minute, second, seen| {
        seen.drops = u64::from(second % 3 == 0);
        if stalls(minute) {
            seen.out_of_order = LOSSY;
            seen.near_lost = i64::from(second % 6 == 0);
            seen.far_lost = seen.near_lost;
        }
    }));
    assert_eq!(
        pick(&class, &["class", "place"]),
        ["network", "local-uplink-or-operator"],
        "{class:?}"
    );
    assert!(class["reasons"].contains("the host dropped"), "{class:?}");
}

/// 40 packets a minute dropped at the uplink beside a loss of large segments
/// on the path. Drops at the uplink that hit depth would hit the pings too.
#[test]
fn uplink_drops_without_lost_pings_are_not_depths() {
    let (class, _) = judged("lag-uplink-drops", |minute, second, seen| {
        if stalls(minute) {
            seen.out_of_order = 5;
            seen.link_drops = u64::from(second % 3 != 0);
        }
    });
    assert_eq!(class, "undetermined");
}

/// Depth is silent for 8 s of each minute with nothing unread, and the
/// reader is two ticks behind some time later.
#[test]
fn a_silence_with_nothing_unread_is_not_the_hosts() {
    let mut records = capture(MINUTES, |_, _| (100, 120));
    hold(&mut records, 10_000..18_000, true);
    let fixture = Fixture::new("lag-dark-route", records, &stalled_journal());
    let behind = |at: std::ops::Range<i64>| {
        fixture.class(&evidence(|minute, second, seen| {
            let unread = stalls(minute) && at.contains(&second);
            seen.recvq = if unread { 97_312 } else { 0 };
        }))
    };
    let later = behind(40..42);
    assert_eq!(later["class"], "undetermined", "{later:?}");
    // The reader that stands still is behind during its silence.
    let host = behind(11..18);
    assert_eq!(host["class"], "host", "{host:?}");
}

/// The sender is steadily 2 s late, and the reader two ticks behind in every
/// other minute: two seconds of a minute.
#[test]
fn a_reader_two_ticks_behind_makes_no_minute_late() {
    let (class, _) = judged("lag-late-sender", |minute, second, seen| {
        let behind = stalls(minute) && minute % 2 == 0 && (20..22).contains(&second);
        seen.recvq = if behind { 97_312 } else { 0 };
    });
    assert_eq!(class, "undetermined");
}

/// The row itself says when it leaves the question of the uplink open.
#[test]
fn a_loss_without_a_place_says_nothing_about_the_uplink() {
    let open = "does not say whether the uplink is the cause";
    let unseen = Fixture::stalled("lag-open").class(&evidence(|minute, _, seen| {
        seen.out_of_order = if stalls(minute) { LOSSY } else { 0 };
    }));
    assert_eq!(unseen["place"], "not-seen-by-pings");
    assert!(unseen["reasons"].contains(open), "{unseen:?}");
    let local = Fixture::stalled("lag-placed").class(&evidence(|minute, second, seen| {
        if stalls(minute) {
            seen.out_of_order = LOSSY;
            seen.near_lost = i64::from(second % 20 == 0);
            seen.far_lost = seen.near_lost;
        }
    }));
    assert_eq!(local["place"], "local-uplink-or-operator");
    assert!(!local["reasons"].contains(open), "{local:?}");
}

/// Bursts of loss leave few segments out of order: 3 % here. The near pings
/// that got lost confirm them, unless they always do.
#[test]
fn lost_pings_confirm_a_loss_under_five_percent() {
    let judge = |tag: &str, ooo: u64, near: [i64; 2]| {
        judged(tag, |minute, second, seen| {
            let inside = stalls(minute);
            seen.out_of_order = if inside { ooo } else { 0 };
            let every = near[usize::from(inside)];
            seen.near_lost = i64::from(every > 0 && second % every == 0);
            seen.far_lost = seen.near_lost;
        })
    };
    let local = ("network".to_owned(), "local-uplink-or-operator".to_owned());
    let open = ("undetermined".to_owned(), "-".to_owned());
    // Three pings of 300 in each stalled minute, none elsewhere.
    assert_eq!(judge("lag-confirmed", 1, [0, 20]), local);
    // One of the two alone.
    assert_eq!(judge("lag-unconfirmed", 1, [0, 0]), open);
    assert_eq!(judge("lag-pings-alone", 0, [0, 20]), open);
    // A near target that answers no more than so many pings a second.
    assert_eq!(judge("lag-rate-limit", 1, [20, 20]), open);
}

/// One gap of 1.2 s in one of four minutes loses 0.5 % of the pings, on any
/// mobile link. It says nothing about the loss of the other minutes.
#[test]
fn one_gap_of_the_pings_does_not_place_a_stall() {
    let gap = |tag: &str, ooo: u64, near: bool| {
        judged(tag, |minute, second, seen| {
            seen.out_of_order = if stalls(minute) { ooo } else { 0 };
            if minute == 5 {
                let lost = [5, 1].get(second as usize).copied().unwrap_or(0);
                seen.far_lost = lost;
                seen.near_lost = if near { lost } else { 0 };
            }
        })
    };
    let open = |class: &str, place: &str| (class.to_owned(), place.to_owned());
    // 3 % out of order needs the pings to be a loss at all, 20 % does not.
    assert_eq!(gap("lag-gap-small", 1, true), open("undetermined", "-"));
    let network = open("network", "undetermined");
    assert_eq!(gap("lag-gap-large", LOSSY, true), network);
    assert_eq!(gap("lag-gap-far", LOSSY, false), network);
}

/// Far pings cross the uplink too. When they are clean, the near target is
/// at fault and not the way to it.
#[test]
fn a_clean_far_target_speaks_against_the_uplink() {
    let network = ("network".to_owned(), "undetermined".to_owned());
    let loss = judged("lag-near-alone", |minute, second, seen| {
        if stalls(minute) {
            seen.out_of_order = LOSSY;
            seen.near_lost = i64::from(second % 20 == 0);
        }
    });
    assert_eq!(loss, network);
    let queue = judged("lag-near-queue-alone", |minute, _, seen| {
        if stalls(minute) {
            seen.near_rtt_ms = 1_020;
        }
    });
    assert_eq!(queue, network);
}

/// What the host itself sends and receives shows beside the stall. A file
/// from before the sent bytes were sampled still reads, and nothing else
/// changes.
#[test]
fn the_uplinks_bytes_are_printed_per_minute() {
    let fixture = Fixture::stalled("lag-uplink-bytes");
    let text = evidence(|minute, _, seen| {
        if stalls(minute) {
            (seen.link_bytes, seen.link_sent) = (5_000_000, 2_000_000);
        }
    });
    let report = fixture.report(&text);
    let minutes = rows(&report, "EVIDENCE");
    let bytes = |minute: usize| {
        let columns = ["uplink_received_bytes", "uplink_sent_bytes"];
        columns.map(|column| minutes[minute][column].as_str())
    };
    assert_eq!(bytes(3), ["2400000", "1200000"]);
    assert_eq!(bytes(4), ["300000000", "120000000"]);
    assert_eq!(bytes(5), ["300000000", "120000000"]);

    let before: String = text
        .split_inclusive('\n')
        .map(|line| {
            let mut fields: Vec<&str> = line.split('\t').collect();
            if fields.get(1) == Some(&"sys") {
                fields.remove(13);
            }
            fields.join("\t")
        })
        .collect();
    assert_ne!(before, text);
    let old = fixture.report(&before);
    let mut expected = minutes.clone();
    for row in &mut expected {
        row.insert("uplink_sent_bytes".to_owned(), "-".to_owned());
    }
    assert_eq!(rows(&old, "EVIDENCE"), expected);
    for kind in ["CLASS", "COVERAGE"] {
        assert_eq!(rows(&old, kind), rows(&report, kind));
    }
}
