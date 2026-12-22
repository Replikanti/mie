//! `mie capture-lag` over captures written directly (#236).

mod common;

use common::{D0, HOUR, RawLine, TempDir, config, write_received};
use mie_adapter_binance::BinanceStream;
use mie_adapter_binance::normalize::record_time;
use mie_cli::config::IngestConfig;
use mie_cli::lag;
use serde_json::{Value, json};
use std::collections::BTreeMap;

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
    let mut out = Vec::new();
    let pass = lag::run(config, from, to, &mut out).expect("the report runs");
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
