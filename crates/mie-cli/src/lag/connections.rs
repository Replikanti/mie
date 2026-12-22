//! Which local port the depth stream used when, from the journal (ADR-069).
//!
//! The evidence script sees sockets, not streams. The `connected` line of a
//! stream names its socket's local port, and the port stands for the stream
//! until the connection's `disconnected` or `planned_rotation` line. A port
//! is reused by later connections, so it is only ever looked up by time.
//!
//! What the journal does not say stays unknown and never reads as "no
//! connection": the time after a run's last line, and the time before an end
//! of a connection whose `connected` line is missing.

use super::Span;
use mie_adapter_binance::BinanceStream;
use serde_json::Value;
use std::collections::BTreeMap;

/// What the journal says about the depth connection at one time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Depth {
    /// Connected: the ordinal of the connection, and its port when its line
    /// names one.
    Up(usize, Option<u16>),
    /// A run was up without a depth connection.
    Down,
    /// The journal does not say.
    Unknown,
}

/// The state of the depth connection over time, in journal order.
#[derive(Debug, Default)]
pub(super) struct Connections(Vec<(i64, Depth)>);

impl Connections {
    /// The depth connections of the runs in `spans`.
    pub(super) fn read(journal: &[u8], spans: &BTreeMap<String, Span>) -> Self {
        let mut states: Vec<(i64, Depth)> = Vec::new();
        // The run whose lines come now, and the time of its last line.
        let mut open: Option<(String, i64)> = None;
        let mut ordinal = 0;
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
            if !spans.contains_key(run) {
                continue;
            }
            if kind == "run_start" {
                if let Some((_, last)) = open.take() {
                    states.push((last + 1, Depth::Unknown));
                }
                states.push((at, Depth::Down));
                open = Some((run.to_owned(), at));
                continue;
            }
            let Some((_, last)) = open.as_mut().filter(|(current, _)| current == run) else {
                continue;
            };
            *last = at;
            let depth = value["stream"].as_str() == Some(BinanceStream::Depth.raw_name());
            match kind {
                "connected" if depth => {
                    ordinal += 1;
                    let port = value["local_port"].as_u64();
                    let port = port.and_then(|port| u16::try_from(port).ok());
                    states.push((at, Depth::Up(ordinal, port.filter(|port| *port > 0))));
                }
                "disconnected" | "planned_rotation" if depth => {
                    if let Some((_, state)) = states.last_mut()
                        && !matches!(state, Depth::Up(..))
                    {
                        *state = Depth::Unknown;
                    }
                    states.push((at, Depth::Down));
                }
                "run_end" => {
                    states.push((at, Depth::Unknown));
                    open = None;
                }
                _ => {}
            }
        }
        if let Some((_, last)) = open {
            states.push((last + 1, Depth::Unknown));
        }
        Self(states)
    }

    /// The state at `at_ms`.
    pub(super) fn at(&self, at_ms: i64) -> Depth {
        let state = self.0.iter().rev().find(|(from, _)| *from <= at_ms);
        state.map_or(Depth::Unknown, |(_, state)| *state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn read(lines: &[Value]) -> Connections {
        let text: String = lines.iter().map(|line| format!("{line}\n")).collect();
        let spans = super::super::spans(text.as_bytes(), "binance-um", "BTCUSDT");
        Connections::read(text.as_bytes(), &spans)
    }

    fn line(kind: &str, at_ms: i64) -> Value {
        json!({"type": kind, "run_id": "a", "at_ms": at_ms, "stream": "depth",
            "exit_code": 0})
    }

    fn connected(at_ms: i64, stream: &str, port: Value) -> Value {
        json!({"type": "connected", "run_id": "a", "at_ms": at_ms, "stream": stream,
            "local_port": port})
    }

    #[test]
    fn a_port_stands_for_depth_from_connected_to_its_end() {
        let c = read(&[
            line("run_start", 100),
            connected(200, "depth", json!(50_001)),
            line("disconnected", 300),
            // Another stream takes the port over.
            connected(400, "aggTrade", json!(50_001)),
            connected(500, "depth", json!(50_002)),
            line("planned_rotation", 600),
            connected(600, "depth", json!(50_001)),
            line("run_end", 700),
        ]);
        assert_eq!(c.at(99), Depth::Unknown);
        assert_eq!(c.at(100), Depth::Down);
        assert_eq!(c.at(200), Depth::Up(1, Some(50_001)));
        assert_eq!(c.at(299), Depth::Up(1, Some(50_001)));
        assert_eq!(c.at(300), Depth::Down);
        assert_eq!(c.at(400), Depth::Down);
        assert_eq!(c.at(500), Depth::Up(2, Some(50_002)));
        assert_eq!(c.at(600), Depth::Up(3, Some(50_001)));
        assert_eq!(c.at(700), Depth::Unknown);
    }

    #[test]
    fn a_connection_without_a_readable_port_is_up_without_one() {
        for port in [Value::Null, json!(0), json!(65_536), json!("50001")] {
            let c = read(&[
                line("run_start", 100),
                connected(200, "depth", port),
                line("stats", 300),
            ]);
            assert_eq!(c.at(250), Depth::Up(1, None));
        }
        // The line of a binary from before the field.
        let mut old = connected(200, "depth", Value::Null);
        old.as_object_mut().unwrap().remove("local_port");
        let c = read(&[line("run_start", 100), old, line("stats", 300)]);
        assert_eq!(c.at(250), Depth::Up(1, None));
    }

    #[test]
    fn what_the_journal_does_not_say_is_unknown() {
        // Killed: after the last line the socket may be gone or replaced.
        let c = read(&[
            line("run_start", 100),
            connected(200, "depth", json!(50_001)),
            line("stats", 300),
        ]);
        assert_eq!(c.at(300), Depth::Up(1, Some(50_001)));
        assert_eq!(c.at(301), Depth::Unknown);
        // An end without its `connected` line: a line was lost.
        let c = read(&[
            line("run_start", 100),
            line("disconnected", 300),
            line("run_end", 400),
        ]);
        assert_eq!(c.at(200), Depth::Unknown);
        assert_eq!(c.at(350), Depth::Down);
        // A run of another instrument says nothing.
        let mut other = line("run_start", 100);
        other["symbol"] = json!("ETHUSDT");
        let c = read(&[other, connected(200, "depth", json!(1)), line("stats", 300)]);
        assert_eq!(c.at(250), Depth::Unknown);
    }
}
