//! The real `tools/capture-evidence.sh` against this process and short-lived
//! ones, over loopback (ADR-069).

mod common;

use common::{RawLine, TempDir, config, write_received};
use mie_cli::lag;
use serde_json::json;
use std::io::{ErrorKind, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const TOOLS: [&str; 5] = ["ss", "ping", "ip", "getent", "grep"];

/// How long to wait for what the script does within seconds: on a host short
/// of CPU time a tick alone can take as long. A wait ends as soon as it can.
const PATIENCE: Duration = Duration::from_secs(150);

/// How long the script and its pings may take to end, which they do within a
/// second or so. With `PATIENCE` it stays inside the 180 s that
/// `script_samples_unread_socket` reports on.
const END: Duration = Duration::from_secs(30);

fn script() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tools/capture-evidence.sh")
}

/// The script for `pid`, its pings to two loopback addresses.
fn command(pid: u32, out: &Path, near: &str, far: &str) -> Command {
    let mut command = Command::new("bash");
    command
        .arg(script())
        .args(["--pid", &pid.to_string(), "--out"])
        .arg(out)
        .args(["--near", near, "--far", far])
        .stdin(Stdio::null());
    command
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn now_ms() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    i64::try_from(now.as_millis()).unwrap()
}

/// Waits up to `limit` for `child` to end.
fn ends_within(child: &mut Child, limit: Duration) -> bool {
    let start = Instant::now();
    while start.elapsed() < limit {
        if child.try_wait().unwrap().is_some() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    let _ = child.wait();
    false
}

/// The running processes with `address` on their command line.
fn processes_with(address: &str) -> usize {
    let entries = std::fs::read_dir("/proc").unwrap();
    entries
        .filter_map(|entry| std::fs::read(entry.ok()?.path().join("cmdline")).ok())
        .filter(|line| line.split(|b| *b == 0).any(|arg| arg == address.as_bytes()))
        .count()
}

/// Waits up to `limit` until no process has `address` on its command line.
fn gone_within(address: &str, limit: Duration) -> bool {
    let start = Instant::now();
    while processes_with(address) > 0 {
        if start.elapsed() > limit {
            return false;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    true
}

/// Puts a stand-in for `tool`, a shell script, into the new directory `bin`.
fn stand_in(bin: &Path, tool: &str, body: &str) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir(bin).unwrap();
    std::fs::write(bin.join(tool), format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(bin.join(tool), PermissionsExt::from_mode(0o755)).unwrap();
}

/// Waits until the script `child` has written its first complete tick, whose
/// last line is `sys`.
fn first_tick(child: &mut Child, out: &Path) {
    let start = Instant::now();
    loop {
        let text = std::fs::read_to_string(out).unwrap_or_default();
        let end = text.rfind('\n').unwrap_or(0);
        if text[..end].contains("\tsys\t") {
            return;
        }
        let runs = child.try_wait().unwrap().is_none();
        assert!(runs, "the script ended early: {text}");
        assert!(start.elapsed() < PATIENCE, "no tick: {text}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// What the script writes for this process until it is stopped after its
/// first tick, with the tools in `bin` before the others.
fn one_tick(bin: &Path, out: &Path, near: &str, far: &str) -> String {
    let path = std::env::var("PATH").unwrap();
    let mut child = command(std::process::id(), out, near, far)
        .env("PATH", format!("{}:{path}", bin.display()))
        .spawn()
        .unwrap();
    first_tick(&mut child, out);
    let pid = child.id().to_string();
    assert!(Command::new("kill").arg(&pid).status().unwrap().success());
    assert!(ends_within(&mut child, END));
    std::fs::read_to_string(out).unwrap()
}

/// A loopback connection whose receiving end is never read: the sender, the
/// receiver, and the receiver's local port.
fn unread_socket() -> (TcpStream, TcpStream, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut sender = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (receiver, _) = listener.accept().unwrap();
    sender.set_nonblocking(true).unwrap();
    let chunk = [b'x'; 16 * 1024];
    let mut sent = 0;
    loop {
        match sender.write(&chunk) {
            Ok(n) => sent += n,
            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
            Err(e) => panic!("{e}"),
        }
        if sent >= 1024 * 1024 {
            break;
        }
    }
    assert!(sent >= 64 * 1024, "{sent} bytes fit");
    let port = receiver.local_addr().unwrap().port();
    (sender, receiver, port)
}

/// Whether the complete lines of `text` hold what the report needs: three
/// ticks with the socket on `port`, two of them in a row less than 3 s apart
/// (the report compares no others), and ten replies of each target.
fn sampled_enough(text: &str, port: u16) -> bool {
    let end = text.rfind('\n').map_or(0, |end| end + 1);
    let lines: Vec<Vec<&str>> = text[..end]
        .lines()
        .map(|line| line.split('\t').collect())
        .collect();
    let port = port.to_string();
    // `sys` is the last line of a tick, and has its uptime.
    let ticks: Vec<i64> = lines
        .iter()
        .filter(|sys| sys.len() > 2 && sys[1] == "sys")
        .filter(|sys| {
            let socket = [sys[0], "sock", &port];
            lines.iter().any(|line| line.starts_with(&socket))
        })
        .filter_map(|sys| sys[2].parse().ok())
        .collect();
    let replies = |target| {
        let of = |line: &&Vec<&str>| line.len() == 5 && line[1..3] == ["probe", target];
        lines.iter().filter(of).count()
    };
    ticks.len() >= 3
        && ticks.windows(2).any(|pair| pair[1] - pair[0] < 3_000)
        && replies("near") >= 10
        && replies("far") >= 10
}

#[test]
fn script_samples_unread_socket() {
    let dir = TempDir::new("evidence-socket");
    let out = dir.path().join("evidence.tsv");
    let (_sender, _receiver, port) = unread_socket();
    let start = now_ms();
    let mut child = command(std::process::id(), &out, "127.0.0.61", "127.0.0.62")
        .spawn()
        .unwrap();
    // Some 3 s; on a host short of CPU time a tick alone can take as long.
    // The limit leaves time to stop the script before the report's `end`.
    let end = start + 180_000;
    let spawned = Instant::now();
    loop {
        let text = std::fs::read_to_string(&out).unwrap_or_default();
        if sampled_enough(&text, port) {
            break;
        }
        let runs = child.try_wait().unwrap().is_none();
        assert!(runs, "the script ended early: {text}");
        let waited = spawned.elapsed();
        assert!(waited < PATIENCE, "too few samples: {text}");
        std::thread::sleep(Duration::from_millis(50));
    }
    // As a session script stops it: it ends itself, with its pings.
    let pid = child.id().to_string();
    assert!(Command::new("kill").arg(&pid).status().unwrap().success());
    assert!(ends_within(&mut child, END));
    assert_eq!(child.wait().unwrap().code(), Some(0));
    for address in ["127.0.0.61", "127.0.0.62"] {
        assert!(gone_within(address, END), "{address}");
    }

    let text = std::fs::read_to_string(&out).unwrap();
    assert!(text.starts_with("#mie-evidence 1\n"), "{text}");
    let queues: Vec<u64> = text
        .lines()
        .map(|line| line.split('\t').collect::<Vec<_>>())
        .filter(|fields| fields[1..].first() == Some(&"sock") && fields[2] == port.to_string())
        .map(|fields| fields[3].parse().unwrap())
        .collect();
    assert!(queues.len() >= 3, "{text}");
    assert!(queues.iter().all(|bytes| *bytes >= 32_768), "{queues:?}");

    // Public: neither an address nor the name of an interface.
    assert!(!text.contains("127.0.0"), "{text}");
    for interface in std::fs::read_dir("/sys/class/net").unwrap() {
        let name = interface.unwrap().file_name().into_string().unwrap();
        assert!(!text.split(['\t', '\n']).any(|field| field == name));
    }

    // The report reads every line of it and finds the socket by its port.
    let config = config(dir.path());
    let run = "20261006T010000Z";
    let record = RawLine {
        stream: "depth",
        receive_seq: 0,
        session_id: format!("{run}/depth/1"),
        event_time_ms: start,
        payload: format!(r#"{{"e":"depthUpdate","E":{start},"T":{start}}}"#),
    };
    let journal = [
        json!({"type": "run_start", "run_id": run, "at_ms": start - 1_000, "symbol": "BTCUSDT",
            "source": "binance-um", "streams": ["depth"]}),
        json!({"type": "connected", "run_id": run, "at_ms": start - 1_000, "stream": "depth",
            "session_id": format!("{run}/depth/1"), "local_port": port}),
        json!({"type": "run_end", "run_id": run, "at_ms": end, "exit_code": 0}),
    ];
    write_received(&config, &[(start + 100, record)], &journal);
    let mut report = Vec::new();
    lag::run(&config, start - 1_000, end, &[out], &mut report).unwrap();
    let report = String::from_utf8(report).unwrap();
    let row = |kind: &str| -> Vec<Vec<String>> {
        report
            .lines()
            .filter_map(|line| line.strip_prefix(kind))
            .map(|line| line.trim().split('\t').map(str::to_owned).collect())
            .collect()
    };
    let coverage = &row("COVERAGE\t")[0];
    assert_eq!(coverage[..2], ["1", "0"], "files, skipped lines: {report}");
    // Complete seconds with the socket, the unread bytes, and both targets
    // answering, over all minutes.
    let minutes = row("EVIDENCE\t");
    let sum = |column: usize| -> u64 {
        let values = minutes.iter().map(|row| row[column].parse::<u64>());
        values.map(Result::unwrap_or_default).sum()
    };
    assert!(sum(2) >= 3 && sum(3) == sum(2), "{report}");
    assert!(sum(4) >= 32_768 && sum(5) >= 1, "{report}");
    assert!(sum(21) >= 10 && sum(22) == 0, "near: {report}");
    assert!(sum(24) >= 10 && sum(25) == 0, "far: {report}");
    // The pings cross the loopback device, which stands for the uplink.
    assert!(sum(31) > 0 && sum(32) > 0, "uplink bytes: {report}");
}

/// `ss` leaves a zero counter out, and prints no counter at all when it
/// could not read them. Only the first is a zero.
#[test]
fn script_tells_a_zero_from_nothing() {
    let dir = TempDir::new("evidence-zero");
    let own = std::process::id();
    let bin = dir.path().join("bin");
    let line = |port: u16, info: &str| {
        format!("0 0 127.0.0.1:{port} 127.0.0.1:9 users:((\"x\",pid={own},fd=3)){info}\n")
    };
    let read = line(50_001, " cubic rtt:1.5/0.7 bytes_received:9 segs_in:4");
    let not_read = line(50_002, "");
    // It names rcv_ooopack, as an `ss` that knows the counter does.
    let ss = format!("# rcv_ooopack\ncat <<'END'\n{read}{not_read}END");
    stand_in(&bin, "ss", &ss);
    let out = dir.path().join("evidence.tsv");
    let text = one_tick(&bin, &out, "127.0.0.67", "127.0.0.68");
    assert!(
        text.contains("\tsock\t50001\t0\t0\t0\t9\t0\t1500\n"),
        "{text}"
    );
    assert!(text.contains("\tsock\t50002\t0\t-\t-\t-\t-\t-\n"), "{text}");
}

/// Loopback receives what it sends, so the two counts are told apart on
/// another interface of the host, where they are far from each other. A
/// host without one checks nothing here; the runners of CI have one.
#[test]
fn script_tells_sent_from_received() {
    let count = |interface: &Path, name: &str| -> u64 {
        let file = interface.join("statistics").join(name);
        let text = std::fs::read_to_string(file).unwrap_or_default();
        text.trim().parse().unwrap_or(0)
    };
    let counts = |interface: &Path| [count(interface, "rx_bytes"), count(interface, "tx_bytes")];
    let interfaces = std::fs::read_dir("/sys/class/net").unwrap();
    let Some(interface) = interfaces
        .map(|entry| entry.unwrap().path())
        .max_by_key(|path| counts(path)[0].abs_diff(counts(path)[1]))
    else {
        return;
    };
    let dir = TempDir::new("evidence-sent");
    let bin = dir.path().join("bin");
    let name = interface.file_name().unwrap().to_str().unwrap();
    stand_in(&bin, "ip", &format!("echo '127.0.0.69 dev {name} uid 0'"));
    let before = counts(&interface);
    let out = dir.path().join("evidence.tsv");
    let text = one_tick(&bin, &out, "127.0.0.69", "127.0.0.70");
    let after = counts(&interface);
    let [received, sent] = [0, 1].map(|i| before[i]..=after[i]);
    if received.contains(sent.start()) || sent.contains(received.start()) {
        // A pass in CI has to mean that the counts were compared.
        let ci = std::env::var_os("CI").is_some();
        assert!(!ci, "no interface tells the two counts apart");
        return;
    }
    let ticks: Vec<Vec<&str>> = text
        .lines()
        .map(|line| line.split('\t').collect())
        .filter(|fields: &Vec<&str>| fields.get(1) == Some(&"sys"))
        .collect();
    assert!(!ticks.is_empty(), "{text}");
    for tick in ticks {
        let bytes = [12, 13].map(|field| tick[field].parse::<u64>().unwrap());
        assert!(received.contains(&bytes[0]), "{bytes:?} {received:?}");
        assert!(sent.contains(&bytes[1]), "{bytes:?} {sent:?}");
    }
}

#[test]
fn script_refuses_bad_input() {
    let dir = TempDir::new("evidence-refused");
    let own = std::process::id();
    let refused = |mut command: Command, reason: &str| {
        // One that is not refused would watch this process and never end.
        let mut child = command.stderr(Stdio::piped()).spawn().unwrap();
        assert!(ends_within(&mut child, Duration::from_secs(20)), "{reason}");
        let output = child.wait_with_output().unwrap();
        assert_eq!(output.status.code(), Some(2), "{reason}: {output:?}");
        assert!(stderr(&output).contains(reason), "{}", stderr(&output));
    };
    let to = |name: &str| dir.path().join(name);
    let run = |pid: u32, out: &Path| command(pid, out, "127.0.0.1", "127.0.0.1");

    // An existing file is evidence of another run.
    let existing = to("existing.tsv");
    std::fs::write(&existing, "kept").unwrap();
    refused(run(own, &existing), "it exists");
    assert_eq!(std::fs::read_to_string(&existing).unwrap(), "kept");

    // A process that is gone, and one of another user.
    let mut gone = Command::new("true").spawn().unwrap();
    gone.wait().unwrap();
    let out = to("out.tsv");
    refused(run(gone.id(), &out), "no process");
    if std::fs::read_link("/proc/1/exe").is_err() {
        refused(run(1, &out), "belongs to another user");
    }

    // Every tool is needed, and `ss` must know the counter: what it leaves
    // out would read as zero.
    let path = std::env::var_os("PATH").unwrap();
    let find = |tool: &str| {
        let found = std::env::split_paths(&path).map(|dir| dir.join(tool));
        found.into_iter().find(|file| file.is_file()).unwrap()
    };
    let bash = find("bash");
    let with_tools = |name: &str, missing: &str| {
        let bin = to(name);
        std::fs::create_dir(&bin).unwrap();
        for tool in TOOLS.iter().filter(|tool| **tool != missing) {
            std::os::unix::fs::symlink(find(tool), bin.join(tool)).unwrap();
        }
        let mut command = Command::new(&bash);
        command.args(run(own, &out).get_args()).env("PATH", &bin);
        (command, bin)
    };
    for tool in TOOLS {
        let (command, _) = with_tools(&format!("without-{tool}"), tool);
        refused(command, &format!("missing tool: {tool}"));
    }
    let (old, bin) = with_tools("old-ss", "ss");
    std::fs::copy(find("true"), bin.join("ss")).unwrap();
    refused(old, "ss is too old");
    let mut unresolved = command(own, &out, "no-such-host.invalid", "127.0.0.1");
    unresolved.env("RES_OPTIONS", "attempts:1 timeout:1");
    refused(unresolved, "cannot resolve the near host");

    // Usage errors.
    for arguments in [
        &["--pid", "1x", "--out", "f"][..],
        &["--pid", "0", "--out", "f"],
        &["--pid", "1"],
        &["--out", "f"],
        &["--pid", "1", "--out"],
        &["--pid", "1", "--out", "f", "--near", "-f"],
        &["--every", "1"],
    ] {
        let mut command = Command::new("bash");
        command.arg(script()).args(arguments);
        refused(command, "usage:");
    }
    assert!(!out.exists(), "nothing was started");
}

#[test]
fn script_ends_with_the_process() {
    let dir = TempDir::new("evidence-end");
    let watch = |name: &str, near: &str, far: &str| {
        let process = Command::new("sleep").arg("300").spawn().unwrap();
        let out = dir.path().join(name);
        let mut child = command(process.id(), &out, near, far).spawn().unwrap();
        first_tick(&mut child, &out);
        assert!(processes_with(near) >= 1 && processes_with(far) >= 1);
        (process, child, out)
    };

    // The process ends. It is not reaped yet, so its entry stays.
    let (mut process, mut child, out) = watch("ended.tsv", "127.0.0.63", "127.0.0.64");
    process.kill().unwrap();
    assert!(ends_within(&mut child, END));
    assert_eq!(child.wait().unwrap().code(), Some(0));
    for address in ["127.0.0.63", "127.0.0.64"] {
        assert!(gone_within(address, END), "{address}");
    }
    process.wait().unwrap();
    let text = std::fs::read_to_string(&out).unwrap();
    assert!(text.ends_with("\tprobe\tfar\tend\n"), "{text}");

    // The script is killed: its pings end at the next reply they print.
    let (mut process, mut child, _) = watch("killed.tsv", "127.0.0.65", "127.0.0.66");
    child.kill().unwrap();
    child.wait().unwrap();
    for address in ["127.0.0.65", "127.0.0.66"] {
        assert!(gone_within(address, END), "{address}");
    }
    process.kill().unwrap();
    process.wait().unwrap();
}
