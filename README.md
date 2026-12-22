# MIE — BTC Market Intelligence Engine

A deterministic market-intelligence and research system for the BTCUSDT
perpetual. It maps the market first, measures how the market behaves in each
measurable context, and only then discovers, validates and selects
strategies.

MIE is not a "super strategy". It is a measurable research machine that
finds out which combinations of market state, regime, location and trigger
carry repeatable edge — and it may legitimately answer
**NO SUITABLE STRATEGY**.

> **Status:** pre-1.0, latest release
> [v0.1.0](https://github.com/Replikanti/mie/releases/tag/v0.1.0). The design is
> complete in [`docs/design/`](docs/design/), [`CHANGELOG.md`](CHANGELOG.md) lists
> what each release ships, and the remaining work is tracked in
> [issues](https://github.com/Replikanti/mie/issues).

## Principles

**Market State → Regime → Conditional Behavior → Bias → Location → Trigger →
Execution → Outcome → Research Feedback**

- Deterministic data, replay and validation are authoritative. LLMs and agents
  are research operators, never the source of numerical truth (ADR-011,
  ADR-020).
- A bias does not authorize execution; only a trigger at a defined location
  can, through validation (ADR-012). Aggression is not direction (ADR-023).
- No feature is accepted because it sounds plausible: its contribution is
  measured (ADR-013), and important hypotheses face refutation (ADR-014).
- The first egress is informational (Telegram). Autonomous execution is
  outside the MVP (ADR-010).

## Architecture

Hexagonal — ports and adapters (ADR-018). The domain core knows nothing about
Binance, Parquet, DuckDB, Telegram or LLM providers, and live ingestion and
historical replay drive the same domain code (ADR-019). The crate graph
enforces the boundary (ADR-025):

```text
                 mie-cli             (composition root: `mie` binary)
                /       \
   mie-adapter-*         mie-app     (use-case services)
   (binance,    \       /
    parquet)     mie-ports           (inbound + outbound port traits)
                     |
                 mie-domain          (pure, deterministic core)
```

| Crate | Role |
|---|---|
| [`mie-domain`](crates/mie-domain) | Market observations, Market State, regime, location, trigger and strategy vocabulary. No dependencies, no I/O, no clock. |
| [`mie-ports`](crates/mie-ports) | Use-case (inbound) and infrastructure (outbound) contracts owned by the core. |
| [`mie-app`](crates/mie-app) | Use-case services that drive the domain through ports. |
| [`mie-adapter-parquet`](crates/mie-adapter-parquet) | Immutable raw store: verbatim messages in sealed Parquet files with manifests and dataset versions (ADR-030); the conditional outcome dataset: context records, their forward labels and their order-flow evaluations as content-hashed Parquet tables (ADR-057, format 2 of ADR-058). |
| [`mie-adapter-binance`](crates/mie-adapter-binance) | Binance USDⓈ-M live capture: raw-first persistence, shared normalization, feed gaps, canonical merge (ADR-032); order-book sync from depth diffs and REST snapshots with audited checkpoints (ADR-038, ADR-049); public-archive backfill: checksum-verified, exactly-once import (ADR-034); replay of both from the raw store (ADR-039), and the history chain over both (ADR-052). |
| [`mie-adapter-fs`](crates/mie-adapter-fs) | Research result store: append-only, read-only result files with SHA-256 trailers, keyed by experiment, pipeline and, for state-reading pipelines, engine (ADR-040, ADR-052). |
| [`mie-adapter-duckdb`](crates/mie-adapter-duckdb) | Research views over one conditional outcome dataset in a pinned, bundled DuckDB without extension downloads: the tables, `labeled` and `outcome_summary(n_min)` (ADR-004, ADR-057), plus a study's own committed queries over them (ADR-058). |
| `mie-adapter-*` *(planned)* | Telegram, LLM operators, backtest engine. |
| [`mie-cli`](crates/mie-cli) | Composition root, the `mie` binary: wires adapters to ports. Today `ingest`, `capture-report`, `capture-lag`, `archive-import` / `archive-verify` / `archive-kline-check`, `replay`, `equivalence`, `experiment validate` / `experiment run`, `conditional build` / `conditional verify` / `conditional query` / `conditional views` and the alert dry-run `alerts replay` / `alerts report` (ADR-059); Telegram delivery follows. |

First milestone data path (brief §19):

```text
Binance → Rust ingestion → immutable raw Parquet → deterministic Market State
(ATR / OI / CVD / volume profile / structure) → Regime → conditional outcome
dataset → DuckDB replay/research → Strategy Research Lab → Telegram
```

## Documents

| Document | Content |
|---|---|
| [Research & Architecture Brief](docs/design/BTC_Market_Intelligence_Engine_Research_Brief.md) | Vision, principles, architecture, first milestone, deferred scope |
| [ADR-001 … ADR-024](docs/design/BTC_MIE_ADRs.md) | Accepted baseline decisions |
| [Data Plane](docs/design/BTC_MIE_Data_Plane.md) | Ingestion, raw storage, replay, order-flow data contract |
| [Market State & Regime](docs/design/BTC_MIE_Market_State_and_Regime.md) | Features, order-flow state, ATR regime, location and auction state |
| [Conditional Market Behavior](docs/design/BTC_MIE_Conditional_Behavior.md) | Outcome measurement by context, counter-hypotheses |
| [Strategy Research Lab](docs/design/BTC_MIE_Strategy_Research_Lab.md) | Research loop, experiment definition, anti-overfitting |
| [Strategy Registry & Suitability](docs/design/BTC_MIE_Strategy_Registry_and_Suitability.md) | Lifecycle, runtime suitability, edge decay |
| [ADR-025 onwards](docs/adr/) | Decisions made during implementation |
| [Research studies](docs/research/) | Committed study queries and their reports, each pre-registered by an ADR |
| [Direction](docs/direction.md) | What the first measured answer decides: three directions and their pre-registered criteria |
| [Releasing](docs/release.md) | Versioning, changelog, tag-triggered GitHub Releases |

## Development

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
tools/check-architecture.sh   # crate graph + core purity (ADR-025)
cargo deny check              # licenses, advisories, sources
```

Live capture (public market data, no credentials) into the raw store,
until SIGINT/SIGTERM, and the check of a capture window:

```sh
cargo run --release -p mie-cli -- ingest --config crates/mie-cli/ingest.example.toml
cargo run --release -p mie-cli -- capture-report \
    --config crates/mie-cli/ingest.example.toml --from <epoch ms> --to <epoch ms>
```

`mie capture-lag`, with the same options, prints the receive lag of the
window per minute and stream and lists its delivery stalls (#236). To learn
where a stall came from (host, network or exchange, ADR-069), run
`tools/capture-evidence.sh --pid <pid of mie ingest> --out <new file>`
beside the capture and pass the file with `--evidence`.

With a `[history]` section (ADR-052), a run that starts at or after the
cutover warm-starts its engine from the history chain through its
predecessor while the capture already runs: the records that arrive during
the warm-up are queued and recomputed with the chain's seeds at the
handoff. The journal's `warm_start` record holds the prefix's provenance
and the seeds, or why the run started cold (no `[history]`, a start before
the cutover, a failed warm-up, or `[history] max_run_records` missing or
exceeded by the largest run or by the records queued during the warm-up,
the memory guard). `mie equivalence` compares a warm run against the
history chain through its predecessor (below).

Historical backfill from the Binance public data archive (source
`binance-archive`, see [data availability](docs/data-availability.md)):
probe, import (re-runs skip imported files, an interrupted file resumes),
verify, and cross-check bars against the archive klines:

```sh
cargo run --release -p mie-cli -- archive-import \
    --config crates/mie-cli/archive.example.toml --from 2025-10-01 --to 2026-09-30 --dry-run
cargo run --release -p mie-cli -- archive-import \
    --config crates/mie-cli/archive.example.toml --from 2025-10-01 --to 2026-09-30
cargo run --release -p mie-cli -- archive-verify \
    --config crates/mie-cli/archive.example.toml --from 2025-10-01 --to 2026-09-30
cargo run --release -p mie-cli -- archive-kline-check \
    --config crates/mie-cli/archive.example.toml --from 2026-09-29 --to 2026-09-29 \
    --trade-source trades
```

Replay a window of the raw store through the core (ADR-039): live capture
runs are recomputed from the journal, the archive is merged canonically.
The report carries the dataset version and the event-stream hash; the same
window prints the same bytes:

```sh
cargo run --release -p mie-cli -- replay \
    --config crates/mie-cli/ingest.example.toml --from <epoch ms> --to <epoch ms>
cargo run --release -p mie-cli -- replay --source archive \
    --config crates/mie-cli/archive.example.toml --from 2025-10-01 --to 2026-09-30
```

`--source history` replays the history chain of an ingest configuration with
a `[history]` section (ADR-052): the archive from the origin up to the
cutover, then the capture runs from it, always from the origin:

```sh
cargo run --release -p mie-cli -- replay --source history \
    --config <ingest config with [history]> --from 2025-10-01 --to <YYYY-MM-DD>
```

Check live/replay equivalence (ADR-041): every capture run started in the
window is recomputed alone into a fresh engine, and its state checkpoints
(event-stream hash and Market State hash) are compared with the ones
`mie ingest` journaled; the first divergence is reported. A warm-started
run (ADR-052 D9) is compared on one pass over the history chain of the
configuration's `[history]`: the chain through its predecessor must
reproduce the prefix and handoff its `warm_start` journaled (else
`DIVERGED (warm prefix)`, with the journaled and the current prefix dataset
version printed), and the run's own events then continue in the same
engine. A run journaled under another history chain is `NOT COMPARABLE`:

```sh
cargo run --release -p mie-cli -- equivalence \
    --config crates/mie-cli/ingest.example.toml --from <epoch ms> --to <epoch ms>
```

Validate an experiment spec, then run it over a replay of its sample and
record the result (ADR-040). The experiment id is the fingerprint of the
canonical spec; results are append-only, and a re-run on the same data
version prints `reproduced` instead of `recorded`:

```sh
cargo run --release -p mie-cli -- experiment validate crates/mie-cli/experiment.example.spec
cargo run --release -p mie-cli -- experiment run crates/mie-cli/experiment.example.spec \
    --source archive --config crates/mie-cli/archive.example.toml --results data/results
```

`--source history` runs `research.replay_summary@2` on the history chain
(ADR-052 D10): the chain from the origin up to the sample's start drives the
engine first, and the result adds the prefix's provenance and the state
hashes at the sample's start and end. Its key ends in the engine's
feature-set version and state-hash encoding, so a build with another engine
records next to the old result:

```sh
cargo run --release -p mie-cli -- experiment run <spec> \
    --source history --config <ingest config with [history]> --results data/results
```

`--pipeline backtest` runs `research.backtest@1` on the same chain instead
(ADR-060 D13, proposed): the spec's rules are resolved under rule registry
v1, its hypothesis is simulated on the recorded trades (a simulation only,
no order is placed), and the result holds the provenance lines of `@2`, the
counts, one `trade` line per taken decision and the metrics. A spec that
does not resolve, or `funding.recorded@1` on a sample the chain delivers no
settlements for (no `fundingRate` in its archive, or a sample ending after
the cutover), fails before anything is opened. `experiment validate`
prints the resolution as a second stage, `backtest: resolves under rule
registry v1` or one `backtest: <error>` line per error, and keeps its exit
code the parse verdict:

```sh
cargo run --release -p mie-cli -- experiment run <spec> --pipeline backtest \
    --source history --config <ingest config with [history]> --results data/results
```

Dry-run the informational alerts of a window (ADR-059, proposed): the
replay goes through the decision path live ingestion will use, and the
messages a chat would get are written to a JSON Lines log instead — header
with provenance, one line per message with its rendered text, and a summary
with messages per UTC day. `--replay-from` warms the engine up first (the
regime needs about nine days). Nothing is sent anywhere; the same inputs
give the same bytes. `alerts report` prints the market report as of `--to`:

```sh
cargo run --release -p mie-cli -- alerts replay --source archive \
    --config crates/mie-cli/archive.example.toml --from 2026-09-29 --to 2026-09-29 \
    --replay-from 2026-09-19 --out data/alerts-2026-09-29.jsonl
cargo run --release -p mie-cli -- alerts report --source archive \
    --config crates/mie-cli/archive.example.toml --from 2026-09-19 --to 2026-09-29
```

## Out of scope for now

Multi-asset scale, ClickHouse, autonomous execution, a single fixed strategy,
premature parameter optimization, LLM-driven numerical truth, unvalidated
discretionary concepts, and strategy selection on backtest performance alone
(brief §20).

## License

[MIT](LICENSE)
