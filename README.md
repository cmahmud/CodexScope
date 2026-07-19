# CodexScope

> Local-first observability for OpenAI Codex sessions.

CodexScope is a privacy-focused terminal dashboard that monitors active Codex sessions and presents token usage, throughput, latency, lifecycle, freshness, context, API-equivalent cost, forecasts, and local usage history without storing prompts, responses, source code, terminal output, commands, tool payloads, or credentials.

## Why CodexScope?

Long-running Codex sessions can be difficult to inspect. CodexScope makes session behavior observable while keeping the contents of your work private.

It helps answer questions such as:

- How many tokens has the current turn used?
- How much input was cached?
- Is the selected session still receiving fresh data?
- Is token throughput currently measurable?
- How long has the current turn been running?
- What would the same usage cost at API-equivalent pricing?
- Is context usage approaching its available capacity?
- Is the bridge healthy, stale, or disconnected?

## Current features

- Active Codex process detection
- Automatic session discovery and attachment
- Shared Idle, Starting, Active, Completed, Stale, and Disconnected lifecycle handling
- Exact current-turn and cumulative session token counters
- Input, cached input, uncached input, output, and reasoning breakdowns
- Turn-scoped token throughput with instant, short, stable, and full-turn windows
- Snapshot, event, token-update, ingestion, rendering, startup, first-output, and completion latency metrics
- Completion-time, final-token, and API-equivalent cost forecasts when sufficient data exists
- Context capacity, utilization, remaining capacity, risk, and compaction information when available
- Weekly Codex usage and reset information
- Local daily, weekly, and all-time usage history
- Completed-turn retention and Last Turn summaries
- Fresh, Aging, Stale, and Disconnected data classifications
- Responsive terminal layouts and sanitized runtime diagnostics
- Bounded in-memory sampling and privacy-safe local metrics storage

## Metric classifications

- **Exact** — reported directly by Codex or calculated from exact counters
- **Derived** — calculated from exact observations, such as uncached input or throughput
- **Estimated** — projected from historical observations and current progress
- **Unavailable** — insufficient authoritative source data exists

CodexScope does not fabricate a value when an authoritative metric is unavailable.

## Privacy

CodexScope does not intentionally collect or store prompts, model responses, source code, terminal output, commands or arguments, tool inputs or outputs, rollout contents, credentials, or API keys.

Diagnostics contain sanitized counters, timestamps, statuses, freshness information, model identifiers, and unavailable reasons.

## Important limitation

Codex does not necessarily publish token usage continuously. Session snapshots may be emitted frequently while authoritative turn-token counters remain unchanged for several seconds. CodexScope only calculates throughput from real comparable token changes and displays throughput as unavailable when the source does not provide sufficient observations.

## Technology

- Rust
- Ratatui
- Crossterm
- Serde
- Local metrics and history storage
- Codex session and App Server integrations

## Build

```bash
cargo build --release
```

## Run

```cmd
codexscope-cli.exe tui
```

During development:

```cmd
cargo run -p codexscope-cli -- tui
```

## Controls

- `p` — pause
- `e` — exact or compact numbers
- `f` — forecast details
- `$` — cost details
- `c` — context details
- `?` — help
- `q` — quit

## Status

CodexScope is currently an early public preview. Core monitoring, lifecycle handling, turn/session token separation, freshness detection, latency instrumentation, completed-turn retention, and privacy-safe diagnostics are functional. Some values depend on information that Codex may expose only intermittently.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## Security

See [SECURITY.md](SECURITY.md).

## License

Licensed under the [MIT License](LICENSE).
