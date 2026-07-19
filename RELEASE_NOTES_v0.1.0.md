# CodexScope v0.1.0 — Initial Public Preview

CodexScope is a local-first observability TUI for OpenAI Codex.

## Highlights

- Detects active Codex processes and sessions
- Displays exact turn and session token usage
- Separates input, cached, uncached, output, and reasoning tokens
- Tracks throughput from authoritative turn-token changes
- Displays independent snapshot and token freshness
- Adds latency measurements for ingestion, rendering, startup, first output, and completion propagation
- Estimates completion time, final token usage, and API-equivalent cost when sufficient data exists
- Displays context and compaction information when available
- Preserves completed-turn summaries before returning to Idle
- Provides local usage history and sanitized runtime diagnostics
- Labels values as Exact, Derived, Estimated, or Unavailable

## Known limitations

- Codex may publish token-usage events intermittently.
- Fresh snapshots do not always contain fresh token counters.
- Throughput remains unavailable until comparable authoritative observations exist.
- Poll latency may be unavailable when request boundaries are not exposed.
- Context and cost metrics depend on source and pricing availability.
- Forecasts are early estimates, not guarantees.
