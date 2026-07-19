# Changelog

## Unreleased

- Added the pre-session CODEX_DETECTED dashboard with responsive bordered
  usage, records, environment, readiness, quota, and recent-session panels.
  It reuses the existing opt-in sanitized history database and does not enable
history automatically.

- Added bounded current-run metrics for the pre-session dashboard, with
  persistent/runtime source labels, stable task deduplication, and deterministic
  preview modes.

- Phase 8.2C adds bounded native Windows Codex CLI process detection and the
  pre-rollout `CODEX_DETECTED` capture state. Process metadata is runtime-only.

- Added the isolated Phase 8.2A Ratatui/Crossterm `tui-preview` visual
  prototype with responsive layouts, synthetic states, and `--dump-text`.

- Added the Phase 8.2B live TUI bridge, bounded snapshot ingestion, pause and
  redraw controls, synthetic live transitions, and `capture-status`.

- Phase 8.1 focuses live `watch` on one stable, relevant session by default;
  adds `--all-sessions`, `--active-only`, and prefix-aware `--session`
  selection; suppresses unavailable sections; and avoids duplicate redirected
  snapshots.

- Added idempotent completed-turn and observed-compaction persistence, optional
account-scoped rate-limit snapshots, page-aware pruning, and writer diagnostics.

- Phase 7.2 adds durable all-turn replay persistence, interval-based automatic
  pruning, migration/retention/pressure tests, and a batched-write sampler.

- Added Phase 1 workspace, `doctor`, `probe`, and versioned configuration.
- Added Phase 2 lightweight multi-session `watch` with reducer-backed snapshots, JSONL output, filesystem notifications, and fallback discovery.
- Added Phase 3 context, compaction, growth, and conservative forecast models with explicit metric separation.
- Added Phase 4 read-only App Server account rate-limit monitoring, sparse-update merging, freshness states, reset metadata, and `limits` output.
- Hardened Phase 4.1 account lifecycle handling with bounded protocol/stderr I/O, explicit lifecycle diagnostics, EOF-first child cleanup, and disabled-mode isolation.
- Added Phase 4.3 deterministic fake App Server executable, launch configuration type, logical stderr coverage, lifecycle tests, and reproducible resource sampling.
- Added Phase 4.4 structured launch injection at monitor construction and classified child-process resource samples.
- Added Phase 5 timing models for turns, model intervals, commands, tools, MCP calls, web searches, approval waits, sanitized operation names, and conservative effective output throughput.
### Phase 5.1

- Added process-local monotonic timing anchors, bounded interval-ledger overlap
  accounting, sanitized deterministic timing replay, and synthetic active timing
  resource sampling.
### Phase 6

- Added versioned fixed-point API-equivalent cost estimates, cached-input
  handling, unknown-model suppression, user overrides, cost JSON output, and
  sanitized pricing replay.
## Unreleased

- Added opt-in, local SQLite history for privacy-safe session summaries,
  migrations, retention, doctor, export, scrub, and clear commands.
- History defaults to disabled and never modifies Codex-owned files.
