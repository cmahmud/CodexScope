# Architecture

The optional storage path consumes reducer snapshots through one bounded writer
and persists typed summaries transactionally; raw events are never persisted.

Completed-turn intents use a distinct `(session, turn)` queue key, while
ordinary session snapshots continue to coalesce.

`codexscope-core` owns normalized event and configuration types. `codexscope-codex` adapts safe local Codex CLI signals, including recent rollout JSONL files. `codexscope-cli` provides commands and presentation.

Phase 1 uses read-only filesystem access and bounded line parsing. The probe periodically checks cached session directories and tails each discovered file from its current end; it does not reread historical content.

Phase 2 adds a reducer-backed `SessionSnapshot` in core. Watch performs one broad initial discovery, then watches the non-archived `sessions/` tree recursively. Filesystem events are debounced for 500 ms. A 15-second fallback scans only the current and previous two date partitions; when the session directory is absent, fallback delay increases exponentially up to five minutes. Tracked archived files remain followed without continuously rescanning the archive.

Phase 3 keeps cumulative session usage, latest-turn usage, active context, capacity, compactions, growth, and forecasts as separate state. Context capacity is accepted from direct Codex metadata or explicit model overrides; active occupancy is accepted only from explicit active-context fields. The reducer owns invariants and forecast invalidation; rendering only presents the resulting quality-tagged state.

Phase 8.2C adds runtime-only native process discovery to the CLI watch loop. On Windows it enumerates process image names with Toolhelp32 and obtains start times through the existing limited-information process abstraction. It never reads command lines or environment variables. Process evidence produces `CODEX_DETECTED`; rollout attachment and normalized post-attachment events produce `ATTACHED` and `CAPTURING`. Associations remain ambiguous unless a trustworthy signal or a single safe candidate exists.
# Architecture

CodexScope keeps account limits separate from session state. The Codex adapter owns a bounded, read-only App Server client over stdio. The CLI starts one shared account monitor, performs the initialize/account snapshot handshake, merges sparse rate-limit notifications, and sends immutable snapshots to watch or limits renderers.

The account monitor uses a five-minute full refresh interval, notification-driven updates, and exponential reconnect backoff from 500 ms to 60 seconds. It does not create threads or turns. Session rollout monitoring remains independent and incremental.

The monitor owns the App Server child and its bounded stdout/stderr readers. It closes stdin for shutdown, waits for EOF-driven termination, and uses forced termination only after a bounded timeout. Account snapshots are replaced after each new connection; sparse notifications are accepted only on the current connection generation.

Phase 4.3 adds `codexscope-test-server`, a workspace-only newline-delimited JSON-RPC fake executable. It has no network or authentication access and provides deterministic account, protocol-failure, EOF, ignore-EOF, and stderr scenarios for subprocess validation. Production discovery continues to use the installed Codex executable.

The monitor now receives an `AppServerLaunchConfig` at construction. Production creates it from discovered Codex with `app-server --stdio`; test code can provide a structured executable, arguments, environment, and timing values without a public CLI override. The fake executable is never selected by normal production configuration.
## Phase 5 timing

Timing reduction is part of the privacy-safe core session reducer. It correlates sanitized turn and item IDs, maintains bounded active-operation and completed-timing state, and keeps rendering independent from timing calculation. The CLI uses the same reducer for `watch` and `timing`.
Timing uses a process-local monotonic anchor layer over the normalized event
reducer. The bounded interval ledger owns overlap and union accounting; replay
feeds the same normalizer and reducer used by live rollout monitoring.

Pricing is a pure core calculation over sanitized token metrics. It has no
network or billing dependency and does not add persistent history.
The optional `codexscope-storage` crate owns local SQLite history. It receives
normalized session snapshots through a bounded, coalescing writer and never
parses rollout content or renders UI. History is disabled by default.

## Phase 8.1 live selection

The CLI keeps discovery and reduction multi-session, but the human watch view
selects one session by default. Selection prioritizes active turns or
operations, recent observed events, discovering state, connected recency, and
then overall recency. The selected session is held while it remains active or
within the documented 30-second disconnect grace period; a clearly active
alternative can take over. `--all-sessions` restores the multi-session view and
`--active-only` removes disconnected/completed entries.

## Phase 8.2B live TUI bridge

The live TUI consumes the existing `watch --json` sanitized snapshot boundary.
This keeps one production path for rollout discovery, EOF attachment, event
normalization, reduction, timing, pricing, limits, and optional history. A
bounded receiver coalesces replaceable UI snapshots; pause freezes only the
visible view while the monitor continues. The TUI never receives raw JSONL
records or private content.

## Pre-session aggregation

The pre_session module is a focused source-to-view aggregation layer. The
renderer receives prepared summaries rather than querying SQLite or computing
streaks. It uses saturating arithmetic, stable duplicate turn keys, local
calendar boundaries, and an explicit quality/source state. The CODEX_DETECTED
screen is the only screen routed through these panels; active-session
rendering continues to use the existing view model.

RuntimeMetricsSource consumes only reducer-produced SessionSnapshot values and
keeps bounded sanitized session/task records. CombinedMetricsSource merges it
with the existing SQLite source by stable identities. Current-run streaks are
intentionally reported as This run only; persistent streaks remain available
only from SQLite history. Completed-task, session-completion, and
CODEX_DETECTED transitions rebuild the prepared pre-session view immediately;
otherwise the 30-second fallback remains in force.
