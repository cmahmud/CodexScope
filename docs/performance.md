# Performance

History writes use a bounded queue, coalescing, and transactional batches.
Completed summaries are retained under pressure; redundant snapshots may be
dropped. Automatic pruning never runs `VACUUM`.

`HistoryBatchedWrite` uses a temporary database and bounded sanitized replay;
resource fields that cannot be sampled safely are reported as unavailable.

The probe sleeps for two seconds between discovery passes, tails only appended bytes, skips symlinks, bounds individual lines at 1 MiB, and avoids output when no new event exists. Watch uses recursive filesystem notifications for `sessions/`, debounces events for 500 ms, and falls back to a 15-second scan of only three recent date partitions. Missing session directories use exponential fallback backoff up to five minutes. Rendering is change-aware and screen clearing is disabled when stdout is not a terminal.

No universal CPU or memory guarantee is claimed. Local smoke tests showed no watch output while idle and no disk writes; resource measurement remains a future diagnostic improvement.

Context history is bounded to 32 samples and compaction history to 16 events by default. Forecast computation uses a small in-memory window and no statistics dependency.
# Performance

Rate-limit monitoring uses one shared App Server process, bounded update channels, sparse notifications, and a conservative five-minute snapshot refresh. Terminal output changes only when a snapshot changes (or the configured relative-time display requires it). Offline reconnect uses exponential backoff from 500 ms to 60 seconds. Watch performs no persistence.

App Server protocol input is capped at 256 KiB per JSON-RPC line. Stderr is consumed asynchronously with a 16 KiB retained-byte bound. Disabled mode does not construct the monitor. Diagnostics expose process, reconnect, refresh, read, redraw, and bounded-I/O counters without payload data.

For reproducible local measurements, run `powershell -ExecutionPolicy Bypass -File scripts/measure-resources.ps1 -Mode connected`, and repeat with `-Mode disabled` and `-Mode offline`. The script restores the prior limits setting and reports unavailable process values rather than fabricating them when the process exits before sampling.

The preferred parameter names are `-Scenario Connected`, `-Scenario Disabled`, and `-Scenario Offline`; `-Mode` remains an alias.

The sampler reports direct children and classifies names matching the Codex executable family, the fake test server, and other wrappers. Process metadata may be unavailable or wrapper-dependent on Windows, so classifications are local observations.

Local Phase 3 idle observations were approximately 0.02 CPU seconds over three seconds, 10.1 MiB working set, and 2.5 MiB private memory. Phase 4 should be measured separately for disabled, connected, and offline App Server conditions; these are local observations rather than guarantees.
Timing collection is event-driven and bounded. Active elapsed display refresh defaults to five seconds; it does not run a continuous timing loop or write timing state to disk.

Codex process discovery runs immediately at TUI startup and approximately every two seconds thereafter, bounded to 1–30 seconds. It uses native Windows inspection, no shell command, no daemon, and no permanent background process. Unchanged process sets do not cause a redraw.
Phase 5.1 adds `SyntheticActive` to `scripts/measure-resources.ps1`. It replays
sanitized timing events and holds an operation with an async sleep, allowing an
active-operation sample without a model turn, network access, or a real command.
The script reports child classifications and restores configuration in `finally`.
Timing validation does not create model activity or execute a real command.

## Pre-session runtime metrics

The pre-session dashboard updates its bounded in-memory source only when a
sanitized reducer snapshot changes, refreshes persistent history on meaningful
transitions, and uses a 30-second fallback while waiting for telemetry. Runtime
memory is capped at 1,000 sessions and 10,000 tasks with deterministic
oldest-first eviction.

For release validation, if the normal release executable is locked, do not
terminate arbitrary processes. Report only sanitized CodexScope-process IDs,
build with an isolated target directory, and ask the user to close CodexScope
before rebuilding the normal release target.
Synthetic active sampling uses an asynchronous hold over sanitized replay
events, so it exercises active-state overhead without a busy loop.

Pricing uses a small built-in table and integer arithmetic. No network refresh,
additional process, or continuous recalculation is used.
History writes are disabled by default. When enabled, writes are coalesced by
session and committed in bounded batches, so incoming event processing does not
perform a SQLite transaction per event.

Human watch rendering selects one session by default and suppresses identical
redirected snapshots. Interactive terminals redraw in place only when visible
content changes; `--no-clear` preserves append-only output. This reduces
scrollback growth while leaving `--all-sessions` available for an explicit
multi-session view.

The live TUI uses a bounded snapshot channel and a 100 ms minimum event poll;
replaceable monitor updates are latest-state data, not an unbounded rendered
frame queue. Pause stops visible updates without stopping monitoring.
## Pre-session runtime metrics

The pre-session dashboard does not aggregate every render frame. It updates the
bounded in-memory source when a sanitized reducer snapshot changes, refreshes
the persistent source on meaningful transitions, and uses a 30-second fallback
while waiting for telemetry. Runtime memory is capped at 1,000 sessions and
10,000 tasks with deterministic oldest-first eviction.

For release validation, if the normal release executable is locked, do not
terminate arbitrary processes. Report only the count or sanitized
CodexScope-process IDs, build with an isolated target directory, and ask the
user to close CodexScope before rebuilding the normal release target.
