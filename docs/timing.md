# Timing telemetry

Only completed turn timing aggregates are persisted. Raw operation names and
event payloads are not stored.

CodexScope Phase 5 derives timing only from sanitized rollout event metadata. The installed Codex CLI version is `codex-cli 0.144.4`.

## Verified sources

The normalizer recognizes `task_started`/`task_complete` (and generic `turn_started`/`turn_completed`) as turn boundaries. In the locally inspected 0.144.4 rollout shape, `task_started.payload.started_at` and `task_complete.payload.completed_at`, `duration_ms`, and `time_to_first_token_ms` are present. It also recognizes item and operation boundaries including `model_started`/`model_completed`, `command_started`/`command_completed`, `tool_*`, `mcp_*`, `web_search_*`, `approval_*`, and `user_input_*`. Generic `item_started` and `item_completed` records are classified from their sanitized `item_type` or `tool` field.

When both boundaries are emitted with valid rollout timestamps, the duration is classified `Exact`. Records without a reliable matching boundary remain unavailable or unmatched. IDs are correlated per session and turn; synthesized IDs are used only when an explicit item ID is absent.

## Clock and overlap policy

External event timestamps are parsed as UTC wall-clock timestamps. Negative or malformed intervals are rejected. Live display elapsed values use a process-local monotonic clock and are refreshed conservatively; no busy timing loop is used. Monotonic anchors are never serialized and are invalidated on restart or discontinuity.

Command and tool totals expose raw category sums and bounded-ledger category unions. Overlapping operations are retained separately and must not be interpreted as session wall time. The ledger also provides overall busy union, overlap, unaccounted turn time, and timing completeness.

## Validation status

| Metric | Implementation | Validation |
| --- | --- | --- |
| Turn duration | Implemented | Replay validated |
| Model interval | Explicit boundaries | Replay validated |
| Command duration | Implemented | Replay validated; not naturally observed live |
| Tool duration | Implemented | Replay validated; not naturally observed live |
| MCP duration | Implemented | Replay validated; not naturally observed live |
| Web-search duration | Implemented | Replay validated; not naturally observed live |
| Approval wait | Implemented | Replay validated; not naturally observed live |
| User wait | Implemented | Replay validated; not naturally observed live |
| First model event | Boundary-dependent | Replay validated |
| Effective output throughput | Valid output/model interval required | Replay validated |
| True generation throughput | Unavailable | No verified streaming-token boundaries |

Replay validation exercises the production normalizer, reducer, accounting,
and rendering paths using sanitized deterministic events. It is not presented
as naturally observed live telemetry.

`codexscope timing --watch` attaches at the end of existing rollout files. It
observes records written after attachment and does not replay private historical
conversation records. For optional natural validation, start
`codexscope timing --watch` first, then launch `codex` separately and perform
work already planned. CodexScope does not generate model activity to validate
timing telemetry.

Cost estimates are separate from timing and token quality. They are hypothetical
API comparisons only and do not represent subscription billing.

## Privacy and throughput

Only sanitized IDs, operation categories, and short allowlisted names are retained. Prompts, responses, commands and arguments, tool payloads, search queries, MCP results, paths, and secrets are not stored.

Effective output throughput is calculated only when output tokens and a completed model interval are available, and is marked `Derived`. True generation throughput is currently unavailable because verified streaming token boundaries were not observed.

Effective output throughput is not necessarily the model's true generation speed. True generation throughput remains unavailable unless Codex exposes verified streaming token boundaries.

## Missing events

Duplicate starts are idempotent. Duplicate completions do not create new operations. Completion without a start increments an unmatched counter. Active operations are marked disconnected when a session ends. Timing histories are bounded by `timing.max_recent_turns` and `timing.max_recent_operations`.
## Phase 5.1 timing policy

Live elapsed values use a process-local monotonic clock. Persisted Codex event
timestamps remain UTC wall-clock values; monotonic anchors are never serialized.
Restart, resume, reconnect, truncation, and other discontinuities invalidate
active anchors. Windows suspend behavior follows the platform monotonic clock
and is therefore documented as an OS limitation rather than corrected by
wall-clock arithmetic.

Completed operations are recorded in a bounded interval ledger. Raw category
sums may overlap; category unions and the overall busy union do not double-count
nested intervals. Unaccounted turn time is not automatically model-processing
time. Timing completeness is only the observed busy union divided by total turn
duration, when both are valid.

`codexscope timing --replay <fixture>` replays sanitized JSONL through the real
normalizer and reducer. `--hold-seconds` supports low-overhead synthetic active
resource sampling. The replay path rejects content-bearing fixture keys and
does not create model usage.

Effective output throughput is reported only when a verified output interval and
output token count are both available. True generation throughput remains
unavailable without verified streaming token boundaries.
Timing aggregates may be retained in optional history; raw timing events and
operation payloads are never persisted.
