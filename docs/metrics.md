# Metrics

Completed-turn persistence retains timing, tokens, throughput, cost, completion
status, and metric-quality metadata only.

Phase 1 emits event metadata and token fields when present. Directly emitted token fields are `Exact`; timestamps and event classification from rollout records are normalized from the source. Context occupancy, rate limits, compaction forecasts, costs, and throughput are currently `Unavailable`, not estimates.

Phase 2 adds exact event-derived model, reasoning-effort, status, latest-activity, and directly emitted token fields. Session duration is derived from observed timestamps and local wall-clock time. Compaction count is exact only for directly observed compaction completion events. Token fields are never summed unless the source explicitly marks them cumulative; otherwise their semantics are shown as unknown.

> Cumulative tokens processed during a session are not the same as tokens currently occupying the active model context.

Phase 3 provides active context, capacity, remaining tokens, and utilization only when an explicit active-context source exists. Direct `model_context_window` capacity is `Exact`; user model-capacity overrides are `Derived`. Remaining context and utilization are `Derived`. Growth means and medians are `Derived`. Compaction events are `Exact` when directly observed; reclaimed tokens are `Derived`. Forecasts are `Estimated` and intentionally suppressed when evidence is insufficient or inconsistent.
# Metrics

Session cumulative token usage, latest-turn usage, active context, and account rate limits are separate scopes.

> Cumulative tokens processed during a session are not the same as tokens currently occupying the active model context.

Phase 4 rate-limit fields directly emitted by App Server—used percentage, window duration, reset timestamp, plan type, reached-limit type, credits, and reset-credit count—are `Exact`. Remaining percentage and time until reset are `Derived`. Freshness is a state (`Live`, `Fresh`, `Stale`, `Expired`, or `Unavailable`). Active account limits are not copied into each session snapshot.

Active context remains unavailable on the verified local Codex rollout source because no verified occupancy field was observed. `model_context_window` is capacity only.
## Timing metrics

Turn and operation durations are `Exact` when Codex emits verified start and completion timestamps. Derived live elapsed values and effective output throughput are marked `Derived`. Model-active time, approval waits, MCP calls, and web searches remain unavailable when their boundaries are absent.
Phase 5 timing validation is classified separately from metric quality: turn,
model, command, tool, MCP, web-search, approval, user-wait, first-model-event,
and effective-throughput metrics are replay validated using sanitized fixtures.
Categories not naturally encountered during attachment are documented as not
naturally observed live, not treated as failures. True generation throughput is
unavailable without verified streaming-token boundaries.

API-equivalent cost is always `Derived`; unknown pricing, unknown token scope,
invalid cached-input relationships, and mixed-model cumulative history remain
explicitly unavailable.
When enabled explicitly, history persists aggregate telemetry with its existing
metric-quality classifications. Persistent records are not raw event history.
