# Codex compatibility

Persistence is fed by the same normalizer and reducer used by watch; sanitized
replay coverage exercises that production path.

Phase 2 was inspected against the locally installed `codex-cli 0.144.4`. The observed home layout includes `sessions/YYYY/MM/DD/*.jsonl`, `archived_sessions/`, `session_index.jsonl`, and `version.json`. Rollout record schemas are treated defensively and unrecognized records become warnings. App-server availability is probed with the local CLI's `app-server --help` surface; no app-server protocol is consumed yet.

The adapter accepts token fields when emitted under `usage` or `tokens`. Values are displayed as source-emitted values and marked `Exact`, but cumulative versus turn-local semantics remain `Unknown` unless the record explicitly includes a boolean `cumulative` marker. CodexScope does not sum unknown-scope values.

Structural inspection of sampled `codex-cli 0.144.4` rollout records found `payload.info.last_token_usage`, `payload.info.total_token_usage`, `payload.info.model_context_window`, `payload.model_context_window`, `payload.model`, `payload.effort`, `token_count`, and `turn_context`. No explicit active-context-used field or compaction event was found in the sampled records. Therefore active context and direct compaction telemetry remain unavailable for those records.
# Codex compatibility

The locally verified Codex CLI is `codex-cli 0.144.4`. Phase 4 uses the supported local App Server stdio transport and these read-only methods:

- `initialize` with `experimentalApi: false`;
- `account/read` with `refreshToken: false`;
- `account/rateLimits/read`;
- `account/rateLimits/updated` notifications.

The observed protocol exposes primary and secondary windows, `usedPercent`, `windowDurationMins`, `resetsAt`, plan metadata, credits, reached-limit type, individual-limit metadata, and reset-credit summary metadata. Availability depends on account mode and App Server policy. CodexScope does not inspect authentication files or force login.

The `account/read` response uses a nested `account.type` discriminator. For Codex CLI 0.144.4, `account.type: "chatgpt"` is the authenticated ChatGPT state. `requiresOpenaiAuth` is not used as a signed-out test; it is a separate capability/authentication requirement and may be true for an otherwise valid ChatGPT account.
## Timing compatibility

For `codex-cli 0.144.4`, the adapter recognizes `task_started`/`task_complete`, generic turn/item boundaries, and conservative operation categories from sanitized metadata. `duration_ms` and `time_to_first_token_ms` are preserved as exact structural timing fields. Verified streaming token boundaries were not observed, so true generation throughput is unavailable.
Timing categories are replay validated against sanitized structural events. Live
attachment begins at EOF by design, so historical timing is not silently
replayed. Natural command, MCP, approval, and user-wait observations depend on
the events emitted by the particular Codex session.

Cost estimation is verified for the published `gpt-5.6-luna` API entry.
Undocumented Codex model names remain unavailable unless an exact user override
is configured.
Local history stores normalized summaries from the CLI adapter only. It does
not read or modify Codex-owned databases or authentication state.
