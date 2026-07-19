# Privacy

History remains disabled by default. Enabling history stores only normalized
telemetry metadata and never stores prompts, responses, source code, command
output, tool payloads, or authentication data. Optional rate limits are safe
account-level metadata and are not copied into every session.

Sanitized replay validation uses allowlisted telemetry fields and stores no raw
fixture records.

CodexScope is local-only. It does not send telemetry to a service and does not modify Codex files. Normalized records retain only allowlisted metadata. Content fields such as prompts, responses, source code, command output, credentials, and secrets are excluded. Paths are redacted in human-readable diagnostics and are not stored in the initial event stream.

Watch snapshots contain only sanitized IDs, optional display names, event-derived model/effort/token metadata, statuses, timestamps, and quality labels. Watch never writes telemetry or raw rollout records.

Process detection stores no process history. Runtime memory contains only PID, start time, executable basename, bounded timestamps, and an optional sanitized session association. Matching uses executable image names such as `codex.exe`, not window titles, arguments, prompts, environment variables, authentication, or account identity. A detected process does not make rollout metrics available.

Context and compaction state retain only numeric metrics, timestamps, causes, model names, and quality classifications. No conversation content is retained while calculating growth or forecasts.
# Privacy

Rate-limit monitoring is read-only metadata collection. It does not store or display account email addresses, account IDs, access tokens, credential paths, or raw protocol payloads. Reset-credit IDs are discarded; only the available count and earliest expiration are retained when exposed.

CodexScope does not redeem resets, purchase credits, modify account state, submit prompts, create model usage, or inspect authentication files. Codex-owned files are opened read-only.
Timing telemetry retains only sanitized operation categories, IDs, timestamps, statuses, and bounded display names. Raw commands, arguments, prompts, responses, tool payloads, search queries, MCP results, and secrets are excluded.
Timing replay fixtures and live timing output retain only allowlisted event
metadata, sanitized operation categories, timestamps, and durations. Replay is
not a mechanism for inspecting historical private conversation content.

The pre-session dashboard follows the same boundary. It reads only existing
sanitized session/turn metadata, shortens IDs and paths, and does not display
process command lines, arguments, executable paths, usernames, account email,
environment variables, rollout paths, prompts, responses, or credentials.

When persistence is disabled, the same sanitized fields may exist only in
bounded process memory. They are released at exit and are never written to a
fallback file. The runtime source contains no prompts, responses, commands,
arguments, filenames learned from arguments, tool payloads, search queries,
credentials, or account identity.

Pricing uses token totals and model identifiers only. It does not query billing,
authentication, or subscription-charge data. Estimates are never presented as
actual ChatGPT charges.

Live watch displays a sanitized project name rather than a full private path.
Session selection errors mention only the requested ID prefix and never expose
rollout paths. Historical sessions remain under `history`; they are not mixed
into live watch selection. Empty watch output explains that existing private
session history is not replayed automatically.
Persistent history is opt-in and defaults to disabled. When enabled, only
normalized metadata summaries are stored in the local CodexScope SQLite database.
Prompts, responses, source code, raw commands, tool payloads, terminal output,
credentials, and authentication data are prohibited from storage.

The live TUI receives sanitized session snapshots from the existing watch
monitor. It does not receive raw rollout lines, prompts, responses, commands,
payloads, credentials, or full private paths. Rollout attachment starts at EOF.
