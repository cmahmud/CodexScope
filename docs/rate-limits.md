# Rate limits

Phase 4 uses the local Codex App Server over stdio. The client performs `initialize`, `account/read` with `refreshToken: false`, and `account/rateLimits/read`, then listens for `account/rateLimits/updated`. A full snapshot is refreshed every 300 seconds by default; reconnects use bounded exponential backoff.

Phase 4.1 uses exactly one account monitor per CodexScope process. Its lifecycle is `Disabled`, `Starting`, `Initializing`, `Connected`, `BackingOff`, `Stopping`, `Stopped`, or `Failed`. Reconnect attempts are serialized and the previous child is reaped before a new one is started.

Phase 4.2 centralizes legal lifecycle transitions. Invalid transitions are rejected and counted rather than silently changing state. Repeated stopping is idempotent. Diagnostics are exposed by `limits --diagnostics` and `watch --diagnostics` without writing to disk.

Authentication is classified from the exact nested `account.type` field. A `chatgpt` account is accepted even when `requiresOpenaiAuth` is true. Null accounts are signed out; `apiKey` accounts, unknown discriminators, malformed responses, and protocol errors receive distinct unavailable messages.

`usedPercent` is the percentage consumed in the reported window. Remaining percentage is calculated as `100 - usedPercent` and marked `Derived`. Window duration and Unix-second reset timestamps are direct values and marked `Exact`; countdowns and freshness are derived from the local clock.

Sparse updates merge only fields that are present and valid. Omitted or null metadata preserves the prior value, matching the installed protocol’s sparse-update contract. Full reads replace the current snapshot. Values become stale after 180 seconds and expired after 900 seconds without a successful full refresh.

The primary and secondary windows are account-level and are shown separately from session context and cumulative usage. Five-hour and weekly labels are used only for 300-minute and 10,080-minute windows; other durations are shown numerically.

Plan type, credits, reached-limit type, individual-limit metadata, and reset-credit count are shown only when officially exposed. Reset-credit identifiers are never retained. API-key mode, missing ChatGPT account state, unsupported methods, and offline App Server conditions are reported as unavailable or stale.

CodexScope does not redeem resets, purchase credits, modify account state, submit prompts, or create model usage while reading rate-limit metadata.

Protocol messages are capped at 256 KiB and oversized messages terminate the current stream safely. App Server stderr is drained asynchronously, retained only in bounded counters (16 KiB maximum retained bytes), and never printed as raw output. The installed protocol exposes no supported `shutdown` or `exit` request; CodexScope closes stdin, waits up to two seconds for EOF-driven exit, then force-terminates and reaps the child only as a fallback.

Stderr is processed as logical UTF-8-lossy lines, including CRLF and a partial final line. Lines are capped at 2 KiB, the retained set at 32 lines and 16 KiB, with oldest-line eviction. Deterministic defense-in-depth redaction covers bearer values, token-like fields, cookies, passwords, secrets, and email-shaped words. Raw stderr is not retained.

When limits are disabled, no monitor task, App Server process, refresh timer, reconnect timer, or protocol buffer is created. `limits --diagnostics` and `watch --diagnostics` expose counters only; they never include account identifiers, email, credentials, or raw protocol data.

The fake App Server is used only by tests and resource experiments. It is not part of the production monitor path. A reconnect starts from a new full snapshot after the previous child has been reaped.

Connection generation isolation is represented by replacing the connection-owned snapshot after reconnect; notifications cannot cross the old child’s reader boundary. Updates before the first full snapshot are not exposed to the renderer.
