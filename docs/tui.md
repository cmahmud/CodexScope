# Live TUI

`codexscope tui` is the live counterpart to `tui-preview`. It uses the existing
`watch --json` production monitor boundary, so discovery, EOF tailing,
normalization, reduction, timing, pricing, account limits, and optional
history remain in one implementation. The TUI receives only sanitized
`SessionSnapshot` and account-limit records through a bounded latest-state
channel.

The monitor attaches rollout tails at EOF. Existing private session content is
not replayed automatically. New sessions and appended events arrive through
the normal watcher and fallback scan, and the dashboard returns to its empty
state when no eligible session remains. `--all-sessions`, `--active-only`, and
`--session PREFIX` are forwarded to the existing Phase 8.1 selection logic.

Controls are intentionally small: `q`, `Esc`, and `Ctrl+C` quit; `p` pauses
visible updates while monitoring continues; `r` redraws locally; `e` toggles
exact numbers; `?` opens help. `--no-limits` and `--no-history` apply only to
the child monitor process and do not modify configuration.

`codexscope tui --synthetic` runs a finite sanitized state sequence for local
visual validation. It performs no filesystem monitoring, network request,
App Server launch, model activity, or history write.

`codexscope capture-status` is a read-only discovery/status summary. It does
not start a persistent watcher and never displays rollout paths, prompts,
commands, payloads, credentials, or account identity.

## Pre-session dashboard

While in CODEX_DETECTED, the dashboard contains Today, This week, All-time
tracked, Records & streaks, Codex environment, Capture readiness, and Most
recent session panels. Today uses the local calendar boundary; the week starts
Monday at local midnight. Exact totals are input + output + reasoning, with
cached input displayed as a subset and never added again. Streaks count
completed tracked tasks on distinct local dates; the current streak includes
today only when today already has a completed task. Longest task requires a
verified completed duration, peak task is a completed task total, and peak day
is the highest local-day aggregate.

The current directory is shown only when independently verified. Before
telemetry it is Waiting for telemetry; the last tracked directory is separate
and comes only from trusted prior session metadata. A session ID is unavailable
for the not-yet-created current rollout, while a recent historical ID is
shortened. Account quota is labeled separately from local token usage.

With history disabled, completed reducer snapshots feed a bounded runtime-only
source. Usage panels are labeled This run, streaks do not claim persistence,
and the recent-session panel survives detachment until the process exits.
Runtime values refresh immediately on meaningful session/task changes and also
on the existing bounded fallback interval. Preview modes cover populated
persistent, populated current-run, and empty current-run states at wide,
medium, and narrow sizes.

Before the first rollout event, the TUI displays `CODEX_DETECTED` when an eligible Codex CLI process is running. This is not attachment or capture, so token, context, timing, cost, LIVE, and Working sections remain hidden. Multiple unmatched processes are summarized without a process selector.
