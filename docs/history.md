# Local history

History remains disabled by default. Enabling history stores only normalized
telemetry metadata and never stores prompts, responses, source code, command
output, tool payloads, or authentication data. Completed turns and directly
observed compaction summaries are persisted idempotently. Rate-limit snapshots
are optional, account-scoped, and coalesced outside session rows.

Every completed turn receives its own durable intent; replaying a fixture does
not duplicate rows. Automatic pruning is considered at startup and after final
session persistence, with a persisted 24-hour minimum interval.

CodexScope history is optional and disabled by default. Enable it explicitly with
`codexscope config set history.enabled true`. Disabling history stops future
writes; it does not delete existing records. Use `codexscope history clear --yes`
when deletion is intended.

CodexScope history stores normalized telemetry metadata only. It does not store
prompts, responses, source code, command output, tool payloads, or authentication
data. Project paths and operation names are not persisted by the storage layer.
Rate-limit persistence is disabled by default and is not attached to sessions.

The database is SQLite at the platform data directory (on Windows, the per-user
application-data directory), or at the explicitly configured `database_path`.
SQLite is bundled with the application, uses foreign keys and a bounded busy
timeout, and has an embedded numbered migration (schema version 1). A newer or
corrupt database is reported by `codexscope history doctor`; it is never silently
deleted. Copy the damaged file aside before initializing a replacement.

Writes are summary-only, coalesced by session ID, batched by a bounded writer,
and flushed on normal shutdown. Retention is oldest-first for completed sessions:
age, maximum session count, and then the configured size budget. Active sessions
are protected. Automatic pruning uses a documented 24-hour minimum interval.
Size enforcement reports logical used pages separately from physical bytes and
reclaimable free pages. Routine pruning does not run a full vacuum.

Commands include `history list`, `show`, `stats`, `doctor`, `path`,
`prune --dry-run`, `export --format json --output FILE`, and
`clear --yes`. JSON export contains only the same safe summary fields and is
written atomically.

Live `watch` does not select historical sessions from this database. Use the
history commands for retained sessions; live watch observes new rollout events
after attachment only.

The pre-session dashboard queries this same database once when the TUI starts,
aggregating sanitized sessions and completed turns into local-day, Monday-week,
all-time, streak, record, and recent-session summaries. It never creates a
second database. With history.enabled = false, it does not open or create a
history database and displays History disabled; a future current-run source
must remain explicitly labeled as such.

The runtime source retains at most 1,000 sanitized sessions and 10,000
sanitized tasks in memory. It evicts oldest records deterministically and
exposes an internal truncation flag; it never retains raw rollout events.
When persistence is enabled, runtime records are merged with SQLite records by
canonical session ID and session/task key so an already committed task is not
counted twice.
