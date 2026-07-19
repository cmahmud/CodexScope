# Storage schema

The normalized schema includes completed `turn_summaries`, observed
`compaction_events`, and optional account-scoped `rate_limit_snapshots`. It
contains no raw event, prompt, response, command, operation payload, or
credential table.

Older schema-1 databases are opened idempotently and receive missing summary
and rate-limit columns without losing existing session data.

Schema version 1 contains `schema_migrations`, `storage_metadata`, `sessions`,
`turn_summaries`, `compaction_events`, and the optional account-scoped
`rate_limit_snapshots` table. The primary persisted record is a normalized
session summary. Upserts use the sanitized session identifier as the stable key;
repeated cumulative snapshots replace the current aggregate instead of adding it.

Migrations run transactionally and have no downgrade path. Unsupported newer
schemas, locks, and integrity failures are surfaced as storage errors. Raw JSONL,
App Server messages, content, commands, arguments, paths, and credentials have
no storage columns.
