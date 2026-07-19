# Historical Snapshot Repair Review

Use the same reviewed snapshot ID for every command. Do not run repair until
the values below match across verification, review, reconcile, accuracy, and
value summary.

- [ ] Record snapshot ID and content hash.
- [ ] Confirm source coverage, file count, timezone, and warnings.
- [ ] Confirm sessions, tasks, incomplete tasks, display tokens, and
      billing-style tokens.
- [ ] Confirm model attribution, priced/unpriced tokens, pricing coverage,
      API-equivalent value, and gpt-5.5 remains unpriced.
- [ ] Confirm current/longest streak, longest turn, longest Codex task, peak
      day, peak task, and recent session.
- [ ] Confirm database-before and projected-after totals and repair plan.
- [ ] Before repair, inspect the historical dashboard: Today, This week,
      All-time, sessions, tasks, streaks, records, recent session, and value
      rows.
- [ ] Open the `$` cost detail view and confirm unavailable values are labeled
      `Unavailable` or `Partial`, with the disclaimer visible.
- [ ] Resize to narrow and medium terminal widths; confirm no clipping of core
      token/session metrics and no stale zero-token recent session.
- [ ] Execute the explicitly reviewed snapshot repair only after all checks
      pass.
- [ ] After repair, run accuracy and all-time value summary again.
- [ ] Reopen the dashboard and repeat the Today, week, all-time, records,
      recent-session, resize, and `$` popup checks.
