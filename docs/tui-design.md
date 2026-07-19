# TUI design prototype

`codexscope tui-preview` is a synthetic, terminal-only visual prototype for
Phase 8.2A. It does not attach to Codex, launch an App Server, read rollout
files, change configuration, or write history. Use `--dump-text` to inspect a
deterministic plain-text test buffer without an interactive terminal.

## Visual hierarchy

The header is the only bordered region. The current activity is the first and
most prominent body section. Context and weekly limits follow, then aligned
turn/session token columns, meaningful timing rows, and a small
API-equivalent-cost note. Empty sections are omitted rather than filled with
unavailable rows.

## Breakpoints and spacing

- 120 columns and wider: context and limits are side by side; token views are
  side by side.
- 80–119 columns: sections stack; token views remain compact and readable.
- 50–79 columns: all sections use one column and shortened bars/footer text.
- Below 50 columns or 15 rows: a concise resize message is shown.

The renderer uses bounded Ratatui layouts and clips long values to the
available header width. Progress bars are used only for context and plan
usage, with numeric values always shown beside them.

## States and privacy

The active preview emphasizes a sanitized operation category and summary. Idle
is calm and retains session metrics. Empty shows only the next safe action.
Unavailable data removes metric sections and provides one compact explanation.
Synthetic operation text contains no commands, arguments, prompts, responses,
paths, payloads, or source contents. Live integration is intentionally out of
scope for this prototype.

`NO_COLOR` removes semantic colors while retaining bold headings and readable
status text. Color is never the only status signal. Interactive mode enters an
alternate screen, enables raw input, hides the cursor, handles resize events,
and restores the terminal on normal exit or panic unwinding.

## Review workflow

```text
codexscope tui-preview --active --dump-text
codexscope tui-preview --empty --dump-text
codexscope tui-preview --narrow --unavailable --dump-text
```

The test backend provides deterministic rendering coverage. Screenshots can
be collected later from Windows Terminal after the visual proportions settle;
this phase does not add screenshot assets or interactive navigation.
