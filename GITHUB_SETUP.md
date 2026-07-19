# GitHub setup

## Repository description

A local-first observability TUI for OpenAI Codex that tracks token usage, throughput, latency, forecasts, context, costs, and session health without storing prompts or source code.

## Topics

rust, codex, openai, terminal, tui, observability, developer-tools, token-usage, latency, privacy, ratatui, cli

## Suggested release

- Version: `v0.1.0`
- Title: `CodexScope v0.1.0 — Initial Public Preview`
- Notes: `RELEASE_NOTES_v0.1.0.md`

## GitHub CLI commands

Replace `YOUR_GITHUB_USERNAME`:

```powershell
cd C:\CodexScope
gh auth status
gh repo create YOUR_GITHUB_USERNAME/CodexScope --public --source . --remote origin --push --description "A local-first observability TUI for OpenAI Codex that tracks token usage, throughput, latency, forecasts, context, costs, and session health without storing prompts or source code."
gh repo edit YOUR_GITHUB_USERNAME/CodexScope --add-topic rust --add-topic codex --add-topic openai --add-topic terminal --add-topic tui --add-topic observability --add-topic developer-tools --add-topic token-usage --add-topic latency --add-topic privacy --add-topic ratatui --add-topic cli
git tag -a v0.1.0 -m "CodexScope v0.1.0 — initial public preview"
git push origin v0.1.0
gh release create v0.1.0 --title "CodexScope v0.1.0 — Initial Public Preview" --notes-file RELEASE_NOTES_v0.1.0.md
```
