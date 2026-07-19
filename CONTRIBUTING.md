# Contributing to CodexScope

Thanks for your interest in CodexScope.

## Development checks

```bash
cargo fmt --all --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

## Pull requests

Explain the problem, behavior before and after, tests, privacy implications, and whether persistence changed.

## Privacy requirements

Contributions must not collect, persist, or render prompts, responses, source code, terminal output, commands or arguments, tool payloads, credentials, API keys, or rollout contents.

## Metric integrity

Metrics must be classified as Exact, Derived, Estimated, or Unavailable. Do not present estimates as exact or fabricate token usage between authoritative updates.
