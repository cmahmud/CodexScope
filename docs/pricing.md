# API-equivalent pricing

Known API-equivalent cost is retained only as normalized latest-turn and
session metadata. Subscription charges and billing identities are never queried
or stored.

CodexScope reports hypothetical API-equivalent estimates from observed token
metadata and a built-in versioned pricing table. These estimates are not API
billing records and are not ChatGPT subscription charges.

The initial entry is `gpt-5.6-luna`, verified from official OpenAI API model
documentation on 2026-07-16:

Source: https://developers.openai.com/api/docs/models/gpt-5.6-luna

| Model | Input / MTok | Cached input / MTok | Output / MTok |
| --- | ---: | ---: | ---: |
| `gpt-5.6-luna` | $1.00 | $0.10 | $6.00 |

Money uses integer USD microdollars. Input tokens are treated as including
cached input; uncached input is `input_tokens - cached_input_tokens`, with
invalid relationships rejected. Reasoning tokens are included in output for
this entry and are not charged twice. Unknown models and mixed-model cumulative
history remain unavailable.

Overrides are exact model-key matches and are marked `user_override`. Only USD
is supported; there is no currency conversion, billing API, or automatic price
refresh.

```text
codexscope cost
codexscope cost --json
codexscope cost --explain
codexscope cost --replay fixtures/pricing/single-model.jsonl
```

JSON money contains `currency`, integer `microunits`, and deterministic
`display` fields. Cost is always `Derived`; token quality remains separate.

> API-equivalent estimates are hypothetical comparisons to published API
> pricing. They are not measurements of ChatGPT subscription charges.
API-equivalent cost summaries may be retained in optional local history. They
remain hypothetical estimates, not subscription charges.
