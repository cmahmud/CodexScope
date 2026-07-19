//! Model-aware, fixed-point API-equivalent value analytics.
//!
//! This module deliberately contains no account, rollout, or prompt data. It
//! operates only on sanitized token buckets and model identifiers.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const MICROS_PER_MILLION: u64 = 1_000_000;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum MetricQuality {
    Exact,
    Derived,
    Estimated,
    #[default]
    Unavailable,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum ModelIdentitySource {
    Turn,
    Request,
    Session,
    Inherited,
    Derived,
    #[default]
    Unavailable,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ModelIdentity {
    pub raw_id: Option<String>,
    pub canonical_id: Option<String>,
    pub family: Option<String>,
    pub variant: Option<String>,
    pub quality: MetricQuality,
    pub source: ModelIdentitySource,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ReasoningPricing {
    OutputRate,
    SeparateRate,
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LongContextPricing {
    pub input_multiplier_micros: u64,
    pub output_multiplier_micros: u64,
    pub threshold: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ModelPricing {
    pub canonical_model_id: String,
    pub effective_from: DateTime<Utc>,
    pub effective_until: Option<DateTime<Utc>>,
    pub uncached_input_per_million_microusd: u64,
    pub cached_read_per_million_microusd: Option<u64>,
    pub cache_write_multiplier_micros: Option<u64>,
    pub output_per_million_microusd: u64,
    pub reasoning_pricing: ReasoningPricing,
    pub long_context_rule: Option<LongContextPricing>,
    pub source_name: String,
    pub source_revision: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct TokenBuckets {
    pub input_tokens: u64,
    pub cached_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub output_tokens: u64,
    pub reasoning_tokens: u64,
    pub request_count: u64,
}

impl TokenBuckets {
    pub fn billing_style_tokens(&self) -> u64 {
        self.input_tokens
            .saturating_add(self.output_tokens)
            .saturating_add(self.reasoning_tokens)
    }
    pub fn uncached_input_tokens(&self) -> u64 {
        self.input_tokens.saturating_sub(self.cached_read_tokens)
    }
    pub fn priced_token_count(&self) -> u64 {
        self.uncached_input_tokens()
            .saturating_add(self.cached_read_tokens)
            .saturating_add(self.cache_write_tokens)
            .saturating_add(self.output_tokens)
            .saturating_add(self.reasoning_tokens)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct CostBreakdown {
    pub uncached_input_microusd: u64,
    pub cached_read_microusd: u64,
    pub cache_write_microusd: u64,
    pub output_microusd: u64,
    pub reasoning_microusd: u64,
    pub adjustment_microusd: u64,
    pub total_microusd: u64,
    pub priced_tokens: u64,
    pub unpriced_tokens: u64,
    pub quality: MetricQuality,
    pub registry_revision: String,
}

#[derive(Clone, Debug, Default)]
pub struct PricingRegistry {
    revisions: BTreeMap<String, ModelPricing>,
}

impl PricingRegistry {
    pub fn bundled() -> Self {
        let mut out = Self::default();
        let at = DateTime::<Utc>::UNIX_EPOCH;
        for (id, input, cached, output) in [
            ("gpt-5.6-luna", 1_000_000, 100_000, 6_000_000),
            ("gpt-5.6-terra", 2_500_000, 250_000, 15_000_000),
            ("gpt-5.6-sol", 5_000_000, 500_000, 30_000_000),
        ] {
            out.revisions.insert(
                id.to_owned(),
                ModelPricing {
                    canonical_model_id: id.to_owned(),
                    effective_from: at,
                    effective_until: None,
                    uncached_input_per_million_microusd: input,
                    cached_read_per_million_microusd: Some(cached),
                    cache_write_multiplier_micros: Some(1_250_000),
                    output_per_million_microusd: output,
                    reasoning_pricing: ReasoningPricing::OutputRate,
                    long_context_rule: Some(LongContextPricing {
                        input_multiplier_micros: 2_000_000,
                        output_multiplier_micros: 1_500_000,
                        threshold: 272_000,
                    }),
                    source_name: "official OpenAI pricing".to_owned(),
                    source_revision: "bundled-2026-07-17".to_owned(),
                },
            );
        }
        out
    }

    pub fn get(&self, id: &str) -> Option<&ModelPricing> {
        self.revisions.get(id)
    }
    pub fn models(&self) -> impl Iterator<Item = &ModelPricing> {
        self.revisions.values()
    }
    pub fn canonicalize(raw: &str) -> Option<String> {
        let normalized = raw.trim().to_ascii_lowercase();
        match normalized.as_str() {
            "gpt-5.6-luna" | "gpt-5.6-terra" | "gpt-5.6-sol" => Some(normalized),
            "gpt-56-luna" => Some("gpt-5.6-luna".to_owned()),
            "gpt-56-terra" => Some("gpt-5.6-terra".to_owned()),
            "gpt-56-sol" => Some("gpt-5.6-sol".to_owned()),
            _ => None,
        }
    }
    pub fn normalize(raw: &str) -> String {
        raw.trim().to_ascii_lowercase()
    }
}

pub fn resolve_model_identity(
    turn: Option<&str>,
    request: Option<&str>,
    session: Option<&str>,
    inherited: Option<&str>,
) -> ModelIdentity {
    let candidates = [
        (turn, ModelIdentitySource::Turn),
        (request, ModelIdentitySource::Request),
        (session, ModelIdentitySource::Session),
        (inherited, ModelIdentitySource::Inherited),
    ];
    let Some((raw, source)) = candidates
        .into_iter()
        .find_map(|(value, source)| value.filter(|v| !v.trim().is_empty()).map(|v| (v, source)))
    else {
        return ModelIdentity::default();
    };
    let normalized = PricingRegistry::normalize(raw);
    let known = PricingRegistry::canonicalize(&normalized);
    let family = normalized.split('-').take(2).collect::<Vec<_>>().join("-");
    let variant = normalized.split('-').nth(2).map(str::to_owned);
    ModelIdentity {
        raw_id: Some(normalized.clone()),
        canonical_id: Some(known.unwrap_or(normalized)),
        family: Some(family),
        variant,
        quality: if matches!(
            source,
            ModelIdentitySource::Turn | ModelIdentitySource::Request | ModelIdentitySource::Session
        ) {
            MetricQuality::Exact
        } else {
            MetricQuality::Derived
        },
        source,
    }
}

fn rounded_cost(tokens: u64, rate: u64) -> Option<u64> {
    (u128::from(tokens)
        .checked_mul(u128::from(rate))?
        .checked_add(500_000)?
        / 1_000_000)
        .try_into()
        .ok()
}

pub fn cost_for_buckets(
    registry: &PricingRegistry,
    model: &str,
    buckets: &TokenBuckets,
    request_input_verified: bool,
    quality: MetricQuality,
) -> CostBreakdown {
    let unknown = buckets.priced_token_count();
    let Some(pricing) = PricingRegistry::canonicalize(model).and_then(|id| registry.get(&id))
    else {
        return CostBreakdown {
            unpriced_tokens: unknown,
            quality: MetricQuality::Unavailable,
            ..Default::default()
        };
    };
    let mut out = CostBreakdown {
        priced_tokens: buckets.priced_token_count(),
        quality,
        registry_revision: pricing.source_revision.clone(),
        ..Default::default()
    };
    let long = request_input_verified
        .then_some(pricing.long_context_rule.as_ref())
        .flatten()
        .filter(|r| buckets.input_tokens > r.threshold);
    let in_rate = long.map_or(pricing.uncached_input_per_million_microusd, |r| {
        pricing
            .uncached_input_per_million_microusd
            .saturating_mul(r.input_multiplier_micros)
            / 1_000_000
    });
    let out_rate = long.map_or(pricing.output_per_million_microusd, |r| {
        pricing
            .output_per_million_microusd
            .saturating_mul(r.output_multiplier_micros)
            / 1_000_000
    });
    out.uncached_input_microusd =
        rounded_cost(buckets.uncached_input_tokens(), in_rate).unwrap_or(u64::MAX);
    out.cached_read_microusd = rounded_cost(
        buckets.cached_read_tokens,
        pricing.cached_read_per_million_microusd.unwrap_or(0),
    )
    .unwrap_or(u64::MAX);
    let write_rate = pricing
        .uncached_input_per_million_microusd
        .saturating_mul(pricing.cache_write_multiplier_micros.unwrap_or(0))
        / 1_000_000;
    out.cache_write_microusd =
        rounded_cost(buckets.cache_write_tokens, write_rate).unwrap_or(u64::MAX);
    out.output_microusd = rounded_cost(buckets.output_tokens, out_rate).unwrap_or(u64::MAX);
    out.reasoning_microusd = match pricing.reasoning_pricing {
        ReasoningPricing::OutputRate => {
            rounded_cost(buckets.reasoning_tokens, out_rate).unwrap_or(u64::MAX)
        }
        ReasoningPricing::SeparateRate => 0,
        ReasoningPricing::Unknown => 0,
    };
    out.adjustment_microusd = out.output_microusd.saturating_sub(
        rounded_cost(buckets.output_tokens, pricing.output_per_million_microusd).unwrap_or(0),
    );
    out.total_microusd = out
        .uncached_input_microusd
        .saturating_add(out.cached_read_microusd)
        .saturating_add(out.cache_write_microusd)
        .saturating_add(out.output_microusd)
        .saturating_add(out.reasoning_microusd);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rates_are_fixed_point_and_cache_is_not_double_counted() {
        let r = PricingRegistry::bundled();
        let b = TokenBuckets {
            input_tokens: 1_000_000,
            cached_read_tokens: 200_000,
            output_tokens: 1_000_000,
            ..Default::default()
        };
        let c = cost_for_buckets(&r, " GPT-5.6-LUNA ", &b, false, MetricQuality::Exact);
        assert_eq!(c.uncached_input_microusd, 800_000);
        assert_eq!(c.cached_read_microusd, 20_000);
        assert_eq!(c.output_microusd, 6_000_000);
    }
    #[test]
    fn long_context_applies_only_to_verified_requests() {
        let r = PricingRegistry::bundled();
        let b = TokenBuckets {
            input_tokens: 272_001,
            output_tokens: 1_000_000,
            ..Default::default()
        };
        assert_eq!(
            cost_for_buckets(&r, "gpt-5.6-terra", &b, false, MetricQuality::Derived)
                .output_microusd,
            15_000_000
        );
        assert_eq!(
            cost_for_buckets(&r, "gpt-5.6-terra", &b, true, MetricQuality::Exact).output_microusd,
            22_500_000
        );
    }
    #[test]
    fn unknown_models_are_unpriced() {
        let c = cost_for_buckets(
            &PricingRegistry::bundled(),
            "future-model",
            &TokenBuckets {
                input_tokens: 10,
                ..Default::default()
            },
            false,
            MetricQuality::Exact,
        );
        assert_eq!(c.priced_tokens, 0);
        assert_eq!(c.unpriced_tokens, 10);
    }
    #[test]
    fn gpt_55_has_no_unverified_alias_or_price() {
        let registry = PricingRegistry::bundled();
        assert!(PricingRegistry::canonicalize("gpt-5.5").is_none());
        let c = cost_for_buckets(
            &registry,
            "gpt-5.5",
            &TokenBuckets {
                input_tokens: 211_252_836,
                ..Default::default()
            },
            false,
            MetricQuality::Exact,
        );
        assert_eq!(c.priced_tokens, 0);
        assert_eq!(c.unpriced_tokens, 211_252_836);
    }
    #[test]
    fn identity_precedence_and_unknown_retention_are_deterministic() {
        let id = resolve_model_identity(
            Some(" GPT-5.6-TERRA "),
            Some("gpt-5.6-sol"),
            Some("gpt-5.6-luna"),
            None,
        );
        assert_eq!(id.canonical_id.as_deref(), Some("gpt-5.6-terra"));
        let unknown = resolve_model_identity(None, None, Some("future-model"), None);
        assert_eq!(unknown.canonical_id.as_deref(), Some("future-model"));
        assert_eq!(unknown.quality, MetricQuality::Exact);
    }
}
