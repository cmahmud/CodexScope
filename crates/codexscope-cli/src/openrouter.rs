use codexscope_core::value::TokenBuckets;
use directories::ProjectDirs;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::{mpsc, watch};

pub const MODELS_ENDPOINT: &str = "https://openrouter.ai/api/v1/models";
const CACHE_SCHEMA_VERSION: u32 = 1;
const REFRESH_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const RATE_SCALE: u128 = 1_000_000_000_000;
const MICROS_SCALE: u128 = 1_000_000;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum MappingStatus {
    Mapped,
    Unknown,
    Ambiguous,
    Unpriced,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OpenRouterModelPricing {
    pub model_id: String,
    pub canonical_slug: Option<String>,
    pub prompt: Option<u128>,
    pub completion: Option<u128>,
    pub internal_reasoning: Option<u128>,
    pub input_cache_read: Option<u128>,
    pub input_cache_write: Option<u128>,
    pub request: Option<u128>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OpenRouterModelMapping {
    pub codex_model_id: String,
    pub openrouter_model_id: Option<String>,
    pub canonical_slug: Option<String>,
    pub pricing: Option<OpenRouterModelPricing>,
    pub fetched_at: chrono::DateTime<chrono::Utc>,
    pub status: MappingStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OpenRouterPricingRegistry {
    pub schema_version: u32,
    pub fetched_at: chrono::DateTime<chrono::Utc>,
    pub mappings: BTreeMap<String, OpenRouterModelMapping>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum EstimateConfidence {
    Low,
    Medium,
    Higher,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LifetimeEstimate {
    pub priced_subset_microusd: Option<u64>,
    pub priced_subset_tokens: u64,
    pub codex_lifetime_tokens: Option<u64>,
    pub estimated_lifetime_microusd: Option<u64>,
    pub coverage_percent: Option<f64>,
    pub unpriced_lifetime_tokens: Option<u64>,
    pub confidence: Option<EstimateConfidence>,
    pub mappings_used: Vec<String>,
    pub fetched_at: Option<chrono::DateTime<chrono::Utc>>,
    pub stale: bool,
    pub source: &'static str,
    pub method: &'static str,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LifetimeEstimateDebug {
    pub registry_loaded: bool,
    pub mapped_models: Vec<String>,
    pub priced_subset_tokens: u64,
    pub priced_subset_value_microusd: Option<u64>,
    pub codex_lifetime_tokens: Option<u64>,
    pub coverage: Option<f64>,
    pub estimated_lifetime_value_microusd: Option<u64>,
    pub confidence: Option<EstimateConfidence>,
    pub unavailable_reason: Option<String>,
}

pub fn estimate_debug(
    registry: Option<&OpenRouterPricingRegistry>,
    estimate: &LifetimeEstimate,
) -> LifetimeEstimateDebug {
    LifetimeEstimateDebug {
        registry_loaded: registry.is_some(),
        mapped_models: registry
            .into_iter()
            .flat_map(|registry| registry.mappings.values())
            .filter(|mapping| mapping.status == MappingStatus::Mapped)
            .map(|mapping| mapping.codex_model_id.clone())
            .collect(),
        priced_subset_tokens: estimate.priced_subset_tokens,
        priced_subset_value_microusd: estimate.priced_subset_microusd,
        codex_lifetime_tokens: estimate.codex_lifetime_tokens,
        coverage: estimate.coverage_percent,
        estimated_lifetime_value_microusd: estimate.estimated_lifetime_microusd,
        confidence: estimate.confidence.clone(),
        unavailable_reason: estimate.error.clone(),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PricingSnapshot {
    pub registry: Option<OpenRouterPricingRegistry>,
    pub fetched_at: Option<chrono::DateTime<chrono::Utc>>,
    pub stale: bool,
    pub error: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ModelsResponse {
    data: Vec<ModelWire>,
}

#[derive(Debug, Deserialize)]
struct ModelWire {
    id: String,
    #[serde(default)]
    canonical_slug: Option<String>,
    #[serde(default)]
    pricing: Option<PricingWire>,
}

#[derive(Debug, Deserialize)]
struct PricingWire {
    prompt: Option<String>,
    completion: Option<String>,
    internal_reasoning: Option<String>,
    input_cache_read: Option<String>,
    input_cache_write: Option<String>,
    request: Option<String>,
}

pub struct PricingMonitor {
    pub updates: mpsc::Receiver<PricingSnapshot>,
    pub cancel: watch::Sender<bool>,
    pub task: tokio::task::JoinHandle<()>,
}

fn cache_path() -> Option<PathBuf> {
    ProjectDirs::from("dev", "CodexScope", "CodexScope")
        .map(|dirs| dirs.cache_dir().join("openrouter-pricing.json"))
}

fn parse_rate(value: Option<String>) -> Option<u128> {
    let value = value?;
    if value.is_empty() || value.starts_with('-') || value.contains(['e', 'E']) {
        return None;
    }
    let mut parts = value.split('.');
    let whole = parts.next()?.parse::<u128>().ok()?;
    let fraction = parts.next().unwrap_or("");
    if parts.next().is_some()
        || fraction.len() > 12
        || !fraction.chars().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let fraction_value = if fraction.is_empty() {
        0
    } else {
        fraction.parse::<u128>().ok()?
    };
    whole
        .checked_mul(RATE_SCALE)?
        .checked_add(fraction_value.checked_mul(10_u128.pow(12 - fraction.len() as u32))?)
}

fn wire_pricing(model: &ModelWire) -> Option<OpenRouterModelPricing> {
    let pricing = model.pricing.as_ref()?;
    Some(OpenRouterModelPricing {
        model_id: model.id.clone(),
        canonical_slug: model.canonical_slug.clone(),
        prompt: parse_rate(pricing.prompt.clone()),
        completion: parse_rate(pricing.completion.clone()),
        internal_reasoning: parse_rate(pricing.internal_reasoning.clone()),
        input_cache_read: parse_rate(pricing.input_cache_read.clone()),
        input_cache_write: parse_rate(pricing.input_cache_write.clone()),
        request: parse_rate(pricing.request.clone()),
    })
}

fn preferred_id(codex_model: &str) -> Option<&'static str> {
    match codex_model {
        "gpt-5.6-luna" => Some("openai/gpt-5.6-luna"),
        "gpt-5.6-sol" => Some("openai/gpt-5.6-sol"),
        "gpt-5.6-terra" => Some("openai/gpt-5.6-terra"),
        _ => None,
    }
}

fn registry_from_response(
    value: serde_json::Value,
    fetched_at: chrono::DateTime<chrono::Utc>,
) -> Result<OpenRouterPricingRegistry, String> {
    let response: ModelsResponse = serde_json::from_value(value)
        .map_err(|_| "malformed OpenRouter Models response".to_owned())?;
    let mut models: BTreeMap<String, Vec<OpenRouterModelPricing>> = BTreeMap::new();
    for model in response.data {
        if let Some(pricing) = wire_pricing(&model) {
            models.entry(model.id).or_default().push(pricing);
        }
    }
    let mut mappings = BTreeMap::new();
    for codex_model in ["gpt-5.6-luna", "gpt-5.6-sol", "gpt-5.6-terra"] {
        let Some(preferred) = preferred_id(codex_model) else {
            continue;
        };
        let candidates = models.get(preferred).cloned().unwrap_or_default();
        let (status, pricing, openrouter_model_id, canonical_slug) = match candidates.as_slice() {
            [pricing] => (
                if pricing.prompt.is_some() && pricing.completion.is_some() {
                    MappingStatus::Mapped
                } else {
                    MappingStatus::Unpriced
                },
                Some(pricing.clone()),
                Some(preferred.to_owned()),
                pricing.canonical_slug.clone(),
            ),
            [] => (MappingStatus::Unknown, None, None, None),
            _ => (MappingStatus::Ambiguous, None, None, None),
        };
        mappings.insert(
            codex_model.to_owned(),
            OpenRouterModelMapping {
                codex_model_id: codex_model.to_owned(),
                openrouter_model_id,
                canonical_slug,
                pricing,
                fetched_at,
                status,
            },
        );
    }
    Ok(OpenRouterPricingRegistry {
        schema_version: CACHE_SCHEMA_VERSION,
        fetched_at,
        mappings,
    })
}

fn stale_at(fetched_at: chrono::DateTime<chrono::Utc>, now: chrono::DateTime<chrono::Utc>) -> bool {
    now.signed_duration_since(fetched_at).num_seconds() >= REFRESH_INTERVAL.as_secs() as i64
}

pub fn snapshot(
    registry: Option<OpenRouterPricingRegistry>,
    error: Option<String>,
) -> PricingSnapshot {
    let now = chrono::Utc::now();
    let fetched_at = registry.as_ref().map(|r| r.fetched_at);
    PricingSnapshot {
        stale: fetched_at.is_none_or(|at| stale_at(at, now)),
        registry,
        fetched_at,
        error,
    }
}

pub fn load_cached() -> Option<OpenRouterPricingRegistry> {
    let path = cache_path()?;
    let bytes = std::fs::read(path).ok()?;
    let registry = serde_json::from_slice::<OpenRouterPricingRegistry>(&bytes).ok()?;
    (registry.schema_version == CACHE_SCHEMA_VERSION).then_some(registry)
}

fn save_cached(registry: &OpenRouterPricingRegistry) -> Result<(), String> {
    let path = cache_path().ok_or_else(|| "cache directory unavailable".to_owned())?;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|_| "pricing cache directory unavailable".to_owned())?;
    }
    let temporary = path.with_extension("json.tmp");
    let bytes = serde_json::to_vec(registry)
        .map_err(|_| "pricing cache serialization failed".to_owned())?;
    std::fs::write(&temporary, bytes).map_err(|_| "pricing cache write failed".to_owned())?;
    std::fs::rename(temporary, path).map_err(|_| "pricing cache replace failed".to_owned())
}

pub async fn fetch_registry() -> Result<OpenRouterPricingRegistry, String> {
    let client = reqwest::Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .build()
        .map_err(|_| "OpenRouter client unavailable".to_owned())?;
    let response = client
        .get(MODELS_ENDPOINT)
        .header(reqwest::header::ACCEPT, "application/json")
        .send()
        .await
        .map_err(|_| "OpenRouter pricing request failed".to_owned())?;
    if !response.status().is_success() {
        return Err("OpenRouter pricing request returned an error".to_owned());
    }
    let value = response
        .json::<serde_json::Value>()
        .await
        .map_err(|_| "OpenRouter pricing response was malformed".to_owned())?;
    let registry = registry_from_response(value, chrono::Utc::now())?;
    let _ = save_cached(&registry);
    Ok(registry)
}

pub async fn refresh_now() -> PricingSnapshot {
    match fetch_registry().await {
        Ok(registry) => snapshot(Some(registry), None),
        Err(error) => snapshot(load_cached(), Some(error)),
    }
}

pub fn launch_monitor() -> PricingMonitor {
    let (updates_tx, updates) = mpsc::channel(4);
    let (cancel, mut cancel_rx) = watch::channel(false);
    let task = tokio::spawn(async move {
        let cached = load_cached();
        let cached_is_fresh = cached
            .as_ref()
            .is_some_and(|registry| !stale_at(registry.fetched_at, chrono::Utc::now()));
        let _ = updates_tx.send(snapshot(cached.clone(), None)).await;
        if !cached_is_fresh {
            let refreshed = refresh_now().await;
            let _ = updates_tx.send(refreshed).await;
        }
        let mut interval = tokio::time::interval(REFRESH_INTERVAL);
        interval.tick().await;
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    let refreshed = refresh_now().await;
                    if updates_tx.send(refreshed).await.is_err() { break; }
                }
                changed = cancel_rx.changed() => {
                    if changed.is_err() || *cancel_rx.borrow() { break; }
                }
            }
        }
    });
    PricingMonitor {
        updates,
        cancel,
        task,
    }
}

fn component(tokens: u64, rate: Option<u128>) -> Option<u64> {
    let rate = rate?;
    let value = u128::from(tokens)
        .checked_mul(rate)?
        .checked_add(MICROS_SCALE / 2)?
        / MICROS_SCALE;
    value.try_into().ok()
}

fn price_buckets(pricing: &OpenRouterModelPricing, buckets: &TokenBuckets) -> Option<(u64, u64)> {
    if buckets.cached_read_tokens > buckets.input_tokens {
        return None;
    }
    let uncached = buckets.input_tokens - buckets.cached_read_tokens;
    let input = component(uncached, pricing.prompt)?;
    let cached = component(buckets.cached_read_tokens, pricing.input_cache_read)?;
    let cache_write = component(buckets.cache_write_tokens, pricing.input_cache_write)?;
    let output = component(buckets.output_tokens, pricing.completion)?;
    let reasoning = if buckets.reasoning_tokens == 0 {
        Some(0)
    } else {
        Some(component(
            buckets.reasoning_tokens,
            pricing.internal_reasoning,
        )?)
    };
    let request = if buckets.request_count == 0 {
        Some(0)
    } else {
        Some(component(buckets.request_count, pricing.request)?)
    };
    let total = input
        .checked_add(cached)?
        .checked_add(cache_write)?
        .checked_add(output)?
        .checked_add(reasoning?)?
        .checked_add(request?)?;
    Some((total, buckets.billing_style_tokens()))
}

pub fn estimate_lifetime(
    registry: Option<&OpenRouterPricingRegistry>,
    buckets_by_model: &BTreeMap<String, TokenBuckets>,
    lifetime_tokens: Option<u64>,
) -> LifetimeEstimate {
    let Some(lifetime_tokens) = lifetime_tokens.filter(|v| *v > 0) else {
        return unavailable(registry, "Codex lifetime token total unavailable");
    };
    let Some(registry) = registry else {
        let mut estimate = unavailable(None, "OpenRouter pricing unavailable");
        estimate.unpriced_lifetime_tokens = Some(lifetime_tokens);
        return estimate;
    };
    let mut cost = 0_u64;
    let mut priced_tokens = 0_u64;
    let mut mappings_used = Vec::new();
    for (model, buckets) in buckets_by_model {
        let Some(mapping) = registry.mappings.get(model) else {
            continue;
        };
        if mapping.status != MappingStatus::Mapped {
            continue;
        }
        let Some(pricing) = mapping.pricing.as_ref() else {
            continue;
        };
        let Some((model_cost, model_tokens)) = price_buckets(pricing, buckets) else {
            continue;
        };
        cost = cost.saturating_add(model_cost);
        priced_tokens = priced_tokens.saturating_add(model_tokens);
        mappings_used.push(format!("{} -> {}", model, pricing.model_id));
    }
    if priced_tokens == 0 {
        let mut estimate = unavailable(
            Some(registry),
            "No locally attributable tokens have complete OpenRouter pricing",
        );
        estimate.unpriced_lifetime_tokens = Some(lifetime_tokens);
        return estimate;
    }
    let coverage = priced_tokens as f64 * 100.0 / lifetime_tokens as f64;
    let estimated = u128::from(cost)
        .checked_mul(u128::from(lifetime_tokens))
        .and_then(|value| value.checked_add(u128::from(priced_tokens / 2)))
        .map(|value| value / u128::from(priced_tokens))
        .and_then(|value| value.try_into().ok());
    let confidence = if coverage < 50.0 {
        EstimateConfidence::Low
    } else if coverage < 80.0 {
        EstimateConfidence::Medium
    } else {
        EstimateConfidence::Higher
    };
    LifetimeEstimate {
        priced_subset_microusd: Some(cost),
        priced_subset_tokens: priced_tokens,
        codex_lifetime_tokens: Some(lifetime_tokens),
        estimated_lifetime_microusd: estimated,
        coverage_percent: Some(coverage),
        unpriced_lifetime_tokens: Some(lifetime_tokens.saturating_sub(priced_tokens)),
        confidence: Some(confidence),
        mappings_used,
        fetched_at: Some(registry.fetched_at),
        stale: stale_at(registry.fetched_at, chrono::Utc::now()),
        source: "OpenRouter list prices",
        method: "Blended-rate extrapolation",
        error: None,
    }
}

fn unavailable(registry: Option<&OpenRouterPricingRegistry>, error: &str) -> LifetimeEstimate {
    LifetimeEstimate {
        priced_subset_microusd: None,
        priced_subset_tokens: 0,
        codex_lifetime_tokens: None,
        estimated_lifetime_microusd: None,
        coverage_percent: Some(0.0),
        unpriced_lifetime_tokens: None,
        confidence: None,
        mappings_used: Vec::new(),
        fetched_at: registry.map(|value| value.fetched_at),
        stale: registry.is_none_or(|value| stale_at(value.fetched_at, chrono::Utc::now())),
        source: "OpenRouter list prices",
        method: "Blended-rate extrapolation",
        error: Some(error.to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registry(pricing: OpenRouterModelPricing) -> OpenRouterPricingRegistry {
        let fetched_at = chrono::Utc::now();
        OpenRouterPricingRegistry {
            schema_version: CACHE_SCHEMA_VERSION,
            fetched_at,
            mappings: BTreeMap::from([(
                "gpt-5.6-luna".into(),
                OpenRouterModelMapping {
                    codex_model_id: "gpt-5.6-luna".into(),
                    openrouter_model_id: Some(pricing.model_id.clone()),
                    canonical_slug: pricing.canonical_slug.clone(),
                    pricing: Some(pricing),
                    fetched_at,
                    status: MappingStatus::Mapped,
                },
            )]),
        }
    }

    fn pricing() -> OpenRouterModelPricing {
        OpenRouterModelPricing {
            model_id: "openai/gpt-5.6-luna".into(),
            canonical_slug: Some("openai/gpt-5.6-luna-20260709".into()),
            prompt: Some(1_000_000),
            completion: Some(6_000_000),
            internal_reasoning: Some(6_000_000),
            input_cache_read: Some(100_000),
            input_cache_write: Some(1_250_000),
            request: Some(2_000_000),
        }
    }

    #[test]
    fn parses_decimal_prices_and_maps_exact_ids() {
        let value = serde_json::json!({"data":[{"id":"openai/gpt-5.6-luna","canonical_slug":"openai/gpt-5.6-luna-20260709","pricing":{"prompt":"0.000001","completion":"0.000006","internal_reasoning":"0.000006","input_cache_read":"0.0000001","input_cache_write":"0.00000125","request":"0.000002"}}]});
        let registry = registry_from_response(value, chrono::Utc::now()).unwrap();
        let mapping = registry.mappings.get("gpt-5.6-luna").unwrap();
        assert_eq!(mapping.status, MappingStatus::Mapped);
        assert_eq!(
            mapping.openrouter_model_id.as_deref(),
            Some("openai/gpt-5.6-luna")
        );
        assert_eq!(
            mapping.pricing.as_ref().unwrap().input_cache_read,
            Some(100_000)
        );
        assert_eq!(
            mapping.canonical_slug.as_deref(),
            Some("openai/gpt-5.6-luna-20260709")
        );
    }

    #[test]
    fn prices_categories_without_double_counting_cached_input() {
        let mut buckets = BTreeMap::new();
        buckets.insert(
            "gpt-5.6-luna".into(),
            TokenBuckets {
                input_tokens: 100,
                cached_read_tokens: 40,
                cache_write_tokens: 10,
                output_tokens: 20,
                reasoning_tokens: 5,
                request_count: 1,
            },
        );
        let estimate = estimate_lifetime(Some(&registry(pricing())), &buckets, Some(1000));
        assert_eq!(estimate.priced_subset_tokens, 125);
        assert_eq!(
            estimate.priced_subset_microusd,
            Some(60 + 4 + 13 + 120 + 30 + 2)
        );
    }

    #[test]
    fn rejects_missing_reasoning_price_and_unknown_models() {
        let mut price = pricing();
        price.internal_reasoning = None;
        let mut buckets = BTreeMap::new();
        buckets.insert(
            "gpt-5.6-luna".into(),
            TokenBuckets {
                reasoning_tokens: 1,
                ..Default::default()
            },
        );
        assert_eq!(
            estimate_lifetime(Some(&registry(price)), &buckets, Some(100)).priced_subset_tokens,
            0
        );
        buckets.clear();
        buckets.insert(
            "custom".into(),
            TokenBuckets {
                output_tokens: 10,
                ..Default::default()
            },
        );
        assert_eq!(
            estimate_lifetime(Some(&registry(pricing())), &buckets, Some(100)).priced_subset_tokens,
            0
        );
    }

    #[test]
    fn confidence_boundaries_are_deterministic() {
        let mut buckets = BTreeMap::new();
        buckets.insert(
            "gpt-5.6-luna".into(),
            TokenBuckets {
                output_tokens: 389,
                ..Default::default()
            },
        );
        let low = estimate_lifetime(Some(&registry(pricing())), &buckets, Some(1000));
        assert_eq!(low.confidence, Some(EstimateConfidence::Low));
        buckets.get_mut("gpt-5.6-luna").unwrap().output_tokens = 500;
        assert_eq!(
            estimate_lifetime(Some(&registry(pricing())), &buckets, Some(1000)).confidence,
            Some(EstimateConfidence::Medium)
        );
        buckets.get_mut("gpt-5.6-luna").unwrap().output_tokens = 800;
        assert_eq!(
            estimate_lifetime(Some(&registry(pricing())), &buckets, Some(1000)).confidence,
            Some(EstimateConfidence::Higher)
        );
    }

    #[test]
    fn missing_fields_and_duplicate_ids_are_not_silently_priced() {
        let value = serde_json::json!({"data":[
            {"id":"openai/gpt-5.6-luna","pricing":{"prompt":"0.000001"}},
            {"id":"openai/gpt-5.6-luna","pricing":{"prompt":"0.000001","completion":"0.000006"}}
        ]});
        let parsed = registry_from_response(value, chrono::Utc::now()).unwrap();
        assert_eq!(
            parsed.mappings["gpt-5.6-luna"].status,
            MappingStatus::Ambiguous
        );
        assert!(
            parsed.mappings["gpt-5.6-terra"]
                .openrouter_model_id
                .is_none()
        );
    }

    #[test]
    fn stale_last_known_good_registry_is_retained_after_refresh_failure() {
        let mut old = registry(pricing());
        old.fetched_at = chrono::Utc::now() - chrono::Duration::days(2);
        let snapshot = snapshot(Some(old.clone()), Some("network unavailable".into()));
        assert!(snapshot.stale);
        assert_eq!(snapshot.registry, Some(old));
        assert_eq!(snapshot.error.as_deref(), Some("network unavailable"));
    }

    #[test]
    fn full_coverage_estimate_is_higher_confidence() {
        let mut buckets = BTreeMap::new();
        buckets.insert(
            "gpt-5.6-luna".into(),
            TokenBuckets {
                output_tokens: 1000,
                ..Default::default()
            },
        );
        let estimate = estimate_lifetime(Some(&registry(pricing())), &buckets, Some(1000));
        assert_eq!(estimate.coverage_percent, Some(100.0));
        assert_eq!(estimate.unpriced_lifetime_tokens, Some(0));
        assert_eq!(estimate.confidence, Some(EstimateConfidence::Higher));
    }
}
