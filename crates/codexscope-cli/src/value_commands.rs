use chrono::Datelike;
use codexscope_core::ValueConfig;
use codexscope_core::value::{ModelPricing, PricingRegistry};
use codexscope_storage::HistoryDatabase;
use serde::Serialize;
use std::path::Path;

#[derive(Serialize)]
struct RateRow<'a> {
    model: &'a str,
    uncached_input_usd_per_million: String,
    cached_input_usd_per_million: Option<String>,
    cache_write_usd_per_million: Option<String>,
    output_usd_per_million: String,
    reasoning: &'static str,
    long_context: &'static str,
    registry_revision: &'a str,
}

fn dollars(microusd: u64) -> String {
    format!("${}.{:06}", microusd / 1_000_000, microusd % 1_000_000)
        .trim_end_matches('0')
        .trim_end_matches('.')
        .to_owned()
}

#[allow(dead_code)]
pub(crate) fn parse_subscription_microusd(value: &str) -> Option<u64> {
    let (whole, fraction) = value.trim().split_once('.').unwrap_or((value.trim(), ""));
    if whole.is_empty()
        || !whole.chars().all(|c| c.is_ascii_digit())
        || !fraction.chars().all(|c| c.is_ascii_digit())
        || fraction.len() > 6
    {
        return None;
    }
    let whole = whole.parse::<u64>().ok()?.checked_mul(1_000_000)?;
    let frac = if fraction.is_empty() {
        0
    } else {
        fraction.parse::<u64>().ok()? * 10u64.pow((6 - fraction.len()) as u32)
    };
    whole.checked_add(frac)
}
fn row(p: &ModelPricing) -> RateRow<'_> {
    RateRow {
        model: &p.canonical_model_id,
        uncached_input_usd_per_million: dollars(p.uncached_input_per_million_microusd),
        cached_input_usd_per_million: p.cached_read_per_million_microusd.map(dollars),
        cache_write_usd_per_million: p
            .cache_write_multiplier_micros
            .map(|m| dollars(p.uncached_input_per_million_microusd.saturating_mul(m) / 1_000_000)),
        output_usd_per_million: dollars(p.output_per_million_microusd),
        reasoning: "Output-rate equivalent",
        long_context: ">272K input: 2x in / 1.5x out (verified requests)",
        registry_revision: &p.source_revision,
    }
}

pub fn pricing_show(model: Option<String>, json: bool) {
    let registry = PricingRegistry::bundled();
    let rows: Vec<_> = match model {
        Some(m) => PricingRegistry::canonicalize(&m)
            .and_then(|id| registry.get(&id))
            .map(row)
            .into_iter()
            .collect(),
        None => registry.models().map(row).collect(),
    };
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&rows).unwrap_or_default()
        );
    } else {
        for r in rows {
            println!(
                "{}: input {} / cached {} / cache write {} / output {} / reasoning {} / {}",
                r.model,
                r.uncached_input_usd_per_million,
                r.cached_input_usd_per_million
                    .unwrap_or_else(|| "Pricing unavailable".to_owned()),
                r.cache_write_usd_per_million
                    .unwrap_or_else(|| "Pricing unavailable".to_owned()),
                r.output_usd_per_million,
                r.reasoning,
                r.long_context
            );
        }
    }
}

#[allow(dead_code)]
pub fn pricing_audit(json: bool) {
    let registry = PricingRegistry::bundled();
    let models: Vec<_> = registry.models().map(row).collect();
    let report = serde_json::json!({"models_observed": [], "canonical_models_resolved": models.iter().map(|r| r.model).collect::<Vec<_>>(), "unknown_models": [], "registry_revision": "bundled-2026-07-17", "network_fetch": false, "pricing_coverage": 0.0});
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).unwrap_or_default()
        );
    } else {
        println!(
            "Pricing registry revision bundled-2026-07-17; no historical model source was read; unknown models are never priced."
        );
    }
}

#[allow(dead_code)]
pub fn value_summary(period: Option<String>, json: bool, path: &Path, value_config: &ValueConfig) {
    let period = period
        .unwrap_or_else(|| "all".to_owned())
        .to_ascii_lowercase();
    let unavailable = || serde_json::json!({"period": period, "period_start": null, "period_end": null, "display_tokens": null, "billing_style_tokens": null, "token_categories": null, "models": null, "priced_tokens": null, "unpriced_tokens": null, "api_equivalent_microusd": null, "pricing_coverage": null, "quality": "Unavailable", "allocated_subscription_microusd": null, "net_api_equivalent_microusd": null, "value_multiple": null, "effective_subscription_cost_per_million_microusd": null, "observed_blended_api_rate_per_million_microusd": null, "break_even_tokens": null, "projected_monthly_api_equivalent_microusd": null, "confidence": "Unavailable", "disclaimer": "API equivalent is hypothetical and is not an invoice or guaranteed saving."});
    let Ok(db) = HistoryDatabase::open_read_only(path) else {
        let report = unavailable();
        return output(report, json);
    };
    let Ok(sessions) = db.list(10_000, false) else {
        let report = unavailable();
        return output(report, json);
    };
    let registry = PricingRegistry::bundled();
    let now = chrono::Local::now();
    let today = now.date_naive();
    let start_date = match period.as_str() {
        "today" => today,
        "week" => today - chrono::Duration::days(today.weekday().num_days_from_monday() as i64),
        "month" => today.with_day(1).unwrap_or(today),
        _ => chrono::NaiveDate::MIN,
    };
    let selected: Vec<_> = sessions
        .into_iter()
        .filter(|s| {
            if period == "all" {
                return true;
            }
            s.last_activity_at
                .as_deref()
                .or(s.ended_at.as_deref())
                .or(s.started_at.as_deref())
                .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
                .map(|v| {
                    v.with_timezone(&chrono::Local).date_naive() >= start_date
                        && v.with_timezone(&chrono::Local).date_naive() <= today
                })
                .unwrap_or(false)
        })
        .collect();
    if selected.is_empty() {
        let report = unavailable();
        return output(report, json);
    }
    let mut display = 0u64;
    let mut billing = 0u64;
    let mut priced = 0u64;
    let mut unpriced = 0u64;
    let mut cost = 0u64;
    let mut categories = serde_json::json!({"input":0,"cached_input":0,"output":0,"reasoning":0});
    let mut models = serde_json::Map::new();
    for s in &selected {
        let buckets = codexscope_core::value::TokenBuckets {
            input_tokens: s.input_tokens,
            cached_read_tokens: s.cached_input_tokens,
            output_tokens: s.output_tokens,
            reasoning_tokens: s.reasoning_tokens,
            ..Default::default()
        };
        display = display.saturating_add(s.total_tokens);
        billing = billing.saturating_add(buckets.billing_style_tokens());
        categories["input"] = serde_json::json!(
            categories["input"]
                .as_u64()
                .unwrap_or(0)
                .saturating_add(s.input_tokens)
        );
        categories["cached_input"] = serde_json::json!(
            categories["cached_input"]
                .as_u64()
                .unwrap_or(0)
                .saturating_add(s.cached_input_tokens)
        );
        categories["output"] = serde_json::json!(
            categories["output"]
                .as_u64()
                .unwrap_or(0)
                .saturating_add(s.output_tokens)
        );
        categories["reasoning"] = serde_json::json!(
            categories["reasoning"]
                .as_u64()
                .unwrap_or(0)
                .saturating_add(s.reasoning_tokens)
        );
        if let Some(model) = s.model.as_deref().and_then(PricingRegistry::canonicalize) {
            let c = codexscope_core::value::cost_for_buckets(
                &registry,
                &model,
                &buckets,
                false,
                codexscope_core::value::MetricQuality::Derived,
            );
            priced = priced.saturating_add(c.priced_tokens);
            cost = cost.saturating_add(c.total_microusd);
            let row = models.entry(model.clone()).or_insert_with(|| serde_json::json!({"tokens":0,"priced_tokens":0,"cost_microusd":0,"rate_revision":c.registry_revision}));
            row["tokens"] = serde_json::json!(
                row["tokens"]
                    .as_u64()
                    .unwrap_or(0)
                    .saturating_add(buckets.billing_style_tokens())
            );
            row["priced_tokens"] = serde_json::json!(
                row["priced_tokens"]
                    .as_u64()
                    .unwrap_or(0)
                    .saturating_add(c.priced_tokens)
            );
            row["cost_microusd"] = serde_json::json!(
                row["cost_microusd"]
                    .as_u64()
                    .unwrap_or(0)
                    .saturating_add(c.total_microusd)
            );
        } else {
            unpriced = unpriced.saturating_add(buckets.billing_style_tokens());
        }
    }
    let coverage = (billing > 0).then(|| priced as f64 * 100.0 / billing as f64);
    let monthly = value_config
        .subscription_monthly_usd
        .as_deref()
        .and_then(parse_subscription_microusd);
    let allocated = monthly.map(|m| {
        if period == "month" || period == "all" {
            m
        } else {
            m.saturating_mul(selected.len() as u64) / 30
        }
    });
    let net = allocated.map(|a| cost.saturating_sub(a));
    let blended = (priced > 0).then(|| cost.saturating_mul(1_000_000) / priced);
    let report = serde_json::json!({"period":period,"period_start":if period=="all"{serde_json::Value::Null}else{serde_json::json!(start_date.to_string())},"period_end":today.to_string(),"display_tokens":display,"billing_style_tokens":billing,"token_categories":categories,"models":models,"priced_tokens":priced,"unpriced_tokens":unpriced,"api_equivalent_microusd":(priced>0).then_some(cost),"pricing_coverage":coverage,"quality":if unpriced==0{"Derived"}else{"Partial"},"registry_revision":"bundled-2026-07-17","allocated_subscription_microusd":allocated,"net_api_equivalent_microusd":net,"value_multiple":allocated.filter(|v|*v>0).map(|v|cost as f64/v as f64),"effective_subscription_cost_per_million_microusd":allocated.filter(|_|billing>0).map(|v|v.saturating_mul(1_000_000)/billing),"observed_blended_api_rate_per_million_microusd":blended,"break_even_tokens":monthly.zip(blended).filter(|(_,r)|*r>0).map(|(m,r)|m.saturating_mul(1_000_000)/r),"projected_monthly_api_equivalent_microusd":None::<u64>,"confidence":if selected.len()<3{"Sparse"}else{"Derived"},"subscription_label":value_config.subscription_label,"disclaimer":"API equivalent is hypothetical and is not an invoice or guaranteed saving."});
    output(report, json);
}

fn output(report: serde_json::Value, json: bool) {
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).unwrap_or_default()
        );
    } else {
        println!("Historical value: {}", report["api_equivalent_microusd"]);
        println!("Pricing coverage: {}", report["pricing_coverage"]);
        println!("API equivalent is hypothetical and is not an invoice or guaranteed saving.");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscription_values_are_fixed_point_and_bounded() {
        assert_eq!(parse_subscription_microusd("20.00"), Some(20_000_000));
        assert_eq!(parse_subscription_microusd("0"), Some(0));
        assert!(parse_subscription_microusd("20.0000001").is_none());
        assert!(parse_subscription_microusd("$20").is_none());
    }
}
