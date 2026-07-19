use chrono::{DateTime, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct MonotonicInstant(pub u64);

impl MonotonicInstant {
    pub fn elapsed_millis_since(self, earlier: Self) -> Option<u64> {
        self.0.checked_sub(earlier.0)
    }
}

pub trait RuntimeClock: Send + Sync {
    fn now_monotonic(&self) -> MonotonicInstant;
    fn now_utc(&self) -> DateTime<Utc>;
}

pub struct SystemRuntimeClock {
    origin: Instant,
}

impl SystemRuntimeClock {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Default for SystemRuntimeClock {
    fn default() -> Self {
        Self::new()
    }
}

impl RuntimeClock for SystemRuntimeClock {
    fn now_monotonic(&self) -> MonotonicInstant {
        MonotonicInstant(self.origin.elapsed().as_millis().min(u128::from(u64::MAX)) as u64)
    }

    fn now_utc(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

#[derive(Clone)]
pub struct FakeRuntimeClock {
    monotonic_millis: Arc<Mutex<u64>>,
    utc: Arc<Mutex<DateTime<Utc>>>,
}

impl FakeRuntimeClock {
    pub fn new(utc: DateTime<Utc>) -> Self {
        Self {
            monotonic_millis: Arc::new(Mutex::new(0)),
            utc: Arc::new(Mutex::new(utc)),
        }
    }
    pub fn advance(&self, duration: Duration) {
        if let Ok(mut value) = self.monotonic_millis.lock() {
            *value = value.saturating_add(duration.as_millis() as u64);
        }
        if let Ok(mut value) = self.utc.lock() {
            *value += chrono::Duration::from_std(duration).unwrap_or_default();
        }
    }
    pub fn set_utc(&self, utc: DateTime<Utc>) {
        if let Ok(mut value) = self.utc.lock() {
            *value = utc;
        }
    }
}

impl RuntimeClock for FakeRuntimeClock {
    fn now_monotonic(&self) -> MonotonicInstant {
        MonotonicInstant(self.monotonic_millis.lock().map(|v| *v).unwrap_or_default())
    }
    fn now_utc(&self) -> DateTime<Utc> {
        self.utc.lock().map(|v| *v).unwrap_or_else(|_| Utc::now())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LiveTimingAnchor {
    pub observed_at_monotonic_millis: u64,
    pub source_started_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum MetricQuality {
    Exact,
    Derived,
    Estimated,
    Unavailable,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum AccountUsageSource {
    CodexAccountUsageRpc,
    LocalHistory,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum AccountUsageQuality {
    CodexReported,
    Derived,
    Unavailable,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum AccountUsageAvailability {
    Available,
    Stale,
    Unavailable,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AccountUsageDailyBucket {
    pub start_date: String,
    pub tokens: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AccountUsageSnapshot {
    pub lifetime_tokens: Option<u64>,
    pub peak_daily_tokens: Option<u64>,
    pub current_streak_days: Option<u64>,
    pub longest_streak_days: Option<u64>,
    pub longest_running_turn_seconds: Option<u64>,
    pub daily_usage_buckets: Option<Vec<AccountUsageDailyBucket>>,
    pub fetched_at: DateTime<Utc>,
    pub source: AccountUsageSource,
    pub quality: AccountUsageQuality,
    pub availability: AccountUsageAvailability,
    pub last_error: Option<SanitizedError>,
}

impl AccountUsageSnapshot {
    pub fn reported(
        lifetime_tokens: Option<u64>,
        peak_daily_tokens: Option<u64>,
        current_streak_days: Option<u64>,
        longest_streak_days: Option<u64>,
        longest_running_turn_seconds: Option<u64>,
        daily_usage_buckets: Option<Vec<AccountUsageDailyBucket>>,
        fetched_at: DateTime<Utc>,
    ) -> Self {
        Self {
            lifetime_tokens,
            peak_daily_tokens,
            current_streak_days,
            longest_streak_days,
            longest_running_turn_seconds,
            daily_usage_buckets,
            fetched_at,
            source: AccountUsageSource::CodexAccountUsageRpc,
            quality: AccountUsageQuality::CodexReported,
            availability: AccountUsageAvailability::Available,
            last_error: None,
        }
    }

    pub fn unavailable(fetched_at: DateTime<Utc>, message: impl Into<String>) -> Self {
        Self {
            lifetime_tokens: None,
            peak_daily_tokens: None,
            current_streak_days: None,
            longest_streak_days: None,
            longest_running_turn_seconds: None,
            daily_usage_buckets: None,
            fetched_at,
            source: AccountUsageSource::CodexAccountUsageRpc,
            quality: AccountUsageQuality::Unavailable,
            availability: AccountUsageAvailability::Unavailable,
            last_error: Some(SanitizedError {
                code: None,
                message: message.into(),
            }),
        }
    }

    pub fn mark_stale(&mut self, message: impl Into<String>) {
        self.availability = AccountUsageAvailability::Stale;
        self.last_error = Some(SanitizedError {
            code: None,
            message: message.into(),
        });
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RateLimitWindow {
    pub used_percent: MetricValue<Option<f64>>,
    pub remaining_percent: MetricValue<Option<f64>>,
    pub window_duration_minutes: MetricValue<Option<u64>>,
    pub resets_at: MetricValue<Option<DateTime<Utc>>>,
    pub observed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CreditsSnapshot {
    pub has_credits: bool,
    pub unlimited: bool,
    pub balance: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SpendControlLimit {
    pub limit: Option<String>,
    pub remaining_percent: MetricValue<Option<f64>>,
    pub resets_at: MetricValue<Option<DateTime<Utc>>>,
    pub used: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RateLimitResetCredits {
    pub available_count: u64,
    pub earliest_expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RateLimitFreshness {
    Live,
    Fresh,
    Stale,
    Expired,
    Unavailable,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SanitizedError {
    pub code: Option<i64>,
    pub message: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum AccountMode {
    ChatGpt,
    ApiKey,
    SignedOut,
    Unsupported,
    Malformed,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
pub enum AccountMonitorState {
    Disabled,
    Starting,
    Initializing,
    Connected,
    BackingOff,
    Stopping,
    #[default]
    Stopped,
    Failed,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct LifecycleTransitionError {
    pub from: AccountMonitorState,
    pub to: AccountMonitorState,
}

impl AccountMonitorState {
    pub fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Disabled, Self::Stopped)
                | (Self::Stopped, Self::Starting)
                | (Self::Starting, Self::Initializing)
                | (Self::Initializing, Self::Connected)
                | (Self::Initializing, Self::BackingOff)
                | (Self::Initializing, Self::Failed)
                | (Self::Initializing, Self::Stopping)
                | (Self::Connected, Self::BackingOff)
                | (Self::Connected, Self::Stopping)
                | (Self::BackingOff, Self::Starting)
                | (Self::BackingOff, Self::Stopping)
                | (Self::Failed, Self::BackingOff)
                | (Self::Failed, Self::Stopping)
                | (Self::Stopping, Self::Stopped)
                | (Self::Stopped, Self::Stopped)
                | (Self::Stopping, Self::Stopping)
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccountMonitorLifecycle {
    pub state: AccountMonitorState,
}

impl AccountMonitorLifecycle {
    pub fn new(state: AccountMonitorState) -> Self {
        Self { state }
    }

    pub fn transition(
        &mut self,
        next: AccountMonitorState,
    ) -> Result<(), LifecycleTransitionError> {
        if self.state.can_transition_to(next) {
            self.state = next;
            Ok(())
        } else {
            Err(LifecycleTransitionError {
                from: self.state,
                to: next,
            })
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RateLimitAccountSnapshot {
    pub primary: Option<RateLimitWindow>,
    pub secondary: Option<RateLimitWindow>,
    pub reached_type: MetricValue<Option<String>>,
    pub plan_type: MetricValue<Option<String>>,
    pub individual_limit: Option<SpendControlLimit>,
    pub spend_control_reached: MetricValue<Option<bool>>,
    pub credits: Option<CreditsSnapshot>,
    pub reset_credits: Option<RateLimitResetCredits>,
    pub freshness: RateLimitFreshness,
    pub last_successful_refresh: Option<DateTime<Utc>>,
    pub last_error: Option<SanitizedError>,
    pub observed_at: Option<DateTime<Utc>>,
}

impl Default for RateLimitAccountSnapshot {
    fn default() -> Self {
        Self {
            primary: None,
            secondary: None,
            reached_type: MetricValue::default(),
            plan_type: MetricValue::default(),
            individual_limit: None,
            spend_control_reached: MetricValue::default(),
            credits: None,
            reset_credits: None,
            freshness: RateLimitFreshness::Unavailable,
            last_successful_refresh: None,
            last_error: None,
            observed_at: None,
        }
    }
}

pub fn classify_account_response(response: &serde_json::Value) -> AccountMode {
    let Some(account) = response.get("account") else {
        return AccountMode::Malformed;
    };
    let Some(account) = account.as_object() else {
        return if account.is_null() {
            AccountMode::SignedOut
        } else {
            AccountMode::Malformed
        };
    };
    match account.get("type").and_then(|value| value.as_str()) {
        Some("chatgpt") => AccountMode::ChatGpt,
        Some("apiKey") | Some("api_key") | Some("apikey") => AccountMode::ApiKey,
        Some(_) => AccountMode::Unsupported,
        None => AccountMode::Malformed,
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum CodexSurface {
    Cli,
    Desktop,
    Ide,
    Cloud,
    Unknown,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum EventSource {
    RolloutJsonl,
    AppServer,
    LocalState,
    ProcessDiscovery,
    Derived,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum CodexEventKind {
    SessionDiscovered,
    SessionActivated,
    SessionUpdated,
    SessionEnded,
    TurnStarted,
    TurnCompleted,
    ItemStarted,
    ItemCompleted,
    TokenUsageUpdated,
    ContextUpdated,
    CompactionStarted,
    CompactionCompleted,
    RateLimitUpdated,
    ModelUpdated,
    EffortUpdated,
    Warning,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TokenMetrics {
    pub input: MetricValue<Option<u64>>,
    pub cached_input: MetricValue<Option<u64>>,
    pub output: MetricValue<Option<u64>>,
    pub reasoning: MetricValue<Option<u64>>,
    pub total: MetricValue<Option<u64>>,
    pub semantics: TokenSemantics,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReasoningBilling {
    IncludedInOutput,
    Separate,
    Unavailable,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PricingStatus {
    Current,
    Historical,
    UserOverride,
    Unavailable,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ModelPricing {
    pub canonical_model: String,
    pub aliases: Vec<String>,
    pub input_per_million_microunits: u64,
    pub cached_input_per_million_microunits: Option<u64>,
    pub output_per_million_microunits: u64,
    pub reasoning_per_million_microunits: Option<u64>,
    pub reasoning_billing: ReasoningBilling,
    pub effective_from: String,
    pub effective_until: Option<String>,
    pub source_label: String,
    pub source_date: String,
    pub status: PricingStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PricingOverride {
    pub input_per_million: String,
    pub cached_input_per_million: Option<String>,
    pub output_per_million: String,
    pub reasoning_per_million: Option<String>,
    pub reasoning_billing: ReasoningBilling,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct PricingConfig {
    pub enabled: bool,
    pub currency: String,
    pub show_latest_turn: bool,
    pub show_session_total: bool,
    pub show_breakdown: bool,
    pub overrides: BTreeMap<String, PricingOverride>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct ValueConfig {
    pub subscription_monthly_usd: Option<String>,
    pub subscription_label: Option<String>,
    pub subscription_billing_day: Option<u8>,
}

impl Default for PricingConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            currency: "USD".into(),
            show_latest_turn: true,
            show_session_total: true,
            show_breakdown: true,
            overrides: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Money {
    pub currency: String,
    pub microunits: u64,
    pub display: String,
}

impl Money {
    pub fn usd(microunits: u64) -> Self {
        Self {
            currency: "USD".into(),
            microunits,
            display: format!("${}.{:06}", microunits / 1_000_000, microunits % 1_000_000),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum CostUnavailableReason {
    ModelUnavailable,
    PricingUnavailable,
    TokenScopeUnknown,
    TokenSemanticsUnresolved,
    MixedModelHistoryUnavailable,
    CachedPricingUnavailable,
    ReasoningPricingUnavailable,
    InvalidTokenRelationship,
    Disabled,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CostBreakdown {
    pub input: MetricValue<Option<Money>>,
    pub cached_input: MetricValue<Option<Money>>,
    pub output: MetricValue<Option<Money>>,
    pub reasoning: MetricValue<Option<Money>>,
    pub total: MetricValue<Option<Money>>,
    pub pricing_model: Option<String>,
    pub observed_model: Option<String>,
    pub mapping: Option<String>,
    pub pricing_source_date: Option<String>,
    pub pricing_status: Option<PricingStatus>,
    pub unavailable_reason: Option<CostUnavailableReason>,
}

impl Default for CostBreakdown {
    fn default() -> Self {
        Self {
            input: MetricValue::default(),
            cached_input: MetricValue::default(),
            output: MetricValue::default(),
            reasoning: MetricValue::default(),
            total: MetricValue::default(),
            pricing_model: None,
            observed_model: None,
            mapping: None,
            pricing_source_date: None,
            pricing_status: None,
            unavailable_reason: Some(CostUnavailableReason::PricingUnavailable),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CostSummary {
    pub latest_turn: CostBreakdown,
    pub session: CostBreakdown,
    pub unpriced_tokens: u64,
    pub mixed_models: bool,
    pub actual_subscription_charge: String,
}

impl Default for CostSummary {
    fn default() -> Self {
        Self {
            latest_turn: CostBreakdown::default(),
            session: CostBreakdown::default(),
            unpriced_tokens: 0,
            mixed_models: false,
            actual_subscription_charge: "not calculated".into(),
        }
    }
}

pub fn builtin_pricing(model: &str) -> Option<ModelPricing> {
    if model == "gpt-5.6-luna" {
        Some(ModelPricing {
            canonical_model: "gpt-5.6-luna".into(),
            aliases: vec![],
            input_per_million_microunits: 1_000_000,
            cached_input_per_million_microunits: Some(100_000),
            output_per_million_microunits: 6_000_000,
            reasoning_per_million_microunits: None,
            reasoning_billing: ReasoningBilling::IncludedInOutput,
            effective_from: "2026-02-16".into(),
            effective_until: None,
            source_label: "OpenAI API model pricing".into(),
            source_date: "2026-07-16".into(),
            status: PricingStatus::Current,
        })
    } else {
        None
    }
}

fn parse_price_per_million(value: &str) -> Option<u64> {
    let mut parts = value.split('.');
    let whole = parts.next()?.parse::<u64>().ok()?;
    let fraction = parts.next().unwrap_or("");
    if parts.next().is_some() || fraction.len() > 6 || !fraction.chars().all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let micros = fraction.parse::<u64>().unwrap_or(0) * 10_u64.pow(6 - fraction.len() as u32);
    whole.checked_mul(1_000_000)?.checked_add(micros)
}

pub fn resolve_pricing(
    model: &str,
    overrides: &BTreeMap<String, PricingOverride>,
) -> Option<ModelPricing> {
    if let Some(override_price) = overrides.get(model) {
        let input = parse_price_per_million(&override_price.input_per_million)?;
        let cached = match override_price.cached_input_per_million.as_deref() {
            Some(value) => Some(parse_price_per_million(value)?),
            None => None,
        };
        let output = parse_price_per_million(&override_price.output_per_million)?;
        let reasoning = match override_price.reasoning_per_million.as_deref() {
            Some(value) => Some(parse_price_per_million(value)?),
            None => None,
        };
        return Some(ModelPricing {
            canonical_model: model.into(),
            aliases: vec![],
            input_per_million_microunits: input,
            cached_input_per_million_microunits: cached,
            output_per_million_microunits: output,
            reasoning_per_million_microunits: reasoning,
            reasoning_billing: override_price.reasoning_billing,
            effective_from: "user".into(),
            effective_until: None,
            source_label: "User override".into(),
            source_date: "user".into(),
            status: PricingStatus::UserOverride,
        });
    }
    builtin_pricing(model)
}

pub fn validate_pricing_config(config: &PricingConfig) -> Result<(), String> {
    if config.currency != "USD" || config.overrides.len() > 128 {
        return Err("pricing supports USD and at most 128 overrides".into());
    }
    for (model, override_price) in &config.overrides {
        let cached_valid = override_price
            .cached_input_per_million
            .as_deref()
            .is_none_or(|value| parse_price_per_million(value).is_some());
        let reasoning_valid = override_price
            .reasoning_per_million
            .as_deref()
            .is_none_or(|value| parse_price_per_million(value).is_some());
        if model.is_empty()
            || parse_price_per_million(&override_price.input_per_million).is_none()
            || parse_price_per_million(&override_price.output_per_million).is_none()
            || !cached_valid
            || !reasoning_valid
        {
            return Err(format!("invalid pricing override for {model}"));
        }
    }
    Ok(())
}

fn cost_for_tokens(tokens: &TokenMetrics, model: &str, config: &PricingConfig) -> CostBreakdown {
    let mut result = CostBreakdown {
        observed_model: Some(model.into()),
        ..Default::default()
    };
    let Some(pricing) = resolve_pricing(model, &config.overrides) else {
        result.unavailable_reason = Some(CostUnavailableReason::PricingUnavailable);
        return result;
    };
    let Some(input) = tokens.input.value else {
        result.unavailable_reason = Some(CostUnavailableReason::TokenScopeUnknown);
        return result;
    };
    let cached = tokens.cached_input.value.unwrap_or(0);
    if cached > input {
        result.unavailable_reason = Some(CostUnavailableReason::InvalidTokenRelationship);
        return result;
    }
    let uncached = input - cached;
    let Some(input_cost) = money_for(uncached, pricing.input_per_million_microunits) else {
        result.unavailable_reason = Some(CostUnavailableReason::InvalidTokenRelationship);
        return result;
    };
    let cached_cost = match (cached, pricing.cached_input_per_million_microunits) {
        (0, _) => Money::usd(0),
        (_, Some(rate)) => money_for(cached, rate).unwrap_or_else(|| Money::usd(0)),
        (_, None) => {
            result.unavailable_reason = Some(CostUnavailableReason::CachedPricingUnavailable);
            return result;
        }
    };
    let Some(output_tokens) = tokens.output.value else {
        result.unavailable_reason = Some(CostUnavailableReason::TokenScopeUnknown);
        return result;
    };
    let Some(output_cost) = money_for(output_tokens, pricing.output_per_million_microunits) else {
        result.unavailable_reason = Some(CostUnavailableReason::InvalidTokenRelationship);
        return result;
    };
    let reasoning_cost = match pricing.reasoning_billing {
        ReasoningBilling::IncludedInOutput => Money::usd(0),
        ReasoningBilling::Separate => {
            let Some(rate) = pricing.reasoning_per_million_microunits else {
                result.unavailable_reason =
                    Some(CostUnavailableReason::ReasoningPricingUnavailable);
                return result;
            };
            let Some(value) = tokens.reasoning.value.and_then(|v| money_for(v, rate)) else {
                result.unavailable_reason =
                    Some(CostUnavailableReason::ReasoningPricingUnavailable);
                return result;
            };
            value
        }
        ReasoningBilling::Unavailable => Money::usd(0),
    };
    let total = input_cost
        .microunits
        .saturating_add(cached_cost.microunits)
        .saturating_add(output_cost.microunits)
        .saturating_add(reasoning_cost.microunits);
    result.input = exact_money(input_cost);
    result.cached_input = exact_money(cached_cost);
    result.output = exact_money(output_cost);
    result.reasoning = derived_money(reasoning_cost);
    result.total = derived_money(Money::usd(total));
    result.pricing_model = Some(pricing.canonical_model);
    result.mapping = Some(
        if model == result.pricing_model.as_deref().unwrap_or_default() {
            "canonical"
        } else {
            "verified alias"
        }
        .into(),
    );
    result.pricing_source_date = Some(pricing.source_date);
    result.pricing_status = Some(pricing.status);
    result.unavailable_reason = None;
    result
}

fn money_for(tokens: u64, per_million: u64) -> Option<Money> {
    u64::try_from((u128::from(tokens) * u128::from(per_million) + 500_000) / 1_000_000)
        .ok()
        .map(Money::usd)
}
fn exact_money(value: Money) -> MetricValue<Option<Money>> {
    MetricValue {
        value: Some(value),
        quality: MetricQuality::Exact,
    }
}
fn derived_money(value: Money) -> MetricValue<Option<Money>> {
    MetricValue {
        value: Some(value),
        quality: MetricQuality::Derived,
    }
}

pub fn calculate_costs(
    latest: &TokenMetrics,
    cumulative: &TokenMetrics,
    model: Option<&str>,
    config: &PricingConfig,
    mixed_models: bool,
) -> CostSummary {
    let mut summary = CostSummary {
        actual_subscription_charge: "not calculated".into(),
        mixed_models,
        ..Default::default()
    };
    if !config.enabled {
        summary.latest_turn.unavailable_reason = Some(CostUnavailableReason::Disabled);
        summary.session.unavailable_reason = Some(CostUnavailableReason::Disabled);
        return summary;
    }
    let Some(model) = model else {
        summary.latest_turn.unavailable_reason = Some(CostUnavailableReason::ModelUnavailable);
        summary.session.unavailable_reason = Some(CostUnavailableReason::ModelUnavailable);
        return summary;
    };
    summary.latest_turn = if latest.semantics == TokenSemantics::TurnLocal {
        cost_for_tokens(latest, model, config)
    } else {
        CostBreakdown {
            observed_model: Some(model.into()),
            unavailable_reason: Some(CostUnavailableReason::TokenScopeUnknown),
            ..Default::default()
        }
    };
    summary.session = if mixed_models {
        CostBreakdown {
            observed_model: Some(model.into()),
            unavailable_reason: Some(CostUnavailableReason::MixedModelHistoryUnavailable),
            ..Default::default()
        }
    } else if cumulative.semantics == TokenSemantics::Cumulative {
        cost_for_tokens(cumulative, model, config)
    } else {
        CostBreakdown {
            observed_model: Some(model.into()),
            unavailable_reason: Some(CostUnavailableReason::TokenScopeUnknown),
            ..Default::default()
        }
    };
    summary.unpriced_tokens = if summary.session.total.value.is_none() {
        cumulative.total.value.unwrap_or(0)
    } else {
        0
    };
    summary
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum TokenSemantics {
    Cumulative,
    TurnLocal,
    Unknown,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum TokenScope {
    Turn,
    SessionCumulative,
    ActiveContext,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MetricValue<T> {
    pub value: T,
    pub quality: MetricQuality,
}

impl<T: Default> Default for MetricValue<T> {
    fn default() -> Self {
        Self {
            value: T::default(),
            quality: MetricQuality::Unavailable,
        }
    }
}

impl Default for TokenMetrics {
    fn default() -> Self {
        Self {
            input: MetricValue::default(),
            cached_input: MetricValue::default(),
            output: MetricValue::default(),
            reasoning: MetricValue::default(),
            total: MetricValue::default(),
            semantics: TokenSemantics::Unknown,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CodexEvent {
    pub timestamp: DateTime<Utc>,
    pub session_id: String,
    pub surface: CodexSurface,
    pub kind: CodexEventKind,
    pub source: EventSource,
    pub quality: MetricQuality,
    pub metadata: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProjectIdentity {
    pub display_name: Option<String>,
    pub path: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionSummary {
    pub session_id: String,
    pub last_modified: DateTime<Utc>,
    pub rollout_path: Option<PathBuf>,
    pub project: ProjectIdentity,
    pub active: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum SessionStatus {
    Discovering,
    Idle,
    Thinking,
    Generating,
    RunningCommand,
    UsingTool,
    WaitingForApproval,
    Compacting,
    Completed,
    Disconnected,
    Unknown,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CaptureState {
    Waiting,
    CodexDetected,
    Attached,
    Capturing,
    Idle,
    Offline,
    Error,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum ActivityClass {
    Active,
    RecentlyActive,
    Idle,
    Stale,
}

/// A file timestamp is evidence of recent activity, not proof of a live process.
pub fn activity_class(last_activity: Option<DateTime<Utc>>, now: DateTime<Utc>) -> ActivityClass {
    let Some(last) = last_activity else {
        return ActivityClass::Stale;
    };
    let age = (now - last).to_std().unwrap_or_default();
    if age <= std::time::Duration::from_secs(5 * 60) {
        ActivityClass::Active
    } else if age <= std::time::Duration::from_secs(15 * 60) {
        ActivityClass::RecentlyActive
    } else {
        ActivityClass::Stale
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ActivitySummary {
    pub label: String,
    pub at: DateTime<Utc>,
    pub quality: MetricQuality,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct DurationValue {
    pub milliseconds: u64,
}

impl DurationValue {
    pub fn between(start: DateTime<Utc>, end: DateTime<Utc>) -> Option<Self> {
        (end - start)
            .to_std()
            .ok()
            .and_then(|duration| u64::try_from(duration.as_millis()).ok())
            .map(|milliseconds| Self { milliseconds })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct TimingMetric {
    pub duration: MetricValue<Option<DurationValue>>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum OperationKind {
    Model,
    Command,
    Tool,
    Mcp,
    WebSearch,
    ApprovalWait,
    UserWait,
    Compaction,
    Unknown,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum OperationStatus {
    Running,
    Completed,
    Failed,
    Cancelled,
    TimedOut,
    Disconnected,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OperationTiming {
    pub operation_id: String,
    pub operation_kind: OperationKind,
    pub status: OperationStatus,
    pub started_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
    pub duration: MetricValue<Option<DurationValue>>,
    pub parent_turn_id: Option<String>,
    pub display_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TimingInterval {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub category: OperationKind,
    pub operation_id: Option<String>,
    pub parent_id: Option<String>,
    pub quality: MetricQuality,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct IntervalLedger {
    pub intervals: VecDeque<TimingInterval>,
    pub max_intervals: usize,
}

impl Default for IntervalLedger {
    fn default() -> Self {
        Self::new(200)
    }
}

impl IntervalLedger {
    pub fn new(max_intervals: usize) -> Self {
        Self {
            intervals: VecDeque::new(),
            max_intervals: max_intervals.max(1),
        }
    }

    pub fn insert(&mut self, interval: TimingInterval) -> bool {
        if interval.end < interval.start
            || self.intervals.iter().any(|existing| existing == &interval)
        {
            return false;
        }
        self.intervals.push_back(interval);
        while self.intervals.len() > self.max_intervals {
            self.intervals.pop_front();
        }
        true
    }

    pub fn clipped(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> Vec<TimingInterval> {
        self.intervals
            .iter()
            .filter_map(|item| {
                let clipped_start = item.start.max(start);
                let clipped_end = item.end.min(end);
                (clipped_end >= clipped_start).then(|| TimingInterval {
                    start: clipped_start,
                    end: clipped_end,
                    ..item.clone()
                })
            })
            .collect()
    }

    pub fn category_union_millis(
        &self,
        category: OperationKind,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> u64 {
        let intervals = self
            .clipped(start, end)
            .into_iter()
            .filter(|i| i.category == category)
            .filter_map(|i| {
                Some((
                    u64::try_from((i.start - start).num_milliseconds()).ok()?,
                    u64::try_from((i.end - start).num_milliseconds()).ok()?,
                ))
            })
            .collect::<Vec<_>>();
        union_duration_millis(&intervals)
    }

    pub fn overall_union_millis(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> u64 {
        let intervals = self
            .clipped(start, end)
            .into_iter()
            .filter_map(|i| {
                Some((
                    u64::try_from((i.start - start).num_milliseconds()).ok()?,
                    u64::try_from((i.end - start).num_milliseconds()).ok()?,
                ))
            })
            .collect::<Vec<_>>();
        union_duration_millis(&intervals)
    }

    pub fn overlap_millis(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> u64 {
        let raw = self
            .clipped(start, end)
            .iter()
            .filter_map(|i| DurationValue::between(i.start, i.end).map(|d| d.milliseconds))
            .sum::<u64>();
        raw.saturating_sub(self.overall_union_millis(start, end))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct TurnTiming {
    pub turn_id: Option<String>,
    pub model: MetricValue<Option<String>>,
    pub total: TimingMetric,
    pub model_active: TimingMetric,
    pub first_model_event_latency: MetricValue<Option<DurationValue>>,
    pub command_time: MetricValue<Option<DurationValue>>,
    pub tool_time: MetricValue<Option<DurationValue>>,
    pub mcp_time: MetricValue<Option<DurationValue>>,
    pub web_search_time: MetricValue<Option<DurationValue>>,
    pub approval_wait_time: MetricValue<Option<DurationValue>>,
    pub user_wait_time: MetricValue<Option<DurationValue>>,
    pub idle_time: MetricValue<Option<DurationValue>>,
    pub effective_output_tokens_per_second: MetricValue<Option<f64>>,
    pub true_generation_tokens_per_second: MetricValue<Option<f64>>,
    pub unique_command_time: MetricValue<Option<DurationValue>>,
    pub unique_tool_time: MetricValue<Option<DurationValue>>,
    pub unique_mcp_time: MetricValue<Option<DurationValue>>,
    pub unique_web_search_time: MetricValue<Option<DurationValue>>,
    pub unique_approval_wait_time: MetricValue<Option<DurationValue>>,
    pub unique_user_wait_time: MetricValue<Option<DurationValue>>,
    pub overall_busy_time: MetricValue<Option<DurationValue>>,
    pub unaccounted_time: MetricValue<Option<DurationValue>>,
    pub overlap_time: MetricValue<Option<DurationValue>>,
    pub overlap_ratio: MetricValue<Option<f64>>,
    pub timing_completeness_ratio: MetricValue<Option<f64>>,
    pub effective_throughput_unavailable_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct TimingSummary {
    pub current_turn: Option<TurnTiming>,
    pub latest_completed_turn: Option<TurnTiming>,
    pub active_operations: Vec<OperationTiming>,
    pub recent_turns: Vec<TurnTiming>,
    pub recent_operations: Vec<OperationTiming>,
    pub completed_turns: u64,
    pub incomplete_turns: u64,
    pub unmatched_turn_completions: u64,
    pub unmatched_operation_completions: u64,
    pub cumulative_turn_time: MetricValue<Option<DurationValue>>,
    pub mean_turn_time: MetricValue<Option<DurationValue>>,
    pub median_turn_time: MetricValue<Option<DurationValue>>,
    pub cumulative_command_time: MetricValue<Option<DurationValue>>,
    pub cumulative_tool_time: MetricValue<Option<DurationValue>>,
    pub cumulative_mcp_time: MetricValue<Option<DurationValue>>,
    pub cumulative_approval_wait_time: MetricValue<Option<DurationValue>>,
    pub ledger: IntervalLedger,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TimingConfig {
    pub enabled: bool,
    pub max_recent_turns: usize,
    pub max_recent_operations: usize,
    pub active_elapsed_refresh_seconds: u64,
    pub incomplete_operation_timeout_minutes: u64,
    pub show_sanitized_command_names: bool,
    pub show_sanitized_tool_names: bool,
    pub effective_throughput_enabled: bool,
}

pub fn union_duration_millis(intervals: &[(u64, u64)]) -> u64 {
    let mut sorted: Vec<(u64, u64)> = intervals
        .iter()
        .copied()
        .filter(|(start, end)| end >= start)
        .collect();
    sorted.sort_unstable();
    let mut total = 0_u64;
    let mut current: Option<(u64, u64)> = None;
    for (start, end) in sorted {
        let Some((current_start, current_end)) = current else {
            current = Some((start, end));
            continue;
        };
        if start <= current_end {
            current = Some((current_start, current_end.max(end)));
        } else {
            total = total.saturating_add(current_end.saturating_sub(current_start));
            current = Some((start, end));
        }
    }
    if let Some((start, end)) = current {
        total.saturating_add(end.saturating_sub(start))
    } else {
        total
    }
}

impl Default for TimingConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_recent_turns: 50,
            max_recent_operations: 200,
            active_elapsed_refresh_seconds: 5,
            incomplete_operation_timeout_minutes: 30,
            show_sanitized_command_names: true,
            show_sanitized_tool_names: true,
            effective_throughput_enabled: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContextMetrics {
    pub used_tokens: MetricValue<Option<u64>>,
    pub capacity_tokens: MetricValue<Option<u64>>,
    pub remaining_tokens: MetricValue<Option<u64>>,
    pub utilization_ratio: MetricValue<Option<f64>>,
    pub last_updated_at: Option<DateTime<Utc>>,
    pub unavailable_reason: Option<String>,
}

impl Default for ContextMetrics {
    fn default() -> Self {
        Self {
            used_tokens: MetricValue::default(),
            capacity_tokens: MetricValue::default(),
            remaining_tokens: MetricValue::default(),
            utilization_ratio: MetricValue::default(),
            last_updated_at: None,
            unavailable_reason: Some("no verified active-context source".into()),
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum ContextSampleCause {
    TurnCompleted,
    TokenUsageUpdate,
    CompactionObserved,
    ModelChanged,
    SessionResumed,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContextSample {
    pub timestamp: DateTime<Utc>,
    pub used_tokens: u64,
    pub capacity_tokens: Option<u64>,
    pub quality: MetricQuality,
    pub cause: ContextSampleCause,
    pub model: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct GrowthMetrics {
    pub latest_growth: MetricValue<Option<i64>>,
    pub recent_mean: MetricValue<Option<f64>>,
    pub recent_median: MetricValue<Option<f64>>,
    pub observed_min: MetricValue<Option<i64>>,
    pub observed_max: MetricValue<Option<i64>>,
    pub sample_count: MetricValue<u64>,
}

impl Default for GrowthMetrics {
    fn default() -> Self {
        Self {
            latest_growth: MetricValue::default(),
            recent_mean: MetricValue::default(),
            recent_median: MetricValue::default(),
            observed_min: MetricValue::default(),
            observed_max: MetricValue::default(),
            sample_count: MetricValue {
                value: 0,
                quality: MetricQuality::Derived,
            },
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CompactionForecast {
    pub min_turns: u64,
    pub max_turns: u64,
    pub sample_count: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum CompactionTrigger {
    ExplicitEvent,
    ObservedContextDrop,
    SessionResume,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CompactionEvent {
    pub timestamp: DateTime<Utc>,
    pub before_tokens: MetricValue<Option<u64>>,
    pub after_tokens: MetricValue<Option<u64>>,
    pub reclaimed_tokens: MetricValue<Option<u64>>,
    pub trigger: CompactionTrigger,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionSnapshot {
    pub session_id: String,
    pub surface: CodexSurface,
    pub project: ProjectIdentity,
    pub model: MetricValue<Option<String>>,
    #[serde(skip)]
    pub model_updated_at: Option<DateTime<Utc>>,
    pub reasoning_effort: MetricValue<Option<String>>,
    #[serde(skip)]
    pub effort_updated_at: Option<DateTime<Utc>>,
    pub status: SessionStatus,
    pub started_at: Option<DateTime<Utc>>,
    pub last_activity_at: Option<DateTime<Utc>>,
    pub duration_seconds: Option<u64>,
    pub tokens: TokenMetrics,
    #[serde(skip)]
    pub tokens_updated_at: Option<DateTime<Utc>>,
    pub latest_turn_tokens: TokenMetrics,
    #[serde(skip)]
    pub latest_turn_tokens_updated_at: Option<DateTime<Utc>>,
    pub context: ContextMetrics,
    pub context_history: Vec<ContextSample>,
    pub growth: GrowthMetrics,
    pub forecast: MetricValue<Option<CompactionForecast>>,
    pub compaction_history: Vec<CompactionEvent>,
    pub compaction_count: MetricValue<u64>,
    pub latest_activity: Option<ActivitySummary>,
    pub timing: TimingSummary,
    pub cost: CostSummary,
    pub source_capabilities: Capabilities,
    pub last_compaction_at: Option<DateTime<Utc>>,
    #[serde(skip)]
    pub capacity_overrides: BTreeMap<String, u64>,
    #[serde(skip)]
    pub pricing_model_epoch: Option<String>,
    #[serde(skip)]
    pub pricing_mixed_models: bool,
}

impl SessionSnapshot {
    pub fn new(summary: &SessionSummary, capabilities: Capabilities) -> Self {
        Self::new_with_overrides(summary, capabilities, BTreeMap::new())
    }

    pub fn new_with_overrides(
        summary: &SessionSummary,
        capabilities: Capabilities,
        capacity_overrides: BTreeMap<String, u64>,
    ) -> Self {
        Self {
            session_id: summary.session_id.clone(),
            surface: CodexSurface::Cli,
            project: summary.project.clone(),
            model: MetricValue::default(),
            model_updated_at: None,
            reasoning_effort: MetricValue::default(),
            effort_updated_at: None,
            status: SessionStatus::Discovering,
            started_at: None,
            last_activity_at: Some(summary.last_modified),
            duration_seconds: None,
            tokens: TokenMetrics::default(),
            tokens_updated_at: None,
            latest_turn_tokens: TokenMetrics::default(),
            latest_turn_tokens_updated_at: None,
            context: ContextMetrics::default(),
            context_history: Vec::new(),
            growth: GrowthMetrics::default(),
            forecast: MetricValue::default(),
            compaction_history: Vec::new(),
            compaction_count: MetricValue {
                value: 0,
                quality: MetricQuality::Exact,
            },
            latest_activity: None,
            timing: TimingSummary::default(),
            cost: CostSummary::default(),
            source_capabilities: capabilities,
            last_compaction_at: None,
            capacity_overrides,
            pricing_model_epoch: None,
            pricing_mixed_models: false,
        }
    }
}

pub fn reduce_event(snapshot: &mut SessionSnapshot, event: &CodexEvent) -> bool {
    reduce_event_with_config(snapshot, event, &ContextConfig::default())
}

pub fn reduce_event_with_config(
    snapshot: &mut SessionSnapshot,
    event: &CodexEvent,
    config: &ContextConfig,
) -> bool {
    reduce_event_with_pricing(
        snapshot,
        event,
        config,
        &TimingConfig::default(),
        &PricingConfig::default(),
    )
}

pub fn reduce_event_with_timing(
    snapshot: &mut SessionSnapshot,
    event: &CodexEvent,
    config: &ContextConfig,
    timing_config: &TimingConfig,
) -> bool {
    reduce_event_with_pricing(
        snapshot,
        event,
        config,
        timing_config,
        &PricingConfig::default(),
    )
}

pub fn reduce_event_with_pricing(
    snapshot: &mut SessionSnapshot,
    event: &CodexEvent,
    config: &ContextConfig,
    timing_config: &TimingConfig,
    pricing_config: &PricingConfig,
) -> bool {
    if snapshot.session_id != event.session_id {
        return false;
    }
    let before = snapshot.clone();
    let at = event.timestamp;
    if snapshot.started_at.is_none() {
        snapshot.started_at = Some(at);
    }
    let activity_is_new = snapshot
        .last_activity_at
        .is_none_or(|previous| at >= previous);
    if snapshot.project.display_name.is_none() {
        if let Some(name) = find_field(&event.metadata, &["project_name", "project"])
            .and_then(|value| value.as_str())
            .map(sanitized_project_name)
            .filter(|name| !name.is_empty())
        {
            snapshot.project.display_name = Some(name);
        }
    }
    if activity_is_new {
        snapshot.last_activity_at = Some(at);
    }
    if let Some(model) = metadata_string(&event.metadata, &["model", "model_id"])
        .filter(|model| valid_model_id(model))
    {
        let model = crate::value::PricingRegistry::canonicalize(&model).unwrap_or(model);
        let previous = snapshot.model.value.clone();
        if snapshot
            .model_updated_at
            .is_none_or(|previous_at| at >= previous_at)
        {
            update_string_metric(
                &mut snapshot.model,
                &serde_json::json!({"model": model}),
                "model",
                event.quality,
            );
            snapshot.model_updated_at = Some(at);
            if previous.as_deref() != Some(model.as_str()) {
                if previous.is_some() {
                    snapshot.pricing_mixed_models = true;
                }
                snapshot.pricing_model_epoch = Some(model.clone());
                invalidate_context_for_model_change(snapshot);
                apply_capacity_override(snapshot);
            }
        }
        if let Some(turn) = snapshot.timing.current_turn.as_mut() {
            turn.model = MetricValue {
                value: Some(model),
                quality: event.quality,
            };
        }
    }
    let label = match event.kind {
        CodexEventKind::SessionDiscovered => "session discovered",
        CodexEventKind::SessionActivated => {
            snapshot.status = SessionStatus::Idle;
            "session activated"
        }
        CodexEventKind::TurnStarted => {
            snapshot.status = SessionStatus::Thinking;
            "turn started"
        }
        CodexEventKind::TurnCompleted => {
            snapshot.status = SessionStatus::Idle;
            "turn completed"
        }
        CodexEventKind::ItemStarted => {
            snapshot.status = item_status(&event.metadata);
            "item started"
        }
        CodexEventKind::ItemCompleted => {
            snapshot.status = SessionStatus::Idle;
            "item completed"
        }
        CodexEventKind::CompactionStarted => {
            snapshot.status = SessionStatus::Compacting;
            "compaction started"
        }
        CodexEventKind::CompactionCompleted => {
            snapshot.status = SessionStatus::Idle;
            "compaction completed"
        }
        CodexEventKind::SessionEnded => {
            snapshot.status = SessionStatus::Completed;
            "session ended"
        }
        CodexEventKind::ModelUpdated => {
            if snapshot
                .model_updated_at
                .is_none_or(|previous| at >= previous)
            {
                let previous_model = snapshot.model.value.clone();
                update_string_metric(&mut snapshot.model, &event.metadata, "model", event.quality);
                snapshot.model_updated_at = Some(at);
                if snapshot.model.value != previous_model {
                    if snapshot.pricing_model_epoch.is_some()
                        && snapshot.cost.session.total.value.is_some()
                    {
                        snapshot.pricing_mixed_models = true;
                    }
                    snapshot.pricing_model_epoch = snapshot.model.value.clone();
                    invalidate_context_for_model_change(snapshot);
                    apply_capacity_override(snapshot);
                }
            }
            "model updated"
        }
        CodexEventKind::EffortUpdated => {
            if snapshot
                .effort_updated_at
                .is_none_or(|previous| at >= previous)
            {
                update_string_metric(
                    &mut snapshot.reasoning_effort,
                    &event.metadata,
                    "reasoning_effort",
                    event.quality,
                );
                snapshot.effort_updated_at = Some(at);
            }
            "effort updated"
        }
        CodexEventKind::TokenUsageUpdated => {
            apply_token_event(snapshot, &event.metadata, at, event.quality, config);
            "token usage updated"
        }
        CodexEventKind::SessionUpdated
        | CodexEventKind::ContextUpdated
        | CodexEventKind::RateLimitUpdated
        | CodexEventKind::Warning => "session updated",
    };
    if matches!(event.kind, CodexEventKind::ContextUpdated) {
        apply_context_update(
            snapshot,
            &event.metadata,
            at,
            ContextSampleCause::Unknown,
            config,
        );
    }
    if matches!(event.kind, CodexEventKind::TurnCompleted) {
        add_context_sample(snapshot, at, ContextSampleCause::TurnCompleted, config);
    }
    if matches!(event.kind, CodexEventKind::CompactionCompleted) {
        apply_compaction(snapshot, &event.metadata, at, config);
    }
    if timing_config.enabled {
        reduce_timing_event(snapshot, event, timing_config);
    }
    if activity_is_new {
        snapshot.latest_activity = Some(ActivitySummary {
            label: label.to_owned(),
            at,
            quality: event.quality,
        });
    }
    snapshot.cost = calculate_costs(
        &snapshot.latest_turn_tokens,
        &snapshot.tokens,
        snapshot.model.value.as_deref(),
        pricing_config,
        snapshot.pricing_mixed_models,
    );
    *snapshot != before
}

pub fn disconnect_session_timing(
    snapshot: &mut SessionSnapshot,
    at: DateTime<Utc>,
    config: &TimingConfig,
) {
    disconnect_timing(snapshot, at, config);
}

fn item_status(metadata: &serde_json::Value) -> SessionStatus {
    match metadata
        .get("item_type")
        .and_then(|v| v.as_str())
        .or_else(|| metadata.get("tool").and_then(|v| v.as_str()))
    {
        Some(value) if value.contains("command") => SessionStatus::RunningCommand,
        Some(value) if value.contains("approval") => SessionStatus::WaitingForApproval,
        Some(value) if value.contains("user") || value.contains("input") => {
            SessionStatus::WaitingForApproval
        }
        Some(value) if value.contains("mcp") || value.contains("search") => {
            SessionStatus::UsingTool
        }
        Some(_) => SessionStatus::UsingTool,
        None => SessionStatus::Generating,
    }
}

fn reduce_timing_event(snapshot: &mut SessionSnapshot, event: &CodexEvent, config: &TimingConfig) {
    match event.kind {
        CodexEventKind::TurnStarted => start_turn(snapshot, event),
        CodexEventKind::TurnCompleted => complete_turn(snapshot, event, config),
        CodexEventKind::ItemStarted => start_operation(snapshot, event, config),
        CodexEventKind::ItemCompleted => complete_operation(snapshot, event, config),
        CodexEventKind::SessionEnded => disconnect_timing(snapshot, event.timestamp, config),
        _ => {}
    }
}

fn start_turn(snapshot: &mut SessionSnapshot, event: &CodexEvent) {
    let turn_id = metadata_string(&event.metadata, &["turn_id", "id"]);
    if snapshot.timing.current_turn.is_some() {
        snapshot.timing.incomplete_turns = snapshot.timing.incomplete_turns.saturating_add(1);
        snapshot.timing.active_operations.clear();
    }
    let mut timing = TurnTiming {
        turn_id,
        model: MetricValue {
            value: metadata_string(&event.metadata, &["model", "model_id"])
                .and_then(|model| {
                    crate::value::PricingRegistry::canonicalize(&model).or(Some(model))
                })
                .or_else(|| snapshot.model.value.clone()),
            quality: event.quality,
        },
        ..Default::default()
    };
    timing.total.started_at = Some(event.timestamp);
    timing.total.duration.quality = event.quality;
    snapshot.timing.current_turn = Some(timing);
}

fn complete_turn(snapshot: &mut SessionSnapshot, event: &CodexEvent, config: &TimingConfig) {
    let Some(mut turn) = snapshot.timing.current_turn.take() else {
        snapshot.timing.unmatched_turn_completions =
            snapshot.timing.unmatched_turn_completions.saturating_add(1);
        return;
    };
    let event_turn_id = metadata_string(&event.metadata, &["turn_id", "id"]);
    if turn.turn_id.is_some() && event_turn_id.is_some() && turn.turn_id != event_turn_id {
        snapshot.timing.unmatched_turn_completions =
            snapshot.timing.unmatched_turn_completions.saturating_add(1);
        snapshot.timing.current_turn = Some(turn);
        return;
    }
    turn.total.completed_at = Some(event.timestamp);
    if let Some(start) = turn.total.started_at {
        if let Some(duration) = DurationValue::between(start, event.timestamp) {
            turn.total.duration = MetricValue {
                value: Some(duration),
                quality: event.quality,
            };
        }
    }
    if let Some(duration) = metadata_u64(&event.metadata, "duration_ms") {
        turn.total.duration = MetricValue {
            value: Some(DurationValue {
                milliseconds: duration,
            }),
            quality: MetricQuality::Exact,
        };
    }
    if let Some(first_model) = metadata_u64(&event.metadata, "time_to_first_token_ms") {
        turn.first_model_event_latency = MetricValue {
            value: Some(DurationValue {
                milliseconds: first_model,
            }),
            quality: MetricQuality::Exact,
        };
    }
    if config.effective_throughput_enabled {
        if let (Some(output), Some(model_duration)) = (
            snapshot.latest_turn_tokens.output.value,
            turn.model_active.duration.value,
        ) {
            if model_duration.milliseconds > 0 {
                turn.effective_output_tokens_per_second = MetricValue {
                    value: Some(output as f64 / (model_duration.milliseconds as f64 / 1000.0)),
                    quality: MetricQuality::Derived,
                };
            }
        } else {
            turn.effective_throughput_unavailable_reason = Some(
                if snapshot.latest_turn_tokens.output.value.is_none() {
                    "output token count unavailable"
                } else {
                    "verified output interval unavailable"
                }
                .into(),
            );
        }
    }
    if let (Some(start), Some(end)) = (turn.total.started_at, turn.total.completed_at) {
        let overall = snapshot.timing.ledger.overall_union_millis(start, end);
        let total = turn.total.duration.value.map(|v| v.milliseconds);
        turn.overall_busy_time = derived_duration(overall);
        turn.overlap_time = derived_duration(snapshot.timing.ledger.overlap_millis(start, end));
        if let Some(total) = total.filter(|value| *value > 0) {
            turn.unaccounted_time = derived_duration(total.saturating_sub(overall));
            turn.overlap_ratio =
                derived_ratio(snapshot.timing.ledger.overlap_millis(start, end), total);
            turn.timing_completeness_ratio = derived_ratio(overall, total);
        }
        for (kind, target) in [
            (OperationKind::Command, &mut turn.unique_command_time),
            (OperationKind::Tool, &mut turn.unique_tool_time),
            (OperationKind::Mcp, &mut turn.unique_mcp_time),
            (OperationKind::WebSearch, &mut turn.unique_web_search_time),
            (
                OperationKind::ApprovalWait,
                &mut turn.unique_approval_wait_time,
            ),
            (OperationKind::UserWait, &mut turn.unique_user_wait_time),
        ] {
            *target = derived_duration(
                snapshot
                    .timing
                    .ledger
                    .category_union_millis(kind, start, end),
            );
        }
    }
    snapshot.timing.completed_turns = snapshot.timing.completed_turns.saturating_add(1);
    if let Some(duration) = turn.total.duration.value {
        add_duration_metric(&mut snapshot.timing.cumulative_turn_time, duration);
    }
    snapshot.timing.latest_completed_turn = Some(turn.clone());
    snapshot.timing.recent_turns.push(turn);
    trim_vec(&mut snapshot.timing.recent_turns, config.max_recent_turns);
    update_turn_distribution(&mut snapshot.timing);
    snapshot.timing.active_operations.clear();
}

fn start_operation(snapshot: &mut SessionSnapshot, event: &CodexEvent, config: &TimingConfig) {
    let kind = operation_kind(&event.metadata);
    let operation_id = operation_id(&event.metadata, kind, event.timestamp);
    if snapshot
        .timing
        .active_operations
        .iter()
        .any(|operation| operation.operation_id == operation_id)
    {
        return;
    }
    let parent_turn_id = snapshot
        .timing
        .current_turn
        .as_ref()
        .and_then(|turn| turn.turn_id.clone());
    snapshot.timing.active_operations.push(OperationTiming {
        operation_id,
        operation_kind: kind,
        status: OperationStatus::Running,
        started_at: event.timestamp,
        completed_at: None,
        duration: MetricValue {
            value: None,
            quality: event.quality,
        },
        parent_turn_id,
        display_name: sanitized_operation_name(&event.metadata, config),
    });
    if kind == OperationKind::Model {
        if let Some(turn) = snapshot.timing.current_turn.as_mut() {
            if turn.first_model_event_latency.value.is_none() {
                if let Some(start) = turn.total.started_at {
                    turn.first_model_event_latency = MetricValue {
                        value: DurationValue::between(start, event.timestamp),
                        quality: event.quality,
                    };
                }
            }
        }
    }
}

fn complete_operation(snapshot: &mut SessionSnapshot, event: &CodexEvent, config: &TimingConfig) {
    let id = operation_id(
        &event.metadata,
        operation_kind(&event.metadata),
        event.timestamp,
    );
    let Some(index) = snapshot
        .timing
        .active_operations
        .iter()
        .position(|operation| operation.operation_id == id)
    else {
        snapshot.timing.unmatched_operation_completions = snapshot
            .timing
            .unmatched_operation_completions
            .saturating_add(1);
        return;
    };
    let mut operation = snapshot.timing.active_operations.remove(index);
    operation.completed_at = Some(event.timestamp);
    operation.status = operation_status(&event.metadata);
    operation.duration = if let Some(milliseconds) = metadata_u64(&event.metadata, "duration_ms") {
        MetricValue {
            value: Some(DurationValue { milliseconds }),
            quality: MetricQuality::Exact,
        }
    } else {
        MetricValue {
            value: DurationValue::between(operation.started_at, event.timestamp),
            quality: event.quality,
        }
    };
    if let Some(turn) = snapshot.timing.current_turn.as_mut() {
        apply_operation_to_turn(turn, &operation);
    }
    if let Some(duration) = operation.duration.value {
        snapshot.timing.ledger.insert(TimingInterval {
            start: operation.started_at,
            end: operation.completed_at.unwrap_or(operation.started_at),
            category: operation.operation_kind,
            operation_id: Some(operation.operation_id.clone()),
            parent_id: operation.parent_turn_id.clone(),
            quality: operation.duration.quality,
        });
        match operation.operation_kind {
            OperationKind::Command => {
                add_duration_metric(&mut snapshot.timing.cumulative_command_time, duration)
            }
            OperationKind::Tool => {
                add_duration_metric(&mut snapshot.timing.cumulative_tool_time, duration)
            }
            OperationKind::Mcp => {
                add_duration_metric(&mut snapshot.timing.cumulative_mcp_time, duration)
            }
            OperationKind::ApprovalWait => {
                add_duration_metric(&mut snapshot.timing.cumulative_approval_wait_time, duration)
            }
            _ => {}
        }
    }
    snapshot.timing.recent_operations.push(operation);
    trim_vec(
        &mut snapshot.timing.recent_operations,
        config.max_recent_operations,
    );
}

fn derived_duration(milliseconds: u64) -> MetricValue<Option<DurationValue>> {
    MetricValue {
        value: Some(DurationValue { milliseconds }),
        quality: MetricQuality::Derived,
    }
}

fn derived_ratio(numerator: u64, denominator: u64) -> MetricValue<Option<f64>> {
    MetricValue {
        value: Some(numerator as f64 / denominator as f64),
        quality: MetricQuality::Derived,
    }
}

fn disconnect_timing(snapshot: &mut SessionSnapshot, at: DateTime<Utc>, config: &TimingConfig) {
    for mut operation in snapshot.timing.active_operations.drain(..) {
        operation.status = OperationStatus::Disconnected;
        operation.completed_at = Some(at);
        snapshot.timing.recent_operations.push(operation);
    }
    trim_vec(
        &mut snapshot.timing.recent_operations,
        config.max_recent_operations,
    );
    if snapshot.timing.current_turn.take().is_some() {
        snapshot.timing.incomplete_turns = snapshot.timing.incomplete_turns.saturating_add(1);
    }
}

fn apply_operation_to_turn(turn: &mut TurnTiming, operation: &OperationTiming) {
    let Some(duration) = operation.duration.value else {
        return;
    };
    let metric = match operation.operation_kind {
        OperationKind::Model => &mut turn.model_active,
        OperationKind::Command => return add_duration_metric(&mut turn.command_time, duration),
        OperationKind::Tool => return add_duration_value(&mut turn.tool_time, duration),
        OperationKind::Mcp => return add_duration_value(&mut turn.mcp_time, duration),
        OperationKind::WebSearch => return add_duration_value(&mut turn.web_search_time, duration),
        OperationKind::ApprovalWait => {
            return add_duration_value(&mut turn.approval_wait_time, duration);
        }
        OperationKind::UserWait => return add_duration_value(&mut turn.user_wait_time, duration),
        _ => return,
    };
    metric.duration = MetricValue {
        value: Some(duration),
        quality: operation.duration.quality,
    };
    metric.started_at = Some(operation.started_at);
    metric.completed_at = operation.completed_at;
}

fn add_duration_value(metric: &mut MetricValue<Option<DurationValue>>, value: DurationValue) {
    add_duration_metric(metric, value);
}

fn add_duration_metric(metric: &mut MetricValue<Option<DurationValue>>, value: DurationValue) {
    let total = metric.value.map_or(value.milliseconds, |previous| {
        previous.milliseconds.saturating_add(value.milliseconds)
    });
    metric.value = Some(DurationValue {
        milliseconds: total,
    });
    metric.quality = MetricQuality::Derived;
}

fn update_turn_distribution(summary: &mut TimingSummary) {
    let mut durations: Vec<u64> = summary
        .recent_turns
        .iter()
        .filter_map(|turn| turn.total.duration.value.map(|value| value.milliseconds))
        .collect();
    if durations.is_empty() {
        return;
    }
    let total: u64 = durations.iter().copied().sum();
    summary.mean_turn_time = MetricValue {
        value: Some(DurationValue {
            milliseconds: total / durations.len() as u64,
        }),
        quality: MetricQuality::Derived,
    };
    durations.sort_unstable();
    summary.median_turn_time = MetricValue {
        value: Some(DurationValue {
            milliseconds: if durations.len() % 2 == 1 {
                durations[durations.len() / 2]
            } else {
                durations[durations.len() / 2 - 1].saturating_add(durations[durations.len() / 2])
                    / 2
            },
        }),
        quality: MetricQuality::Derived,
    };
}

fn trim_vec<T>(values: &mut Vec<T>, limit: usize) {
    if values.len() > limit {
        let remove = values.len() - limit;
        values.drain(..remove);
    }
}

fn metadata_string(metadata: &serde_json::Value, keys: &[&str]) -> Option<String> {
    keys.iter()
        .find_map(|key| find_field(metadata, &[*key]).and_then(|value| value.as_str()))
        .map(sanitize_operation_text)
        .filter(|value| !value.is_empty())
}

fn metadata_u64(metadata: &serde_json::Value, key: &str) -> Option<u64> {
    find_field(metadata, &[key]).and_then(|value| value.as_u64())
}

fn operation_id(
    metadata: &serde_json::Value,
    kind: OperationKind,
    timestamp: DateTime<Utc>,
) -> String {
    metadata_string(metadata, &["operation_id", "item_id", "call_id", "id"])
        .unwrap_or_else(|| format!("{kind:?}:{}", timestamp.timestamp_millis()))
}

fn operation_kind(metadata: &serde_json::Value) -> OperationKind {
    let value = find_field(metadata, &["item_type", "tool", "operation", "name"])
        .and_then(|value| value.as_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    if value.contains("command") || value.contains("shell") {
        OperationKind::Command
    } else if value.contains("mcp") {
        OperationKind::Mcp
    } else if value.contains("search") {
        OperationKind::WebSearch
    } else if value.contains("approval") {
        OperationKind::ApprovalWait
    } else if value.contains("user") || value.contains("input") {
        OperationKind::UserWait
    } else if value.contains("model") || value.contains("response") || value.contains("generation")
    {
        OperationKind::Model
    } else if !value.is_empty() {
        OperationKind::Tool
    } else {
        OperationKind::Unknown
    }
}

fn operation_status(metadata: &serde_json::Value) -> OperationStatus {
    match find_field(metadata, &["status"])
        .and_then(|value| value.as_str())
        .unwrap_or("completed")
        .to_ascii_lowercase()
        .as_str()
    {
        "failed" | "error" => OperationStatus::Failed,
        "cancelled" | "canceled" => OperationStatus::Cancelled,
        "timeout" | "timed_out" => OperationStatus::TimedOut,
        _ => OperationStatus::Completed,
    }
}

fn sanitized_operation_name(metadata: &serde_json::Value, config: &TimingConfig) -> Option<String> {
    let kind = operation_kind(metadata);
    if matches!(kind, OperationKind::Command) && !config.show_sanitized_command_names {
        return None;
    }
    if !matches!(kind, OperationKind::Command) && !config.show_sanitized_tool_names {
        return None;
    }
    metadata_string(metadata, &["tool", "item_type", "operation", "name"])
}

fn sanitize_operation_text(value: &str) -> String {
    value
        .chars()
        .filter(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | ' ')
        })
        .take(48)
        .collect()
}

fn update_string_metric(
    metric: &mut MetricValue<Option<String>>,
    metadata: &serde_json::Value,
    key: &str,
    quality: MetricQuality,
) {
    if let Some(value) = metadata.get(key).and_then(|v| v.as_str()) {
        metric.value = Some(value.to_owned());
        metric.quality = quality;
    }
}

fn valid_model_id(value: &str) -> bool {
    let value = value.trim();
    let bytes = value.as_bytes();
    (2..=128).contains(&bytes.len())
        && bytes[0].is_ascii_alphanumeric()
        && bytes.iter().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"._:/-".contains(byte)
        })
}

fn find_field<'a>(value: &'a serde_json::Value, keys: &[&str]) -> Option<&'a serde_json::Value> {
    if let Some(object) = value.as_object() {
        for key in keys {
            if let Some(found) = object.get(*key) {
                return Some(found);
            }
        }
        for key in [
            "payload",
            "event_msg",
            "response_item",
            "message",
            "data",
            "event",
            "token_usage",
            "context_usage",
            "rate_limits",
            "turn_context",
            "info",
            "last_token_usage",
            "total_token_usage",
            "usage",
            "tokens",
            "token_count",
        ] {
            if let Some(child) = object.get(key) {
                if let Some(found) = find_field(child, keys) {
                    return Some(found);
                }
            }
        }
    }
    None
}

fn parse_token_metrics(
    value: &serde_json::Value,
    quality: MetricQuality,
    semantics: TokenSemantics,
) -> TokenMetrics {
    let mut tokens = TokenMetrics {
        semantics,
        ..TokenMetrics::default()
    };
    update_number(
        &mut tokens.input,
        value,
        &["input_tokens", "input"],
        quality,
        false,
    );
    update_number(
        &mut tokens.cached_input,
        value,
        &["cached_input_tokens", "cached_input"],
        quality,
        false,
    );
    update_number(
        &mut tokens.output,
        value,
        &["output_tokens", "output"],
        quality,
        false,
    );
    update_number(
        &mut tokens.reasoning,
        value,
        &["reasoning_output_tokens", "reasoning_tokens", "reasoning"],
        quality,
        false,
    );
    update_number(
        &mut tokens.total,
        value,
        &["total_tokens", "total"],
        quality,
        false,
    );
    tokens
}

fn apply_token_event(
    snapshot: &mut SessionSnapshot,
    metadata: &serde_json::Value,
    at: DateTime<Utc>,
    quality: MetricQuality,
    config: &ContextConfig,
) {
    if let Some(capacity) = find_field(
        metadata,
        &["context_capacity_tokens", "model_context_window"],
    )
    .and_then(|v| v.as_u64())
    {
        if capacity > 0 {
            snapshot.context.capacity_tokens = MetricValue {
                value: Some(capacity),
                quality: MetricQuality::Exact,
            };
            recalculate_context(snapshot);
        }
    }
    let mut applied_explicit = false;
    if let Some(value) = find_field(metadata, &["total_token_usage"]) {
        let parsed = parse_token_metrics(value, quality, TokenSemantics::Cumulative);
        if snapshot
            .tokens_updated_at
            .is_none_or(|previous| at >= previous)
        {
            merge_tokens(&mut snapshot.tokens, parsed, true);
            snapshot.tokens_updated_at = Some(at);
        }
        applied_explicit = true;
    }
    if let Some(value) = find_field(metadata, &["last_token_usage"]) {
        let parsed = parse_token_metrics(value, quality, TokenSemantics::TurnLocal);
        if snapshot
            .latest_turn_tokens_updated_at
            .is_none_or(|previous| at >= previous)
        {
            merge_tokens(&mut snapshot.latest_turn_tokens, parsed, false);
            snapshot.latest_turn_tokens_updated_at = Some(at);
        }
        applied_explicit = true;
    }
    if !applied_explicit {
        let (value, semantics) =
            if let Some(value) = find_field(metadata, &["usage", "tokens", "token_usage"]) {
                (
                    value,
                    match value.get("cumulative").and_then(|v| v.as_bool()) {
                        Some(true) => TokenSemantics::Cumulative,
                        Some(false) => TokenSemantics::TurnLocal,
                        None => TokenSemantics::Unknown,
                    },
                )
            } else {
                (metadata, TokenSemantics::Unknown)
            };
        let parsed = parse_token_metrics(value, quality, semantics);
        match semantics {
            TokenSemantics::Cumulative
                if snapshot
                    .tokens_updated_at
                    .is_none_or(|previous| at >= previous) =>
            {
                merge_tokens(&mut snapshot.tokens, parsed, true);
                snapshot.tokens_updated_at = Some(at);
            }
            TokenSemantics::TurnLocal
                if snapshot
                    .latest_turn_tokens_updated_at
                    .is_none_or(|previous| at >= previous) =>
            {
                merge_tokens(&mut snapshot.latest_turn_tokens, parsed, false);
                snapshot.latest_turn_tokens_updated_at = Some(at);
            }
            TokenSemantics::Cumulative | TokenSemantics::TurnLocal | TokenSemantics::Unknown => {}
        }
    }
    if let Some(used) = find_field(
        metadata,
        &[
            "active_context_tokens",
            "context_used_tokens",
            "used_context_tokens",
        ],
    )
    .and_then(|v| v.as_u64())
    {
        apply_context_used(snapshot, used, quality, metadata, config);
        snapshot.context.last_updated_at = Some(at);
        add_context_sample_with(
            snapshot,
            at,
            used,
            ContextSampleCause::TokenUsageUpdate,
            config,
        );
    }
}

fn merge_tokens(target: &mut TokenMetrics, incoming: TokenMetrics, monotonic: bool) {
    for (old, new) in [
        (&mut target.input, incoming.input),
        (&mut target.cached_input, incoming.cached_input),
        (&mut target.output, incoming.output),
        (&mut target.reasoning, incoming.reasoning),
        (&mut target.total, incoming.total),
    ] {
        if let Some(value) = new.value {
            if (!monotonic || old.value.is_none_or(|previous| value >= previous))
                && quality_rank(new.quality) >= quality_rank(old.quality)
            {
                old.value = Some(value);
                old.quality = new.quality;
            }
        }
    }
    target.semantics = incoming.semantics;
}

fn quality_rank(quality: MetricQuality) -> u8 {
    match quality {
        MetricQuality::Exact => 4,
        MetricQuality::Derived => 3,
        MetricQuality::Estimated => 2,
        MetricQuality::Unavailable => 1,
    }
}

fn update_number(
    metric: &mut MetricValue<Option<u64>>,
    value: &serde_json::Value,
    keys: &[&str],
    quality: MetricQuality,
    monotonic: bool,
) {
    if let Some(number) = keys
        .iter()
        .find_map(|key| value.get(*key).and_then(|v| v.as_u64()))
    {
        if (!monotonic || metric.value.is_none_or(|old| number >= old))
            && quality_rank(quality) >= quality_rank(metric.quality)
        {
            metric.value = Some(number);
            metric.quality = quality;
        }
    }
}

fn invalidate_context_for_model_change(snapshot: &mut SessionSnapshot) {
    snapshot.context.capacity_tokens = MetricValue::default();
    snapshot.context.unavailable_reason =
        Some("active context was invalidated by model change".into());
    snapshot.context_history.clear();
    snapshot.growth = GrowthMetrics::default();
    snapshot.forecast = MetricValue::default();
}

fn apply_capacity_override(snapshot: &mut SessionSnapshot) {
    let Some(model) = snapshot.model.value.as_deref() else {
        return;
    };
    let Some(capacity) = snapshot.capacity_overrides.get(model).copied() else {
        return;
    };
    if capacity == 0 {
        return;
    }
    snapshot.context.capacity_tokens = MetricValue {
        value: Some(capacity),
        quality: MetricQuality::Derived,
    };
    recalculate_context(snapshot);
}

fn apply_context_update(
    snapshot: &mut SessionSnapshot,
    metadata: &serde_json::Value,
    at: DateTime<Utc>,
    cause: ContextSampleCause,
    config: &ContextConfig,
) {
    if snapshot
        .context
        .last_updated_at
        .is_some_and(|previous| at < previous)
    {
        return;
    }
    if let Some(capacity) = find_field(
        metadata,
        &["context_capacity_tokens", "model_context_window"],
    )
    .and_then(|v| v.as_u64())
    {
        if capacity > 0 {
            snapshot.context.capacity_tokens = MetricValue {
                value: Some(capacity),
                quality: MetricQuality::Exact,
            };
        }
    } else {
        apply_capacity_override(snapshot);
    }
    if let Some(used) = find_field(
        metadata,
        &[
            "active_context_tokens",
            "context_used_tokens",
            "used_context_tokens",
        ],
    )
    .and_then(|v| v.as_u64())
    {
        apply_context_used(snapshot, used, MetricQuality::Exact, metadata, config);
        snapshot.context.last_updated_at = Some(at);
        add_context_sample_with(snapshot, at, used, cause, config);
    }
    recalculate_context(snapshot);
}

fn apply_context_used(
    snapshot: &mut SessionSnapshot,
    used: u64,
    quality: MetricQuality,
    metadata: &serde_json::Value,
    config: &ContextConfig,
) {
    snapshot.context.used_tokens = MetricValue {
        value: Some(used),
        quality,
    };
    snapshot.context.unavailable_reason = None;
    if let Some(capacity) = find_field(
        metadata,
        &["context_capacity_tokens", "model_context_window"],
    )
    .and_then(|v| v.as_u64())
    {
        if capacity > 0 {
            snapshot.context.capacity_tokens = MetricValue {
                value: Some(capacity),
                quality: MetricQuality::Exact,
            };
        }
    }
    recalculate_context(snapshot);
    if snapshot.context.last_updated_at.is_none() {
        snapshot.context.last_updated_at = Some(Utc::now());
    }
    let _ = config;
}

fn recalculate_context(snapshot: &mut SessionSnapshot) {
    let used = snapshot.context.used_tokens.value;
    let capacity = snapshot.context.capacity_tokens.value;
    if let (Some(used), Some(capacity)) = (used, capacity.filter(|value| *value > 0)) {
        snapshot.context.remaining_tokens = MetricValue {
            value: Some(capacity.saturating_sub(used)),
            quality: MetricQuality::Derived,
        };
        snapshot.context.utilization_ratio = MetricValue {
            value: Some((used as f64 / capacity as f64).clamp(0.0, 1.0)),
            quality: MetricQuality::Derived,
        };
    } else {
        snapshot.context.remaining_tokens = MetricValue::default();
        snapshot.context.utilization_ratio = MetricValue::default();
    }
}

fn add_context_sample(
    snapshot: &mut SessionSnapshot,
    at: DateTime<Utc>,
    cause: ContextSampleCause,
    config: &ContextConfig,
) {
    let Some(used) = snapshot.context.used_tokens.value else {
        return;
    };
    add_context_sample_with(snapshot, at, used, cause, config);
}

fn add_context_sample_with(
    snapshot: &mut SessionSnapshot,
    at: DateTime<Utc>,
    used: u64,
    cause: ContextSampleCause,
    config: &ContextConfig,
) {
    if snapshot
        .context_history
        .last()
        .is_some_and(|sample| sample.timestamp == at && sample.used_tokens == used)
    {
        return;
    }
    let sample = ContextSample {
        timestamp: at,
        used_tokens: used,
        capacity_tokens: snapshot.context.capacity_tokens.value,
        quality: snapshot.context.used_tokens.quality,
        cause,
        model: snapshot.model.value.clone(),
    };
    if matches!(cause, ContextSampleCause::TurnCompleted) {
        update_growth(snapshot, &sample, config);
    }
    snapshot.context_history.push(sample);
    if snapshot.context_history.len() > config.max_context_samples {
        let excess = snapshot.context_history.len() - config.max_context_samples;
        snapshot.context_history.drain(..excess);
    }
    if config.forecast_enabled {
        update_forecast(snapshot, config);
    }
}

fn update_growth(snapshot: &mut SessionSnapshot, sample: &ContextSample, config: &ContextConfig) {
    let previous = snapshot.context_history.iter().rev().find(|candidate| {
        candidate.model == sample.model
            && matches!(candidate.cause, ContextSampleCause::TurnCompleted)
    });
    let Some(previous) = previous else { return };
    let growth = sample.used_tokens as i64 - previous.used_tokens as i64;
    snapshot.growth.latest_growth = MetricValue {
        value: Some(growth),
        quality: MetricQuality::Derived,
    };
    let mut turn_samples: Vec<&ContextSample> = snapshot
        .context_history
        .iter()
        .filter(|candidate| {
            matches!(candidate.cause, ContextSampleCause::TurnCompleted)
                && candidate.model == sample.model
        })
        .collect();
    turn_samples.push(sample);
    let mut positives: Vec<i64> = turn_samples
        .windows(2)
        .filter_map(|pair| {
            let value = pair[1].used_tokens as i64 - pair[0].used_tokens as i64;
            (value > 0).then_some(value)
        })
        .collect();
    positives.retain(|value| *value > 0);
    if positives.len() > config.forecast_recent_sample_window {
        let start = positives.len() - config.forecast_recent_sample_window;
        positives = positives[start..].to_vec();
    }
    if positives.is_empty() {
        snapshot.growth.sample_count = MetricValue {
            value: 0,
            quality: MetricQuality::Derived,
        };
        return;
    }
    positives.sort_unstable();
    let sum: i64 = positives.iter().sum();
    snapshot.growth.sample_count = MetricValue {
        value: positives.len() as u64,
        quality: MetricQuality::Derived,
    };
    snapshot.growth.recent_mean = MetricValue {
        value: Some(sum as f64 / positives.len() as f64),
        quality: MetricQuality::Derived,
    };
    snapshot.growth.recent_median = MetricValue {
        value: Some(if positives.len() % 2 == 1 {
            positives[positives.len() / 2] as f64
        } else {
            (positives[positives.len() / 2 - 1] + positives[positives.len() / 2]) as f64 / 2.0
        }),
        quality: MetricQuality::Derived,
    };
    snapshot.growth.observed_min = MetricValue {
        value: positives.first().copied(),
        quality: MetricQuality::Derived,
    };
    snapshot.growth.observed_max = MetricValue {
        value: positives.last().copied(),
        quality: MetricQuality::Derived,
    };
}

fn update_forecast(snapshot: &mut SessionSnapshot, config: &ContextConfig) {
    let Some(remaining) = snapshot.context.remaining_tokens.value else {
        snapshot.forecast = MetricValue::default();
        return;
    };
    let Some(min_growth) = snapshot.growth.observed_min.value else {
        snapshot.forecast = MetricValue::default();
        return;
    };
    let Some(max_growth) = snapshot.growth.observed_max.value else {
        snapshot.forecast = MetricValue::default();
        return;
    };
    let count = snapshot.growth.sample_count.value;
    if remaining == 0
        || count < config.forecast_min_samples as u64
        || min_growth <= 0
        || max_growth <= 0
        || max_growth > min_growth.saturating_mul(3)
    {
        snapshot.forecast = MetricValue::default();
        return;
    }
    let min_turns = ((remaining as f64) / max_growth as f64).ceil().max(1.0) as u64;
    let max_turns = ((remaining as f64) / min_growth as f64)
        .ceil()
        .max(min_turns as f64) as u64;
    snapshot.forecast = MetricValue {
        value: Some(CompactionForecast {
            min_turns,
            max_turns,
            sample_count: count,
        }),
        quality: MetricQuality::Estimated,
    };
}

fn apply_compaction(
    snapshot: &mut SessionSnapshot,
    metadata: &serde_json::Value,
    at: DateTime<Utc>,
    config: &ContextConfig,
) {
    if snapshot
        .last_compaction_at
        .is_some_and(|previous| at <= previous)
    {
        return;
    }
    let before = find_field(metadata, &["before_tokens", "context_before_tokens"])
        .and_then(|v| v.as_u64())
        .map(|value| MetricValue {
            value: Some(value),
            quality: MetricQuality::Exact,
        })
        .unwrap_or_else(|| snapshot.context.used_tokens.clone());
    let after = find_field(metadata, &["after_tokens", "context_after_tokens"])
        .and_then(|v| v.as_u64())
        .map(|value| MetricValue {
            value: Some(value),
            quality: MetricQuality::Exact,
        });
    let reclaimed = match (before.value, after.as_ref().and_then(|metric| metric.value)) {
        (Some(before), Some(after)) if before >= after => MetricValue {
            value: Some(before - after),
            quality: MetricQuality::Derived,
        },
        _ => MetricValue::default(),
    };
    let event = CompactionEvent {
        timestamp: at,
        before_tokens: before,
        after_tokens: after.unwrap_or_default(),
        reclaimed_tokens: reclaimed,
        trigger: CompactionTrigger::ExplicitEvent,
    };
    snapshot.compaction_history.push(event);
    snapshot.compaction_count.value = snapshot.compaction_count.value.saturating_add(1);
    if snapshot.compaction_history.len() > config.max_compaction_events {
        let excess = snapshot.compaction_history.len() - config.max_compaction_events;
        snapshot.compaction_history.drain(..excess);
    }
    snapshot.last_compaction_at = Some(at);
    snapshot.forecast = MetricValue::default();
    if let Some(after) = snapshot
        .compaction_history
        .last()
        .and_then(|event| event.after_tokens.value)
    {
        snapshot.context.used_tokens = MetricValue {
            value: Some(after),
            quality: event_quality(&snapshot.compaction_history),
        };
        recalculate_context(snapshot);
    }
}

fn event_quality(events: &[CompactionEvent]) -> MetricQuality {
    events
        .last()
        .map(|event| event.after_tokens.quality)
        .unwrap_or(MetricQuality::Unavailable)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Capabilities {
    pub rollout_jsonl: bool,
    pub app_server: bool,
    pub rate_limits: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AppConfig {
    pub version: u32,
    pub startup: StartupConfig,
    #[serde(default)]
    pub history: HistoryConfig,
    pub privacy: PrivacyConfig,
    pub updates: UpdatesConfig,
    pub display: DisplayConfig,
    #[serde(default)]
    pub watch: WatchConfig,
    #[serde(default)]
    pub context: ContextConfig,
    #[serde(default)]
    pub limits: LimitsConfig,
    #[serde(default)]
    pub timing: TimingConfig,
    #[serde(default)]
    pub pricing: PricingConfig,
    #[serde(default)]
    pub value: ValueConfig,
    #[serde(default)]
    pub capture: CaptureConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct CaptureConfig {
    pub process_detection_enabled: bool,
    pub process_scan_seconds: u64,
}

impl Default for CaptureConfig {
    fn default() -> Self {
        Self {
            process_detection_enabled: true,
            process_scan_seconds: 2,
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StartupConfig {
    pub enabled: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct HistoryConfig {
    pub enabled: bool,
    #[serde(default = "default_history_retention_days")]
    pub retention_days: u64,
    #[serde(default = "default_history_max_sessions")]
    pub max_sessions: usize,
    #[serde(default = "default_history_max_database_megabytes")]
    pub max_database_megabytes: u64,
    #[serde(default)]
    pub persist_rate_limits: bool,
    #[serde(default)]
    pub persist_project_paths: bool,
    #[serde(default)]
    pub persist_operation_names: bool,
    #[serde(default = "default_true")]
    pub auto_prune: bool,
    #[serde(default = "default_history_batch_seconds")]
    pub write_batch_seconds: u64,
    #[serde(default = "default_history_snapshot_retention_count")]
    pub snapshot_retention_count: usize,
    #[serde(default)]
    pub database_path: Option<String>,
}

fn default_history_retention_days() -> u64 {
    30
}
fn default_history_max_sessions() -> usize {
    500
}
fn default_history_max_database_megabytes() -> u64 {
    100
}
fn default_history_batch_seconds() -> u64 {
    5
}
fn default_history_snapshot_retention_count() -> usize {
    5
}

impl Default for HistoryConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            retention_days: default_history_retention_days(),
            max_sessions: default_history_max_sessions(),
            max_database_megabytes: default_history_max_database_megabytes(),
            persist_rate_limits: false,
            persist_project_paths: false,
            persist_operation_names: false,
            auto_prune: true,
            write_batch_seconds: default_history_batch_seconds(),
            snapshot_retention_count: default_history_snapshot_retention_count(),
            database_path: None,
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PrivacyConfig {
    pub store_project_paths: bool,
    pub store_tool_names: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UpdatesConfig {
    pub refresh_rate_limits_seconds: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct DisplayConfig {
    pub show_api_equivalent_cost: bool,
    #[serde(default = "default_true")]
    pub quality_indicators: bool,
    #[serde(default = "default_true")]
    pub clear_screen: bool,
}

impl Default for DisplayConfig {
    fn default() -> Self {
        Self {
            show_api_equivalent_cost: true,
            quality_indicators: true,
            clear_screen: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct WatchConfig {
    pub fallback_scan_seconds: u64,
    pub relative_time_refresh_seconds: u64,
    pub max_inactive_sessions: usize,
    pub default_json: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct ContextConfig {
    pub max_context_samples: usize,
    pub max_compaction_events: usize,
    pub forecast_min_samples: usize,
    pub forecast_recent_sample_window: usize,
    pub forecast_enabled: bool,
    pub model_capacity_overrides: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct LimitsConfig {
    pub enabled: bool,
    pub snapshot_refresh_seconds: u64,
    pub stale_after_seconds: u64,
    pub expired_after_seconds: u64,
    pub reconnect_initial_milliseconds: u64,
    pub reconnect_max_seconds: u64,
    pub show_plan_type: bool,
    pub show_reset_credits: bool,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            snapshot_refresh_seconds: 300,
            stale_after_seconds: 180,
            expired_after_seconds: 900,
            reconnect_initial_milliseconds: 500,
            reconnect_max_seconds: 60,
            show_plan_type: true,
            show_reset_credits: true,
        }
    }
}

impl Default for ContextConfig {
    fn default() -> Self {
        Self {
            max_context_samples: 32,
            max_compaction_events: 16,
            forecast_min_samples: 3,
            forecast_recent_sample_window: 8,
            forecast_enabled: true,
            model_capacity_overrides: BTreeMap::new(),
        }
    }
}

fn default_true() -> bool {
    true
}

impl Default for WatchConfig {
    fn default() -> Self {
        Self {
            fallback_scan_seconds: 15,
            relative_time_refresh_seconds: 5,
            max_inactive_sessions: 32,
            default_json: false,
        }
    }
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            version: 1,
            startup: StartupConfig { enabled: false },
            history: HistoryConfig::default(),
            privacy: PrivacyConfig {
                store_project_paths: false,
                store_tool_names: true,
            },
            updates: UpdatesConfig {
                refresh_rate_limits_seconds: 60,
            },
            display: DisplayConfig {
                show_api_equivalent_cost: true,
                quality_indicators: true,
                clear_screen: true,
            },
            watch: WatchConfig::default(),
            context: ContextConfig::default(),
            limits: LimitsConfig::default(),
            timing: TimingConfig::default(),
            pricing: PricingConfig::default(),
            value: ValueConfig::default(),
            capture: CaptureConfig::default(),
        }
    }
}

pub fn sanitize_session_id(value: &str) -> String {
    let clean: String = value
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .collect();
    if clean.len() > 64 {
        clean[..64].to_owned()
    } else {
        clean
    }
}

pub fn parse_rate_limit_snapshot(
    response: &serde_json::Value,
    observed_at: DateTime<Utc>,
) -> RateLimitAccountSnapshot {
    let root = response.get("rateLimits").unwrap_or(response);
    let mut snapshot = RateLimitAccountSnapshot {
        freshness: RateLimitFreshness::Fresh,
        last_successful_refresh: Some(observed_at),
        observed_at: Some(observed_at),
        ..Default::default()
    };
    snapshot.primary = root
        .get("primary")
        .and_then(|value| parse_rate_limit_window(value, observed_at));
    snapshot.secondary = root
        .get("secondary")
        .and_then(|value| parse_rate_limit_window(value, observed_at));
    snapshot.reached_type = string_metric(root.get("rateLimitReachedType"), MetricQuality::Exact);
    snapshot.spend_control_reached =
        bool_metric(root.get("spendControlReached"), MetricQuality::Exact);
    snapshot.plan_type = string_metric(root.get("planType"), MetricQuality::Exact);
    snapshot.credits = root.get("credits").and_then(parse_credits);
    snapshot.individual_limit = root.get("individualLimit").and_then(parse_spend_control);
    snapshot.reset_credits = response
        .get("rateLimitResetCredits")
        .and_then(parse_reset_credits);
    snapshot
}

pub fn merge_rate_limit_update(
    previous: &mut RateLimitAccountSnapshot,
    update: &serde_json::Value,
    observed_at: DateTime<Utc>,
) {
    let root = update.get("rateLimits").unwrap_or(update);
    if let Some(value) = root
        .get("primary")
        .and_then(|value| parse_rate_limit_window(value, observed_at))
    {
        previous.primary = Some(merge_window(previous.primary.take(), value));
    }
    if let Some(value) = root
        .get("secondary")
        .and_then(|value| parse_rate_limit_window(value, observed_at))
    {
        previous.secondary = Some(merge_window(previous.secondary.take(), value));
    }
    merge_string_metric(&mut previous.reached_type, root.get("rateLimitReachedType"));
    merge_bool_metric(
        &mut previous.spend_control_reached,
        root.get("spendControlReached"),
    );
    merge_string_metric(&mut previous.plan_type, root.get("planType"));
    if let Some(value) = root.get("credits").and_then(parse_credits) {
        previous.credits = Some(value);
    }
    if let Some(value) = root.get("individualLimit").and_then(parse_spend_control) {
        previous.individual_limit = Some(value);
    }
    if let Some(value) = update
        .get("rateLimitResetCredits")
        .and_then(parse_reset_credits)
    {
        previous.reset_credits = Some(value);
    }
    previous.freshness = RateLimitFreshness::Live;
    previous.observed_at = Some(observed_at);
}

fn merge_window(previous: Option<RateLimitWindow>, incoming: RateLimitWindow) -> RateLimitWindow {
    let Some(mut previous) = previous else {
        return incoming;
    };
    if incoming.used_percent.value.is_some() {
        previous.used_percent = incoming.used_percent;
        previous.remaining_percent = incoming.remaining_percent;
    }
    if incoming.window_duration_minutes.value.is_some() {
        previous.window_duration_minutes = incoming.window_duration_minutes;
    }
    if incoming.resets_at.value.is_some() {
        previous.resets_at = incoming.resets_at;
    }
    previous.observed_at = incoming.observed_at;
    previous
}

fn parse_rate_limit_window(
    value: &serde_json::Value,
    observed_at: DateTime<Utc>,
) -> Option<RateLimitWindow> {
    let object = value.as_object()?;
    let used = object
        .get("usedPercent")
        .and_then(|value| value.as_i64())
        .filter(|value| (0..=100).contains(value))
        .map(|value| value as f64);
    let duration = object
        .get("windowDurationMins")
        .and_then(|value| value.as_u64());
    let reset = object.get("resetsAt").and_then(parse_timestamp);
    Some(RateLimitWindow {
        used_percent: MetricValue {
            value: used,
            quality: if used.is_some() {
                MetricQuality::Exact
            } else {
                MetricQuality::Unavailable
            },
        },
        remaining_percent: MetricValue {
            value: used.map(|value| 100.0 - value),
            quality: if used.is_some() {
                MetricQuality::Derived
            } else {
                MetricQuality::Unavailable
            },
        },
        window_duration_minutes: MetricValue {
            value: duration,
            quality: if duration.is_some() {
                MetricQuality::Exact
            } else {
                MetricQuality::Unavailable
            },
        },
        resets_at: MetricValue {
            value: reset,
            quality: if reset.is_some() {
                MetricQuality::Exact
            } else {
                MetricQuality::Unavailable
            },
        },
        observed_at,
    })
}

fn parse_timestamp(value: &serde_json::Value) -> Option<DateTime<Utc>> {
    Utc.timestamp_opt(value.as_i64()?, 0).single()
}
fn string_metric(
    value: Option<&serde_json::Value>,
    quality: MetricQuality,
) -> MetricValue<Option<String>> {
    MetricValue {
        value: value.and_then(|value| value.as_str()).map(str::to_owned),
        quality: if value.is_some() {
            quality
        } else {
            MetricQuality::Unavailable
        },
    }
}
fn merge_string_metric(
    target: &mut MetricValue<Option<String>>,
    value: Option<&serde_json::Value>,
) {
    if let Some(value) = value.and_then(|value| value.as_str()) {
        target.value = Some(value.to_owned());
        target.quality = MetricQuality::Exact;
    }
}
fn bool_metric(
    value: Option<&serde_json::Value>,
    quality: MetricQuality,
) -> MetricValue<Option<bool>> {
    MetricValue {
        value: value.and_then(serde_json::Value::as_bool),
        quality: if value.is_some() {
            quality
        } else {
            MetricQuality::Unavailable
        },
    }
}
fn merge_bool_metric(target: &mut MetricValue<Option<bool>>, value: Option<&serde_json::Value>) {
    if let Some(value) = value.and_then(serde_json::Value::as_bool) {
        target.value = Some(value);
        target.quality = MetricQuality::Exact;
    }
}
fn parse_credits(value: &serde_json::Value) -> Option<CreditsSnapshot> {
    Some(CreditsSnapshot {
        has_credits: value.get("hasCredits")?.as_bool()?,
        unlimited: value.get("unlimited")?.as_bool()?,
        balance: value
            .get("balance")
            .and_then(|value| value.as_str())
            .map(str::to_owned),
    })
}
fn parse_spend_control(value: &serde_json::Value) -> Option<SpendControlLimit> {
    Some(SpendControlLimit {
        limit: value
            .get("limit")
            .and_then(|value| value.as_str())
            .map(str::to_owned),
        remaining_percent: MetricValue {
            value: value
                .get("remainingPercent")
                .and_then(|value| value.as_i64())
                .filter(|value| (0..=100).contains(value))
                .map(|value| value as f64),
            quality: MetricQuality::Exact,
        },
        resets_at: MetricValue {
            value: value.get("resetsAt").and_then(parse_timestamp),
            quality: MetricQuality::Exact,
        },
        used: value
            .get("used")
            .and_then(|value| value.as_str())
            .map(str::to_owned),
    })
}
fn parse_reset_credits(value: &serde_json::Value) -> Option<RateLimitResetCredits> {
    Some(RateLimitResetCredits {
        available_count: value.get("availableCount")?.as_u64()?,
        earliest_expires_at: value
            .get("credits")
            .and_then(|value| value.as_array())
            .and_then(|credits| {
                credits
                    .iter()
                    .filter_map(|credit| credit.get("expiresAt").and_then(parse_timestamp))
                    .min()
            }),
    })
}

pub fn update_rate_limit_freshness(
    snapshot: &mut RateLimitAccountSnapshot,
    now: DateTime<Utc>,
    stale_after: chrono::Duration,
    expired_after: chrono::Duration,
) {
    let Some(last) = snapshot.last_successful_refresh else {
        snapshot.freshness = RateLimitFreshness::Unavailable;
        return;
    };
    let age = now - last;
    snapshot.freshness = if age >= expired_after {
        RateLimitFreshness::Expired
    } else if age >= stale_after {
        RateLimitFreshness::Stale
    } else {
        snapshot.freshness.clone()
    };
}

pub fn time_until_reset(
    reset: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Option<chrono::Duration> {
    reset.map(|value| value - now)
}

pub fn privacy_safe_record(value: &serde_json::Value) -> serde_json::Value {
    let allowed = [
        "id",
        "session_id",
        "type",
        "event",
        "timestamp",
        "started_at",
        "completed_at",
        "duration_ms",
        "time_to_first_token_ms",
        "model",
        "model_provider",
        "project_name",
        "project",
        "reasoning_effort",
        "effort",
        "usage",
        "tokens",
        "input_tokens",
        "cached_input_tokens",
        "output_tokens",
        "reasoning_output_tokens",
        "reasoning_tokens",
        "total_tokens",
        "context",
        "item_type",
        "tool",
        "payload",
        "info",
        "last_token_usage",
        "total_token_usage",
        "token_count",
        "model_context_window",
        "context_capacity_tokens",
        "active_context_tokens",
        "context_used_tokens",
        "used_context_tokens",
        "remaining_context_tokens",
        "before_tokens",
        "after_tokens",
        "context_before_tokens",
        "context_after_tokens",
        "cumulative",
        "turn_id",
        "item_id",
        "operation_id",
        "operation",
        "status",
        "success",
        "name",
        "call_id",
        "phase",
        "compaction",
    ];
    sanitize_allowed(value, &allowed)
}

fn sanitize_allowed(value: &serde_json::Value, allowed: &[&str]) -> serde_json::Value {
    match value {
        serde_json::Value::Object(object) => serde_json::Value::Object(
            object
                .iter()
                .filter(|(key, _)| allowed.contains(&key.as_str()))
                .map(|(key, value)| (key.clone(), sanitize_allowed(value, allowed)))
                .collect(),
        ),
        serde_json::Value::Array(_) => serde_json::Value::Null,
        scalar => scalar.clone(),
    }
}

fn sanitized_project_name(value: &str) -> String {
    value
        .rsplit(['/', '\\'])
        .find(|part| !part.is_empty())
        .unwrap_or(value)
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.' | ' '))
        .take(80)
        .collect::<String>()
        .trim()
        .to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn defaults_are_safe() {
        assert!(!AppConfig::default().startup.enabled);
        assert!(!AppConfig::default().history.enabled);
        assert!(!AppConfig::default().history.persist_rate_limits);
        assert_eq!(AppConfig::default().watch.fallback_scan_seconds, 15);
        assert!(AppConfig::default().display.quality_indicators);
        assert!(AppConfig::default().timing.enabled);
        assert_eq!(
            AppConfig::default().timing.active_elapsed_refresh_seconds,
            5
        );
    }
    #[test]
    fn ids_are_sanitized() {
        assert_eq!(sanitize_session_id("abc/secret value!"), "abcsecretvalue");
    }
    #[test]
    fn records_drop_content() {
        let v = serde_json::json!({"type":"turn","prompt":"secret","model":"gpt"});
        assert_eq!(
            privacy_safe_record(&v),
            serde_json::json!({"type":"turn","model":"gpt"})
        );
    }

    #[test]
    fn reducer_preserves_cumulative_tokens_and_transitions() {
        let summary = SessionSummary {
            session_id: "abc".into(),
            last_modified: Utc::now(),
            rollout_path: None,
            project: ProjectIdentity {
                display_name: Some("demo".into()),
                path: None,
            },
            active: true,
        };
        let caps = Capabilities {
            rollout_jsonl: true,
            app_server: false,
            rate_limits: false,
        };
        let mut state = SessionSnapshot::new(&summary, caps);
        let event = |kind, metadata| CodexEvent {
            timestamp: Utc::now(),
            session_id: "abc".into(),
            surface: CodexSurface::Cli,
            kind,
            source: EventSource::RolloutJsonl,
            quality: MetricQuality::Exact,
            metadata,
        };
        assert!(reduce_event(
            &mut state,
            &event(CodexEventKind::TurnStarted, serde_json::json!({}))
        ));
        assert_eq!(state.status, SessionStatus::Thinking);
        reduce_event(
            &mut state,
            &event(
                CodexEventKind::TokenUsageUpdated,
                serde_json::json!({"usage":{"input_tokens":12,"cumulative":true}}),
            ),
        );
        reduce_event(
            &mut state,
            &event(
                CodexEventKind::TokenUsageUpdated,
                serde_json::json!({"usage":{"input_tokens":4,"cumulative":true}}),
            ),
        );
        assert_eq!(state.tokens.input.value, Some(12));
        assert_eq!(state.tokens.semantics, TokenSemantics::Cumulative);
    }

    #[test]
    fn reducer_does_not_double_count_duplicate_compaction() {
        let now = Utc::now();
        let summary = SessionSummary {
            session_id: "abc".into(),
            last_modified: now,
            rollout_path: None,
            project: ProjectIdentity {
                display_name: None,
                path: None,
            },
            active: true,
        };
        let mut state = SessionSnapshot::new(
            &summary,
            Capabilities {
                rollout_jsonl: true,
                app_server: false,
                rate_limits: false,
            },
        );
        let event = CodexEvent {
            timestamp: now,
            session_id: "abc".into(),
            surface: CodexSurface::Cli,
            kind: CodexEventKind::CompactionCompleted,
            source: EventSource::RolloutJsonl,
            quality: MetricQuality::Exact,
            metadata: serde_json::json!({}),
        };
        reduce_event(&mut state, &event);
        reduce_event(&mut state, &event);
        assert_eq!(state.compaction_count.value, 1);
    }

    #[test]
    fn activity_class_is_conservative() {
        let now = Utc::now();
        assert_eq!(
            activity_class(Some(now - chrono::Duration::seconds(2)), now),
            ActivityClass::Active
        );
        assert_eq!(
            activity_class(Some(now - chrono::Duration::minutes(7)), now),
            ActivityClass::RecentlyActive
        );
        assert_eq!(
            activity_class(Some(now - chrono::Duration::minutes(20)), now),
            ActivityClass::Stale
        );
    }

    fn phase3_state() -> SessionSnapshot {
        let summary = SessionSummary {
            session_id: "ctx".into(),
            last_modified: Utc::now(),
            rollout_path: None,
            project: ProjectIdentity {
                display_name: None,
                path: None,
            },
            active: true,
        };
        SessionSnapshot::new(
            &summary,
            Capabilities {
                rollout_jsonl: true,
                app_server: false,
                rate_limits: false,
            },
        )
    }

    fn phase3_event(
        at: DateTime<Utc>,
        kind: CodexEventKind,
        metadata: serde_json::Value,
    ) -> CodexEvent {
        CodexEvent {
            timestamp: at,
            session_id: "ctx".into(),
            surface: CodexSurface::Cli,
            kind,
            source: EventSource::RolloutJsonl,
            quality: MetricQuality::Exact,
            metadata,
        }
    }

    #[test]
    fn cumulative_usage_never_becomes_active_context() {
        let mut state = phase3_state();
        reduce_event(
            &mut state,
            &phase3_event(
                Utc::now(),
                CodexEventKind::TokenUsageUpdated,
                serde_json::json!({"total_token_usage":{"input_tokens":900,"total_tokens":1000},"model_context_window":2000}),
            ),
        );
        assert_eq!(state.tokens.input.value, Some(900));
        assert_eq!(state.tokens.semantics, TokenSemantics::Cumulative);
        assert_eq!(state.context.used_tokens.value, None);
        assert_eq!(state.context.capacity_tokens.value, Some(2000));
    }

    #[test]
    fn explicit_context_calculates_remaining_and_utilization() {
        let mut state = phase3_state();
        reduce_event(
            &mut state,
            &phase3_event(
                Utc::now(),
                CodexEventKind::ContextUpdated,
                serde_json::json!({"active_context_tokens":250,"model_context_window":1000}),
            ),
        );
        assert_eq!(state.context.remaining_tokens.value, Some(750));
        assert_eq!(state.context.utilization_ratio.value, Some(0.25));
        assert_eq!(state.context.used_tokens.quality, MetricQuality::Exact);
    }

    #[test]
    fn zero_capacity_and_unknown_context_stay_unavailable() {
        let mut state = phase3_state();
        reduce_event(
            &mut state,
            &phase3_event(
                Utc::now(),
                CodexEventKind::TokenUsageUpdated,
                serde_json::json!({"total_token_usage":{"total_tokens":100},"model_context_window":0}),
            ),
        );
        assert_eq!(state.context.used_tokens.value, None);
        assert_eq!(state.context.capacity_tokens.value, None);
        assert_eq!(state.forecast.value, None);
    }

    #[test]
    fn growth_median_forecast_and_compaction_are_separate() {
        let mut state = phase3_state();
        let config = ContextConfig::default();
        let base = Utc::now();
        for (offset, used) in [(0, 100), (2, 200), (4, 300), (6, 400)] {
            reduce_event_with_config(
                &mut state,
                &phase3_event(
                    base + chrono::Duration::seconds(offset),
                    CodexEventKind::ContextUpdated,
                    serde_json::json!({"active_context_tokens":used,"model_context_window":1000}),
                ),
                &config,
            );
            reduce_event_with_config(
                &mut state,
                &phase3_event(
                    base + chrono::Duration::seconds(offset + 1),
                    CodexEventKind::TurnCompleted,
                    serde_json::json!({}),
                ),
                &config,
            );
        }
        assert_eq!(state.growth.sample_count.value, 3);
        assert_eq!(state.growth.recent_median.value, Some(100.0));
        assert_eq!(
            state
                .forecast
                .value
                .as_ref()
                .map(|value| (value.min_turns, value.max_turns)),
            Some((6, 6))
        );
        reduce_event_with_config(
            &mut state,
            &phase3_event(
                base + chrono::Duration::seconds(10),
                CodexEventKind::ContextUpdated,
                serde_json::json!({"active_context_tokens":700,"model_context_window":1000}),
            ),
            &config,
        );
        assert!(state.compaction_history.is_empty());
        reduce_event_with_config(
            &mut state,
            &phase3_event(
                base + chrono::Duration::seconds(11),
                CodexEventKind::CompactionCompleted,
                serde_json::json!({"before_tokens":700,"after_tokens":200}),
            ),
            &config,
        );
        assert_eq!(state.compaction_count.value, 1);
        assert_eq!(
            state.compaction_history[0].reclaimed_tokens.value,
            Some(500)
        );
        assert_eq!(state.context.used_tokens.value, Some(200));
        assert_eq!(state.forecast.value, None);
    }

    #[test]
    fn stale_model_event_cannot_overwrite_newer_value() {
        let mut state = phase3_state();
        let now = Utc::now();
        reduce_event(
            &mut state,
            &phase3_event(
                now,
                CodexEventKind::ModelUpdated,
                serde_json::json!({"model":"new-model"}),
            ),
        );
        reduce_event(
            &mut state,
            &phase3_event(
                now - chrono::Duration::seconds(1),
                CodexEventKind::ModelUpdated,
                serde_json::json!({"model":"old-model"}),
            ),
        );
        assert_eq!(state.model.value.as_deref(), Some("new-model"));
    }

    #[test]
    fn timing_reducer_correlates_turns_and_operations_without_content() {
        let mut state = phase3_state();
        let base = Utc::now();
        let timing = TimingConfig::default();
        reduce_event_with_timing(
            &mut state,
            &phase3_event(
                base,
                CodexEventKind::TurnStarted,
                serde_json::json!({"turn_id":"turn-1"}),
            ),
            &ContextConfig::default(),
            &timing,
        );
        state.latest_turn_tokens.output = MetricValue {
            value: Some(100),
            quality: MetricQuality::Exact,
        };
        reduce_event_with_timing(
            &mut state,
            &phase3_event(
                base + chrono::Duration::seconds(1),
                CodexEventKind::ItemStarted,
                serde_json::json!({"id":"model-1","item_type":"model"}),
            ),
            &ContextConfig::default(),
            &timing,
        );
        reduce_event_with_timing(
            &mut state,
            &phase3_event(
                base + chrono::Duration::seconds(2),
                CodexEventKind::ItemStarted,
                serde_json::json!({"id":"command-1","item_type":"command"}),
            ),
            &ContextConfig::default(),
            &timing,
        );
        assert_eq!(state.timing.active_operations.len(), 2);
        reduce_event_with_timing(
            &mut state,
            &phase3_event(
                base + chrono::Duration::seconds(4),
                CodexEventKind::ItemCompleted,
                serde_json::json!({"id":"command-1","item_type":"command"}),
            ),
            &ContextConfig::default(),
            &timing,
        );
        reduce_event_with_timing(
            &mut state,
            &phase3_event(
                base + chrono::Duration::seconds(6),
                CodexEventKind::ItemCompleted,
                serde_json::json!({"id":"model-1","item_type":"model"}),
            ),
            &ContextConfig::default(),
            &timing,
        );
        reduce_event_with_timing(
            &mut state,
            &phase3_event(
                base + chrono::Duration::seconds(10),
                CodexEventKind::TurnCompleted,
                serde_json::json!({
                    "turn_id":"turn-1",
                    "duration_ms":11000,
                    "time_to_first_token_ms":350
                }),
            ),
            &ContextConfig::default(),
            &timing,
        );
        let turn = state.timing.latest_completed_turn.as_ref().unwrap();
        assert_eq!(turn.total.duration.value.unwrap().milliseconds, 11_000);
        assert_eq!(turn.total.duration.quality, MetricQuality::Exact);
        assert_eq!(
            turn.first_model_event_latency.value.unwrap().milliseconds,
            350
        );
        assert_eq!(
            turn.model_active.duration.value.unwrap().milliseconds,
            5_000
        );
        assert_eq!(turn.command_time.value.unwrap().milliseconds, 2_000);
        assert_eq!(turn.effective_output_tokens_per_second.value, Some(20.0));
        assert_eq!(state.timing.completed_turns, 1);
    }

    #[test]
    fn timing_duplicate_and_unmatched_events_are_safe() {
        let mut state = phase3_state();
        let at = Utc::now();
        let timing = TimingConfig::default();
        let start = phase3_event(
            at,
            CodexEventKind::TurnStarted,
            serde_json::json!({"turn_id":"t"}),
        );
        reduce_event_with_timing(&mut state, &start, &ContextConfig::default(), &timing);
        reduce_event_with_timing(&mut state, &start, &ContextConfig::default(), &timing);
        reduce_event_with_timing(
            &mut state,
            &phase3_event(
                at,
                CodexEventKind::ItemCompleted,
                serde_json::json!({"id":"missing","item_type":"tool"}),
            ),
            &ContextConfig::default(),
            &timing,
        );
        assert_eq!(state.timing.active_operations.len(), 0);
        assert_eq!(state.timing.unmatched_operation_completions, 1);
    }

    #[test]
    fn interval_union_does_not_double_count_overlap() {
        assert_eq!(
            union_duration_millis(&[(0, 10), (5, 20), (20, 30), (40, 45)]),
            35
        );
        assert_eq!(union_duration_millis(&[(10, 5), (1, 1)]), 0);
    }

    #[test]
    fn disabled_timing_does_not_retain_timing_state() {
        let mut state = phase3_state();
        let timing = TimingConfig {
            enabled: false,
            ..TimingConfig::default()
        };
        reduce_event_with_timing(
            &mut state,
            &phase3_event(
                Utc::now(),
                CodexEventKind::TurnStarted,
                serde_json::json!({"turn_id":"disabled"}),
            ),
            &ContextConfig::default(),
            &timing,
        );
        assert!(state.timing.current_turn.is_none());
        assert!(state.timing.active_operations.is_empty());
    }

    #[test]
    fn model_capacity_override_is_derived_and_bounded_history_is_enforced() {
        let mut state = phase3_state();
        state
            .capacity_overrides
            .insert("override-model".into(), 4096);
        let now = Utc::now();
        reduce_event(
            &mut state,
            &phase3_event(
                now,
                CodexEventKind::ModelUpdated,
                serde_json::json!({"model":"override-model"}),
            ),
        );
        assert_eq!(state.context.capacity_tokens.value, Some(4096));
        assert_eq!(
            state.context.capacity_tokens.quality,
            MetricQuality::Derived
        );
        let config = ContextConfig {
            max_context_samples: 2,
            max_compaction_events: 1,
            ..ContextConfig::default()
        };
        for i in 0..3 {
            reduce_event_with_config(
                &mut state,
                &phase3_event(
                    now + chrono::Duration::seconds(i + 1),
                    CodexEventKind::ContextUpdated,
                    serde_json::json!({"active_context_tokens":100 + i as u64,"model_context_window":4096}),
                ),
                &config,
            );
        }
        assert_eq!(state.context_history.len(), 2);
        for i in 0..2 {
            reduce_event_with_config(
                &mut state,
                &phase3_event(
                    now + chrono::Duration::seconds(10 + i),
                    CodexEventKind::CompactionCompleted,
                    serde_json::json!({"before_tokens":100,"after_tokens":50}),
                ),
                &config,
            );
        }
        assert_eq!(state.compaction_history.len(), 1);
    }

    #[test]
    fn rate_limit_percent_and_reset_credit_metadata_are_safe() {
        let now = Utc.timestamp_opt(1_700_000_000, 0).single().unwrap();
        let snapshot = parse_rate_limit_snapshot(
            &serde_json::json!({
                "rateLimits": {"primary": {"usedPercent": 62, "windowDurationMins": 300, "resetsAt": 1_700_001_000}, "planType": "plus"},
                "rateLimitResetCredits": {"availableCount": 2, "credits": [{"id":"secret-id", "expiresAt": 1_700_002_000}]}
            }),
            now,
        );
        let primary = snapshot.primary.as_ref().unwrap();
        assert_eq!(primary.used_percent.value, Some(62.0));
        assert_eq!(primary.remaining_percent.value, Some(38.0));
        assert_eq!(primary.used_percent.quality, MetricQuality::Exact);
        assert_eq!(primary.remaining_percent.quality, MetricQuality::Derived);
        assert_eq!(snapshot.plan_type.value.as_deref(), Some("plus"));
        assert_eq!(snapshot.reset_credits.as_ref().unwrap().available_count, 2);
        assert!(
            !serde_json::to_string(&snapshot)
                .unwrap()
                .contains("secret-id")
        );
    }

    #[test]
    fn sparse_rate_limit_update_preserves_omitted_fields() {
        let now = Utc::now();
        let mut snapshot = parse_rate_limit_snapshot(
            &serde_json::json!({"rateLimits":{"primary":{"usedPercent":20,"windowDurationMins":300,"resetsAt":1700000000},"secondary":{"usedPercent":10},"planType":"pro"}}),
            now,
        );
        merge_rate_limit_update(
            &mut snapshot,
            &serde_json::json!({"rateLimits":{"primary":{"usedPercent":25}}}),
            now + chrono::Duration::seconds(1),
        );
        assert_eq!(
            snapshot.primary.as_ref().unwrap().used_percent.value,
            Some(25.0)
        );
        assert_eq!(
            snapshot
                .primary
                .as_ref()
                .unwrap()
                .window_duration_minutes
                .value,
            Some(300)
        );
        assert_eq!(snapshot.plan_type.value.as_deref(), Some("pro"));
        assert_eq!(
            snapshot.secondary.as_ref().unwrap().used_percent.value,
            Some(10.0)
        );
    }

    #[test]
    fn malformed_percentages_are_unavailable_and_freshness_transitions() {
        let now = Utc::now();
        let mut snapshot = parse_rate_limit_snapshot(
            &serde_json::json!({"rateLimits":{"primary":{"usedPercent":101}}}),
            now,
        );
        assert_eq!(snapshot.primary.as_ref().unwrap().used_percent.value, None);
        update_rate_limit_freshness(
            &mut snapshot,
            now + chrono::Duration::seconds(200),
            chrono::Duration::seconds(180),
            chrono::Duration::seconds(900),
        );
        assert_eq!(snapshot.freshness, RateLimitFreshness::Stale);
        update_rate_limit_freshness(
            &mut snapshot,
            now + chrono::Duration::seconds(901),
            chrono::Duration::seconds(180),
            chrono::Duration::seconds(900),
        );
        assert_eq!(snapshot.freshness, RateLimitFreshness::Expired);
    }

    #[test]
    fn rate_limit_window_accepts_custom_duration_and_past_reset() {
        let now = Utc.timestamp_opt(1_700_000_100, 0).single().unwrap();
        let snapshot = parse_rate_limit_snapshot(
            &serde_json::json!({"rateLimits":{"secondary":{"usedPercent":0,"windowDurationMins":42,"resetsAt":1700000000}}}),
            now,
        );
        let window = snapshot.secondary.unwrap();
        assert_eq!(window.window_duration_minutes.value, Some(42));
        assert!(time_until_reset(window.resets_at.value, now).unwrap() < chrono::Duration::zero());
    }

    #[test]
    fn account_response_uses_nested_type_discriminator() {
        assert_eq!(
            classify_account_response(&serde_json::json!({
                "account": {"type": "chatgpt", "email": "redacted", "planType": "plus"},
                "requiresOpenaiAuth": true
            })),
            AccountMode::ChatGpt
        );
        assert_eq!(
            classify_account_response(&serde_json::json!({"account":{"type":"apiKey"}})),
            AccountMode::ApiKey
        );
        assert_eq!(
            classify_account_response(&serde_json::json!({"account":null})),
            AccountMode::SignedOut
        );
        assert_eq!(
            classify_account_response(&serde_json::json!({"account":{"type":"future"}})),
            AccountMode::Unsupported
        );
        assert_eq!(
            classify_account_response(&serde_json::json!({"account":{}})),
            AccountMode::Malformed
        );
    }

    #[test]
    fn account_monitor_lifecycle_accepts_expected_paths_and_rejects_invalid() {
        let mut lifecycle = AccountMonitorLifecycle::new(AccountMonitorState::Stopped);
        assert!(lifecycle.transition(AccountMonitorState::Starting).is_ok());
        assert!(
            lifecycle
                .transition(AccountMonitorState::Initializing)
                .is_ok()
        );
        assert!(lifecycle.transition(AccountMonitorState::Connected).is_ok());
        assert!(lifecycle.transition(AccountMonitorState::Stopping).is_ok());
        assert!(lifecycle.transition(AccountMonitorState::Stopped).is_ok());
        assert_eq!(
            lifecycle
                .transition(AccountMonitorState::Connected)
                .unwrap_err()
                .from,
            AccountMonitorState::Stopped
        );
        let mut disabled = AccountMonitorLifecycle::new(AccountMonitorState::Disabled);
        assert!(disabled.transition(AccountMonitorState::Starting).is_err());
        assert!(disabled.transition(AccountMonitorState::Stopped).is_ok());
    }

    #[test]
    fn fake_clock_is_monotonic_even_when_wall_clock_moves_back() {
        let base = Utc.timestamp_opt(1_700_000_000, 0).single().unwrap();
        let clock = FakeRuntimeClock::new(base);
        let start = clock.now_monotonic();
        clock.advance(Duration::from_millis(250));
        clock.set_utc(base - chrono::Duration::seconds(30));
        assert_eq!(clock.now_monotonic().elapsed_millis_since(start), Some(250));
        assert!(clock.now_utc() < base);
    }

    #[test]
    fn interval_ledger_supports_union_overlap_and_bounds() {
        let start = Utc.timestamp_opt(1_700_000_000, 0).single().unwrap();
        let mut ledger = IntervalLedger::new(2);
        let make = |offset: i64, end: i64, id: &str| TimingInterval {
            start: start + chrono::Duration::milliseconds(offset),
            end: start + chrono::Duration::milliseconds(end),
            category: OperationKind::Tool,
            operation_id: Some(id.into()),
            parent_id: None,
            quality: MetricQuality::Derived,
        };
        assert!(ledger.insert(make(0, 100, "a")));
        assert!(!ledger.insert(make(0, 100, "a")));
        assert!(ledger.insert(make(50, 150, "b")));
        assert_eq!(
            ledger.overall_union_millis(start, start + chrono::Duration::milliseconds(200)),
            150
        );
        assert_eq!(
            ledger.overlap_millis(start, start + chrono::Duration::milliseconds(200)),
            50
        );
        assert!(ledger.insert(make(200, 250, "c")));
        assert_eq!(ledger.intervals.len(), 2);
    }

    #[test]
    fn pricing_uses_exact_microdollars_and_separates_cached_input() {
        let mut latest = TokenMetrics {
            semantics: TokenSemantics::TurnLocal,
            ..Default::default()
        };
        latest.input.value = Some(1_000_000);
        latest.cached_input.value = Some(100_000);
        latest.output.value = Some(1_000_000);
        let mut cumulative = latest.clone();
        cumulative.semantics = TokenSemantics::Cumulative;
        let summary = calculate_costs(
            &latest,
            &cumulative,
            Some("gpt-5.6-luna"),
            &PricingConfig::default(),
            false,
        );
        assert_eq!(summary.latest_turn.input.value.unwrap().microunits, 900_000);
        assert_eq!(
            summary.latest_turn.cached_input.value.unwrap().microunits,
            10_000
        );
        assert_eq!(
            summary.latest_turn.output.value.unwrap().microunits,
            6_000_000
        );
        assert_eq!(
            summary.latest_turn.total.value.unwrap().microunits,
            6_910_000
        );
        assert_eq!(summary.actual_subscription_charge, "not calculated");
    }

    #[test]
    fn pricing_rejects_unknown_models_and_mixed_history() {
        let mut tokens = TokenMetrics {
            semantics: TokenSemantics::TurnLocal,
            ..Default::default()
        };
        tokens.input.value = Some(1);
        tokens.output.value = Some(1);
        let summary = calculate_costs(
            &tokens,
            &TokenMetrics::default(),
            Some("codex-private-model"),
            &PricingConfig::default(),
            false,
        );
        assert_eq!(
            summary.latest_turn.unavailable_reason,
            Some(CostUnavailableReason::PricingUnavailable)
        );
        let mut cumulative = tokens.clone();
        cumulative.semantics = TokenSemantics::Cumulative;
        let mixed = calculate_costs(
            &tokens,
            &cumulative,
            Some("gpt-5.6-luna"),
            &PricingConfig::default(),
            true,
        );
        assert_eq!(
            mixed.session.unavailable_reason,
            Some(CostUnavailableReason::MixedModelHistoryUnavailable)
        );
    }

    #[test]
    fn pricing_override_is_exact_match_only_and_validated() {
        let mut config = PricingConfig::default();
        config.overrides.insert(
            "custom-model".into(),
            PricingOverride {
                input_per_million: "1.25".into(),
                cached_input_per_million: Some("0.25".into()),
                output_per_million: "5.00".into(),
                reasoning_per_million: None,
                reasoning_billing: ReasoningBilling::IncludedInOutput,
            },
        );
        assert!(validate_pricing_config(&config).is_ok());
        assert_eq!(
            resolve_pricing("custom-model", &config.overrides)
                .unwrap()
                .status,
            PricingStatus::UserOverride
        );
        assert!(resolve_pricing("custom-model-v2", &config.overrides).is_none());
        config
            .overrides
            .get_mut("custom-model")
            .unwrap()
            .input_per_million = "nan".into();
        assert!(validate_pricing_config(&config).is_err());
    }
}
pub mod value;
