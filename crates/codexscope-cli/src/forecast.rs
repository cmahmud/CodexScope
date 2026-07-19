//! In-memory, privacy-safe active-session forecasts.
//!
//! This module consumes only sanitized counters and timestamps.  It never
//! receives rollout text, commands, tool payloads, or credentials.

use crate::openrouter::{OpenRouterModelPricing, OpenRouterPricingRegistry};
use codexscope_core::{SessionSnapshot, SessionStatus, TokenMetrics};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::time::{Duration, Instant};

const MAX_SAMPLES: usize = 360;
const INSTANT_WINDOW: Duration = Duration::from_millis(250);
const SHORT_WINDOW: Duration = Duration::from_secs(2);
const STABLE_WINDOW: Duration = Duration::from_secs(10);
const SAMPLE_RETENTION: Duration = Duration::from_millis(10_250);
const RATE_STALE_AFTER: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq)]
pub struct TokenCounts {
    pub input: u64,
    pub cached_input: u64,
    pub uncached_input: u64,
    pub output: u64,
    pub reasoning: u64,
    pub total: u64,
}

impl TokenCounts {
    fn from_metrics(metrics: &TokenMetrics) -> Self {
        let input = metrics.input.value.unwrap_or(0);
        let cached_input = metrics.cached_input.value.unwrap_or(0);
        let output = metrics.output.value.unwrap_or(0);
        let reasoning = metrics.reasoning.value.unwrap_or(0);
        Self {
            input,
            cached_input,
            uncached_input: input.saturating_sub(cached_input),
            output,
            reasoning,
            total: metrics
                .total
                .value
                .unwrap_or_else(|| input.saturating_add(output).saturating_add(reasoning)),
        }
    }

    pub fn from_session_metrics(metrics: &TokenMetrics) -> Self {
        Self::from_metrics(metrics)
    }

    pub fn from_turn_metrics(metrics: &TokenMetrics) -> Self {
        Self::from_metrics(metrics)
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq)]
pub struct Rates {
    pub total: Option<f64>,
    pub input: Option<f64>,
    pub cached_input: Option<f64>,
    pub uncached_input: Option<f64>,
    pub output: Option<f64>,
    pub reasoning: Option<f64>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub enum MetricState {
    Derived,
    #[default]
    Unavailable,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ThroughputSnapshot {
    pub sample_count: usize,
    pub comparable_samples: usize,
    pub instant: Rates,
    pub short: Rates,
    pub stable: Rates,
    pub primary: Rates,
    pub task: Rates,
    pub quality: MetricState,
    pub window_seconds: f64,
    pub last_sample_age_seconds: Option<f64>,
    pub last_token_update_age_seconds: Option<f64>,
    pub sample_interval_ms: Option<u64>,
    pub sample_source: Option<String>,
    pub latest_sample_changed: bool,
    pub selected_window: String,
    pub freshness: Freshness,
    pub stale_after_seconds: u64,
    pub unavailable_reason: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum Freshness {
    Fresh,
    Aging,
    Stale,
    Unavailable,
}

#[derive(Debug, Clone)]
struct Sample {
    at: Instant,
    session_id: String,
    turn_id: Option<String>,
    counts: TokenCounts,
    compaction_at: Option<chrono::DateTime<chrono::Utc>>,
    source: &'static str,
}

#[derive(Debug, Default)]
pub struct ThroughputTracker {
    samples: VecDeque<Sample>,
    last_session: Option<String>,
    last_turn: Option<String>,
    last_compaction: Option<chrono::DateTime<chrono::Utc>>,
    unavailable_reason: Option<String>,
    last_valid_rates: Rates,
    last_valid_at: Option<Instant>,
    last_sample_at: Option<Instant>,
    last_token_change_at: Option<Instant>,
    last_sample_interval_ms: Option<u64>,
    last_sample_changed: bool,
    last_source: Option<&'static str>,
    peak_rate_total: Option<f64>,
    last_completed_peak_rate: Option<f64>,
    unchanged_samples: usize,
}

impl ThroughputTracker {
    pub fn reset(&mut self, reason: impl Into<String>) {
        self.samples.clear();
        self.last_turn = None;
        self.last_compaction = None;
        self.unavailable_reason = Some(reason.into());
        self.last_valid_rates = Rates::default();
        self.last_valid_at = None;
        self.last_sample_at = None;
        self.last_token_change_at = None;
        self.last_sample_interval_ms = None;
        self.last_sample_changed = false;
        self.last_source = None;
        self.peak_rate_total = None;
        self.last_completed_peak_rate = None;
        self.unchanged_samples = 0;
    }

    #[allow(dead_code)]
    pub fn observe(&mut self, session: &SessionSnapshot, now: Instant) -> bool {
        self.observe_from(session, now, "session_snapshot")
    }

    pub fn observe_from(
        &mut self,
        session: &SessionSnapshot,
        now: Instant,
        source: &'static str,
    ) -> bool {
        let Some(turn) = session
            .timing
            .current_turn
            .as_ref()
            .filter(|turn| turn.total.completed_at.is_none())
        else {
            if self.samples.len() >= 2 {
                self.last_completed_peak_rate = self.peak_rate_total;
            }
            self.samples.clear();
            self.last_session = Some(session.session_id.clone());
            self.last_turn = None;
            self.unavailable_reason = Some("no active turn".into());
            self.last_valid_rates = Rates::default();
            self.last_valid_at = None;
            self.last_sample_at = None;
            self.last_token_change_at = None;
            self.last_source = Some(source);
            self.peak_rate_total = None;
            return false;
        };
        let counts = TokenCounts::from_turn_metrics(&session.latest_turn_tokens);
        let turn_id = turn
            .turn_id
            .clone()
            .or_else(|| turn.total.started_at.map(|at| at.to_rfc3339()));
        if self.last_session.as_deref() != Some(&session.session_id) {
            self.last_completed_peak_rate = self.peak_rate_total;
            self.samples.clear();
            self.last_session = Some(session.session_id.clone());
            self.last_turn = None;
            self.unavailable_reason = Some("sampling discontinuity".into());
            self.peak_rate_total = None;
        }
        if self.last_turn.as_deref() != turn_id.as_deref() {
            self.last_completed_peak_rate = self.peak_rate_total;
            self.samples.clear();
            self.last_turn = turn_id.clone();
            self.unavailable_reason = Some("new turn baseline established".into());
            self.peak_rate_total = None;
        }
        if self.last_compaction != session.last_compaction_at {
            self.last_completed_peak_rate = self.peak_rate_total;
            self.samples.clear();
            self.last_compaction = session.last_compaction_at;
            self.unavailable_reason = Some("sampling discontinuity".into());
            self.peak_rate_total = None;
        }
        if self
            .samples
            .back()
            .is_some_and(|old| now.duration_since(old.at) > SAMPLE_RETENTION)
        {
            self.samples.clear();
            self.unavailable_reason = Some("insufficient comparable samples".into());
            self.last_valid_rates = Rates::default();
            self.last_valid_at = None;
            self.last_token_change_at = None;
            self.peak_rate_total = None;
        }
        let previous = self.samples.back().cloned();
        if previous.as_ref().is_some_and(|old| {
            counts.input < old.counts.input
                || counts.cached_input < old.counts.cached_input
                || counts.output < old.counts.output
                || counts.reasoning < old.counts.reasoning
                || counts.total < old.counts.total
        }) {
            self.samples.clear();
            self.unavailable_reason = Some("counter reset detected".into());
            self.last_valid_rates = Rates::default();
            self.last_valid_at = None;
            self.last_token_change_at = None;
            self.peak_rate_total = None;
        }
        let previous = self.samples.back().cloned();
        let changed = previous.as_ref().is_some_and(|old| old.counts != counts);
        self.last_sample_interval_ms = previous.as_ref().map(|old| {
            now.duration_since(old.at)
                .as_millis()
                .min(u128::from(u64::MAX)) as u64
        });
        if changed || self.last_token_change_at.is_none() {
            self.last_token_change_at = Some(now);
        }
        if changed {
            self.unchanged_samples = 0;
        } else {
            self.unchanged_samples = self.unchanged_samples.saturating_add(1);
        }
        self.samples.push_back(Sample {
            at: now,
            session_id: session.session_id.clone(),
            turn_id,
            counts,
            compaction_at: session.last_compaction_at,
            source,
        });
        while self
            .samples
            .front()
            .is_some_and(|sample| now.duration_since(sample.at) > SAMPLE_RETENTION)
        {
            self.samples.pop_front();
        }
        while self.samples.len() > MAX_SAMPLES {
            self.samples.pop_front();
        }
        self.unavailable_reason = Some("insufficient comparable samples".into());
        self.last_sample_at = Some(now);
        self.last_sample_changed = changed;
        self.last_source = Some(source);
        if let Some(old) = previous {
            let elapsed = now.duration_since(old.at).as_secs_f64();
            if elapsed >= INSTANT_WINDOW.as_secs_f64() {
                if changed || self.last_valid_at.is_none() || self.unchanged_samples >= 2 {
                    self.last_valid_rates = rates_between(&old.counts, &counts, elapsed);
                }
                self.last_valid_at = Some(now);
                self.peak_rate_total = match (self.peak_rate_total, self.last_valid_rates.total) {
                    (Some(previous), Some(current)) => Some(previous.max(current)),
                    (None, current) => current,
                    (current, None) => current,
                };
            }
        }
        true
    }

    pub fn snapshot(&self, now: Instant) -> ThroughputSnapshot {
        let current = self.samples.back();
        let same_segment = |sample: &Sample, last: &Sample| {
            sample.session_id == last.session_id
                && sample.turn_id == last.turn_id
                && sample.compaction_at == last.compaction_at
        };
        let make = |window: Duration| {
            let Some(last) = current else {
                return Rates::default();
            };
            let cutoff = last.at.checked_sub(window).unwrap_or(last.at);
            let Some(first) = self
                .samples
                .iter()
                .find(|sample| sample.at <= cutoff && same_segment(sample, last))
            else {
                return Rates::default();
            };
            let elapsed = last.at.duration_since(first.at).as_secs_f64();
            if elapsed < INSTANT_WINDOW.as_secs_f64() {
                return Rates::default();
            }
            rates_between(&first.counts, &last.counts, elapsed)
        };
        let token_age = self.last_token_change_at.map(|at| now.duration_since(at));
        let stale = token_age.is_none_or(|age| age > RATE_STALE_AFTER);
        let decay = token_age
            .map(|age| (1.0 - age.as_secs_f64() / RATE_STALE_AFTER.as_secs_f64()).clamp(0.0, 1.0))
            .unwrap_or(0.0)
            .max(0.25);
        let retained = |rates: Rates| {
            if stale {
                Rates::default()
            } else {
                scale_rates(rates, decay)
            }
        };
        let instant = if stale {
            Rates::default()
        } else {
            retained(self.last_valid_rates)
        };
        let short_raw = make(SHORT_WINDOW);
        let stable_raw = make(STABLE_WINDOW);
        let task_raw = self
            .samples
            .front()
            .and_then(|first| {
                let last = current?;
                if !same_segment(first, last) {
                    return None;
                }
                let elapsed = last.at.duration_since(first.at).as_secs_f64();
                (elapsed >= INSTANT_WINDOW.as_secs_f64())
                    .then(|| rates_between(&first.counts, &last.counts, elapsed))
            })
            .unwrap_or_default();
        let short = if stale { Rates::default() } else { short_raw };
        let stable = if stale { Rates::default() } else { stable_raw };
        let task = if stale { Rates::default() } else { task_raw };
        let primary = if stable.total.is_some() {
            stable
        } else if short.total.is_some() {
            short
        } else {
            instant
        };
        let valid = self.last_valid_at.is_some_and(|_| !stale);
        ThroughputSnapshot {
            sample_count: self.samples.len(),
            comparable_samples: self.samples.len(),
            instant,
            short,
            stable,
            primary,
            task,
            quality: if valid {
                MetricState::Derived
            } else {
                MetricState::Unavailable
            },
            window_seconds: self
                .samples
                .front()
                .map(|sample| now.duration_since(sample.at).as_secs_f64())
                .unwrap_or(0.0),
            last_sample_age_seconds: self
                .last_sample_at
                .map(|at| now.duration_since(at).as_secs_f64()),
            last_token_update_age_seconds: token_age.map(|age| age.as_secs_f64()),
            sample_interval_ms: self.last_sample_interval_ms,
            sample_source: current
                .map(|sample| sample.source.to_owned())
                .or_else(|| self.last_source.map(str::to_owned)),
            latest_sample_changed: self.last_sample_changed,
            selected_window: if stable.total.is_some() {
                "stable"
            } else if short.total.is_some() {
                "short"
            } else if instant.total.is_some() {
                "instant"
            } else {
                "unavailable"
            }
            .into(),
            freshness: if self.last_sample_at.is_none() {
                Freshness::Unavailable
            } else if stale {
                Freshness::Stale
            } else if token_age.is_some_and(|age| age >= Duration::from_secs(1)) {
                Freshness::Aging
            } else {
                Freshness::Fresh
            },
            stale_after_seconds: RATE_STALE_AFTER.as_secs(),
            unavailable_reason: if valid {
                None
            } else if stale {
                Some("token samples stale".into())
            } else {
                self.unavailable_reason
                    .clone()
                    .or_else(|| Some("insufficient comparable samples".into()))
            },
        }
    }

    pub fn cost_rate(
        &self,
        registry: Option<&OpenRouterPricingRegistry>,
        model: Option<&str>,
        now: Instant,
    ) -> Option<f64> {
        let last = self.samples.back()?;
        let same_segment = |sample: &&Sample| {
            sample.session_id == last.session_id
                && sample.turn_id == last.turn_id
                && sample.compaction_at == last.compaction_at
        };
        let first = [STABLE_WINDOW, SHORT_WINDOW]
            .into_iter()
            .find_map(|window| {
                let cutoff = last.at.checked_sub(window).unwrap_or(last.at);
                self.samples
                    .iter()
                    .find(|sample| sample.at <= cutoff && same_segment(sample))
            })
            .or_else(|| self.samples.iter().rev().nth(1).filter(same_segment))?;
        let elapsed = last.at.duration_since(first.at).as_secs_f64();
        if elapsed < INSTANT_WINDOW.as_secs_f64()
            || self
                .last_token_change_at
                .is_none_or(|at| now.duration_since(at) > RATE_STALE_AFTER)
        {
            return None;
        }
        let before = token_cost(registry, model, first.counts)?.0;
        let after = token_cost(registry, model, last.counts)?.0;
        after
            .checked_sub(before)
            .map(|delta| delta as f64 / elapsed)
    }

    pub fn last_completed_peak_rate(&self) -> Option<f64> {
        self.last_completed_peak_rate
    }
}

fn rates_between(first: &TokenCounts, last: &TokenCounts, elapsed: f64) -> Rates {
    let rate = |a: u64, b: u64| Some(b.saturating_sub(a) as f64 / elapsed);
    Rates {
        total: rate(first.total, last.total),
        input: rate(first.input, last.input),
        cached_input: rate(first.cached_input, last.cached_input),
        uncached_input: rate(first.uncached_input, last.uncached_input),
        output: rate(first.output, last.output),
        reasoning: rate(first.reasoning, last.reasoning),
    }
}

fn scale_rates(rates: Rates, factor: f64) -> Rates {
    let scale = |value: Option<f64>| {
        value
            .map(|v| v * factor)
            .filter(|v| v.is_finite() && *v >= 0.0)
    };
    Rates {
        total: scale(rates.total),
        input: scale(rates.input),
        cached_input: scale(rates.cached_input),
        uncached_input: scale(rates.uncached_input),
        output: scale(rates.output),
        reasoning: scale(rates.reasoning),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ForecastRange<T> {
    pub lower: T,
    pub upper: T,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum ForecastConfidence {
    Low,
    Medium,
    High,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum ForecastLifecycle {
    Starting,
    Active,
    Completed,
    Idle,
    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedLifecycle {
    pub lifecycle: ForecastLifecycle,
    pub turn_key: Option<String>,
    pub started_at: Option<chrono::DateTime<chrono::Utc>>,
    pub reason: Option<String>,
}

pub fn resolve_lifecycle(
    session: &SessionSnapshot,
    completed_hold_active: bool,
    invalidated_turn_key: Option<&str>,
) -> ResolvedLifecycle {
    let current = session.timing.current_turn.as_ref();
    let turn_key = current.and_then(|turn| {
        turn.turn_id
            .clone()
            .or_else(|| turn.total.started_at.map(|at| at.to_rfc3339()))
    });
    let started_at = current.and_then(|turn| turn.total.started_at);
    let key_is_usable = turn_key
        .as_deref()
        .is_some_and(|key| Some(key) != invalidated_turn_key);
    let current_is_active = current.is_some_and(|turn| {
        turn.total.completed_at.is_none()
            && session.status == SessionStatus::Generating
            && key_is_usable
    });

    if current_is_active {
        let (lifecycle, reason) = match started_at {
            Some(started_at) => {
                let elapsed = (chrono::Utc::now() - started_at).num_seconds().max(0);
                if elapsed < 20 {
                    (ForecastLifecycle::Starting, None)
                } else {
                    (ForecastLifecycle::Active, None)
                }
            }
            None => (
                ForecastLifecycle::Starting,
                Some("active turn start unavailable".into()),
            ),
        };
        return ResolvedLifecycle {
            lifecycle,
            turn_key,
            started_at,
            reason,
        };
    }

    if completed_hold_active {
        return ResolvedLifecycle {
            lifecycle: ForecastLifecycle::Completed,
            turn_key: None,
            started_at: None,
            reason: None,
        };
    }

    ResolvedLifecycle {
        lifecycle: ForecastLifecycle::Idle,
        turn_key: None,
        started_at: None,
        reason: Some("no active turn".into()),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CompletionForecast {
    pub lifecycle: ForecastLifecycle,
    pub elapsed_seconds: Option<u64>,
    pub remaining_seconds: Option<u64>,
    pub total_seconds: Option<u64>,
    pub completion_at: Option<chrono::DateTime<chrono::Local>>,
    pub completed_seconds_ago: Option<u64>,
    pub range: Option<ForecastRange<u64>>,
    pub confidence: Option<ForecastConfidence>,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TokenForecast {
    pub current: TokenCounts,
    pub final_estimate: Option<TokenCounts>,
    pub remaining: Option<TokenCounts>,
    pub range: Option<ForecastRange<TokenCounts>>,
    pub confidence: Option<ForecastConfidence>,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CostForecast {
    pub so_far_microusd: Option<u64>,
    pub wall_clock_rate_microusd: Option<f64>,
    pub active_model_rate_microusd: Option<f64>,
    pub remaining_microusd: Option<u64>,
    pub final_microusd: Option<u64>,
    pub range: Option<ForecastRange<u64>>,
    pub coverage_percent: Option<f64>,
    pub confidence: Option<ForecastConfidence>,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CompactionForecast {
    pub used: Option<u64>,
    pub capacity: Option<u64>,
    pub remaining: Option<u64>,
    pub utilization_percent: Option<f64>,
    pub risk: Option<String>,
    pub observed_count: u64,
    pub latest_at: Option<chrono::DateTime<chrono::Utc>>,
    pub before_tokens: Option<u64>,
    pub after_tokens: Option<u64>,
    pub reclaimed_tokens: Option<u64>,
    pub estimated_seconds_to_next: Option<u64>,
    pub estimated_tokens_to_next: Option<u64>,
    pub estimated_additional: Option<u64>,
    pub estimated_final_count: Option<u64>,
    pub confidence: Option<ForecastConfidence>,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ActiveForecast {
    pub lifecycle: ForecastLifecycle,
    pub current: TokenCounts,
    pub throughput: ThroughputSnapshot,
    pub completion: CompletionForecast,
    pub tokens: TokenForecast,
    pub cost: CostForecast,
    pub compaction: CompactionForecast,
}

fn confidence(sample_count: usize) -> ForecastConfidence {
    if sample_count >= 8 {
        ForecastConfidence::Medium
    } else {
        ForecastConfidence::Low
    }
}

pub fn completion_forecast(
    session: &SessionSnapshot,
    throughput: &ThroughputSnapshot,
    baselines: &[u64],
    now: chrono::DateTime<chrono::Local>,
) -> CompletionForecast {
    let elapsed = session
        .timing
        .current_turn
        .as_ref()
        .and_then(|turn| turn.total.started_at)
        .and_then(|at| (chrono::Utc::now() - at).to_std().ok())
        .map(|d| d.as_secs());
    if elapsed.is_none() {
        return CompletionForecast {
            lifecycle: ForecastLifecycle::Active,
            elapsed_seconds: None,
            remaining_seconds: None,
            total_seconds: None,
            completion_at: None,
            completed_seconds_ago: None,
            range: None,
            confidence: None,
            reason: Some("active turn start unavailable".into()),
        };
    }
    let elapsed_value = elapsed.unwrap_or(0);
    if elapsed_value < 20 || throughput.primary.total.is_none() || baselines.is_empty() {
        return CompletionForecast {
            lifecycle: ForecastLifecycle::Active,
            elapsed_seconds: Some(elapsed_value),
            remaining_seconds: None,
            total_seconds: None,
            completion_at: None,
            completed_seconds_ago: None,
            range: None,
            confidence: None,
            reason: Some("waiting for stable rate and comparable completed tasks".into()),
        };
    }
    let mut values = baselines.to_vec();
    values.sort_unstable();
    let median = values[values.len() / 2].max(elapsed_value);
    let q1 = values[values.len() / 4];
    let q3 = values[(values.len() * 3 / 4).min(values.len() - 1)].max(q1);
    let lower = q1.max(elapsed_value);
    let upper = q3.max(median).max(lower);
    let remaining = median.saturating_sub(elapsed_value);
    CompletionForecast {
        lifecycle: ForecastLifecycle::Active,
        elapsed_seconds: Some(elapsed_value),
        remaining_seconds: Some(remaining),
        total_seconds: Some(median),
        completion_at: Some(now + Duration::from_secs(remaining)),
        completed_seconds_ago: None,
        range: Some(ForecastRange { lower, upper }),
        confidence: Some(confidence(baselines.len())),
        reason: None,
    }
}

pub fn token_forecast(current: TokenCounts, baselines: &[TokenCounts]) -> TokenForecast {
    if baselines.is_empty() {
        return TokenForecast {
            current,
            final_estimate: None,
            remaining: None,
            range: None,
            confidence: None,
            reason: Some("no comparable completed task baseline".into()),
        };
    }
    let median = |f: fn(TokenCounts) -> u64| {
        let mut values: Vec<u64> = baselines.iter().copied().map(f).collect();
        values.sort_unstable();
        values[values.len() / 2]
    };
    let final_estimate = TokenCounts {
        input: current.input.max(median(|v| v.input)),
        cached_input: current.cached_input.max(median(|v| v.cached_input)),
        uncached_input: current.uncached_input.max(median(|v| v.uncached_input)),
        output: current.output.max(median(|v| v.output)),
        reasoning: current.reasoning.max(median(|v| v.reasoning)),
        total: current.total.max(median(|v| v.total)),
    };
    if final_estimate.total == current.total {
        return TokenForecast {
            current,
            final_estimate: None,
            remaining: None,
            range: None,
            confidence: None,
            reason: Some("historical baseline does not support a remaining estimate".into()),
        };
    }
    let remaining = TokenCounts {
        input: final_estimate.input.saturating_sub(current.input),
        cached_input: final_estimate
            .cached_input
            .saturating_sub(current.cached_input),
        uncached_input: final_estimate
            .uncached_input
            .saturating_sub(current.uncached_input),
        output: final_estimate.output.saturating_sub(current.output),
        reasoning: final_estimate.reasoning.saturating_sub(current.reasoning),
        total: final_estimate.total.saturating_sub(current.total),
    };
    TokenForecast {
        current,
        final_estimate: Some(final_estimate),
        remaining: Some(remaining),
        range: Some(ForecastRange {
            lower: current,
            upper: final_estimate,
        }),
        confidence: Some(confidence(baselines.len())),
        reason: None,
    }
}

pub fn compaction_forecast(session: &SessionSnapshot) -> CompactionForecast {
    let used = session.context.used_tokens.value;
    let capacity = session.context.capacity_tokens.value;
    let remaining = used.zip(capacity).map(|(u, c)| c.saturating_sub(u));
    let ratio = used.zip(capacity).map(|(u, c)| {
        if c == 0 {
            0.0
        } else {
            u as f64 * 100.0 / c as f64
        }
    });
    let risk = ratio.map(|v| {
        if v >= 95.0 {
            "Critical"
        } else if v >= 85.0 {
            "High"
        } else if v >= 70.0 {
            "Elevated"
        } else {
            "Healthy"
        }
        .into()
    });
    let growth = session.context_history.windows(2).rev().find_map(|pair| {
        if session
            .last_compaction_at
            .is_some_and(|at| pair[0].timestamp <= at)
        {
            return None;
        }
        let elapsed = (pair[1].timestamp - pair[0].timestamp)
            .to_std()
            .ok()?
            .as_secs_f64();
        (elapsed > 0.0 && pair[1].used_tokens >= pair[0].used_tokens)
            .then_some((pair[1].used_tokens - pair[0].used_tokens) as f64 / elapsed)
    });
    let next = remaining
        .zip(growth.filter(|rate| *rate > 0.0))
        .map(|(r, rate)| (r as f64 / rate).ceil() as u64);
    let last = session.compaction_history.last();
    CompactionForecast {
        used,
        capacity,
        remaining,
        utilization_percent: ratio,
        risk,
        observed_count: session.compaction_count.value,
        latest_at: session.last_compaction_at,
        before_tokens: last.and_then(|e| e.before_tokens.value),
        after_tokens: last.and_then(|e| e.after_tokens.value),
        reclaimed_tokens: last.and_then(|e| e.reclaimed_tokens.value),
        estimated_seconds_to_next: next,
        estimated_tokens_to_next: remaining,
        estimated_additional: next.map(|_| 1),
        estimated_final_count: next.map(|_| session.compaction_count.value.saturating_add(1)),
        confidence: next.map(|_| ForecastConfidence::Low),
        reason: if capacity.is_none() {
            Some("context capacity unavailable".into())
        } else if growth.is_none() {
            Some("context growth unavailable".into())
        } else {
            None
        },
    }
}

pub fn token_cost(
    registry: Option<&OpenRouterPricingRegistry>,
    model: Option<&str>,
    counts: TokenCounts,
) -> Option<(u64, u64)> {
    let model = model?;
    let mapping = model_mapping(registry?, model)?;
    let pricing: &OpenRouterModelPricing = mapping.pricing.as_ref()?;
    if mapping.status != crate::openrouter::MappingStatus::Mapped
        || counts.cached_input > counts.input
    {
        return None;
    }
    let component = |tokens: u64, rate: Option<u128>| -> Option<u64> {
        let rate = rate?;
        (u128::from(tokens)
            .checked_mul(rate)?
            .checked_add(500_000_000_000)?
            / 1_000_000_000_000)
            .try_into()
            .ok()
    };
    let total = component(counts.uncached_input, pricing.prompt)?
        .checked_add(component(counts.cached_input, pricing.input_cache_read)?)?
        .checked_add(component(counts.output, pricing.completion)?)?
        .checked_add(if counts.reasoning == 0 {
            0
        } else {
            component(counts.reasoning, pricing.internal_reasoning)?
        })?;
    Some((
        total,
        counts
            .input
            .saturating_add(counts.output)
            .saturating_add(counts.reasoning),
    ))
}

fn model_mapping<'a>(
    registry: &'a OpenRouterPricingRegistry,
    model: &str,
) -> Option<&'a crate::openrouter::OpenRouterModelMapping> {
    let normalized = model.trim().to_ascii_lowercase();
    registry
        .mappings
        .get(&normalized)
        .or_else(|| {
            normalized
                .rsplit_once('/')
                .and_then(|(_, suffix)| registry.mappings.get(suffix))
        })
        .or_else(|| {
            registry.mappings.values().find(|mapping| {
                mapping.openrouter_model_id.as_deref() == Some(normalized.as_str())
                    || mapping.canonical_slug.as_deref() == Some(normalized.as_str())
            })
        })
}

fn pricing_unavailable_reason(
    registry: Option<&OpenRouterPricingRegistry>,
    model: Option<&str>,
    counts: TokenCounts,
) -> &'static str {
    let Some(registry) = registry else {
        return "pricing snapshot unavailable";
    };
    let Some(model) = model else {
        return "model mapping unavailable";
    };
    let Some(mapping) = model_mapping(registry, model) else {
        return "model mapping unavailable";
    };
    let Some(pricing) = mapping.pricing.as_ref() else {
        return "model mapping unavailable";
    };
    if pricing.prompt.is_none() || counts.cached_input > counts.input {
        return "prompt price unavailable";
    }
    if counts.cached_input > 0 && pricing.input_cache_read.is_none() {
        return "cache-read price unavailable";
    }
    if counts.output > 0 && pricing.completion.is_none() {
        return "completion price unavailable";
    }
    if counts.reasoning > 0 && pricing.internal_reasoning.is_none() {
        return "reasoning price unavailable";
    }
    "insufficient cost samples"
}

pub fn active_forecast(
    session: &SessionSnapshot,
    tracker: &ThroughputTracker,
    registry: Option<&OpenRouterPricingRegistry>,
    baselines: &[TokenCounts],
    now: Instant,
    resolved: &ResolvedLifecycle,
) -> ActiveForecast {
    let current = TokenCounts::from_turn_metrics(&session.latest_turn_tokens);
    let throughput = tracker.snapshot(now);
    let duration_baselines: Vec<u64> = session
        .timing
        .recent_turns
        .iter()
        .filter_map(|turn| turn.total.duration.value.map(|d| d.milliseconds / 1_000))
        .filter(|value| *value > 0)
        .collect();
    let lifecycle = resolved.lifecycle;
    let completion = if lifecycle == ForecastLifecycle::Completed {
        let duration = session
            .timing
            .latest_completed_turn
            .as_ref()
            .and_then(|turn| turn.total.duration.value)
            .map(|d| d.milliseconds / 1000);
        CompletionForecast {
            lifecycle,
            elapsed_seconds: duration,
            remaining_seconds: None,
            total_seconds: duration,
            completion_at: None,
            completed_seconds_ago: session
                .timing
                .latest_completed_turn
                .as_ref()
                .and_then(|turn| turn.total.completed_at)
                .and_then(|at| (chrono::Utc::now() - at).to_std().ok())
                .map(|d| d.as_secs()),
            range: None,
            confidence: None,
            reason: duration
                .is_none()
                .then(|| "completed turn duration unavailable".into()),
        }
    } else if lifecycle == ForecastLifecycle::Idle {
        CompletionForecast {
            lifecycle,
            elapsed_seconds: None,
            remaining_seconds: None,
            total_seconds: None,
            completion_at: None,
            completed_seconds_ago: None,
            range: None,
            confidence: None,
            reason: Some("no active turn".into()),
        }
    } else {
        let mut result = completion_forecast(
            session,
            &throughput,
            &duration_baselines,
            chrono::Local::now(),
        );
        result.lifecycle = lifecycle;
        if resolved.reason.is_some() {
            result.reason = resolved.reason.clone();
        }
        result
    };
    let tokens = match lifecycle {
        ForecastLifecycle::Completed => TokenForecast {
            current,
            final_estimate: Some(current),
            remaining: None,
            range: None,
            confidence: None,
            reason: Some("completed turn".into()),
        },
        ForecastLifecycle::Idle => TokenForecast {
            current,
            final_estimate: None,
            remaining: None,
            range: None,
            confidence: None,
            reason: Some("no active turn".into()),
        },
        _ => token_forecast(current, baselines),
    };
    let priced = token_cost(registry, session.model.value.as_deref(), current);
    let unavailable_cost_reason = if lifecycle == ForecastLifecycle::Completed {
        "completed turn"
    } else if lifecycle == ForecastLifecycle::Idle {
        "no active turn"
    } else if registry.is_none() {
        "pricing snapshot unavailable"
    } else if session
        .model
        .value
        .as_deref()
        .is_none_or(|model| !registry.is_some_and(|r| r.mappings.contains_key(model)))
    {
        "model mapping unavailable"
    } else {
        pricing_unavailable_reason(registry, session.model.value.as_deref(), current)
    };
    let cost = priced.map_or_else(
        || CostForecast {
            so_far_microusd: None,
            wall_clock_rate_microusd: None,
            active_model_rate_microusd: None,
            remaining_microusd: None,
            final_microusd: None,
            range: None,
            coverage_percent: None,
            confidence: None,
            reason: Some(unavailable_cost_reason.into()),
        },
        |(value, priced_tokens)| {
            let coverage = if current.total == 0 {
                0.0
            } else {
                priced_tokens as f64 * 100.0 / current.total as f64
            };
            let remaining = (lifecycle != ForecastLifecycle::Completed)
                .then_some(tokens.remaining.as_ref())
                .flatten()
                .and_then(|v| token_cost(registry, session.model.value.as_deref(), *v))
                .map(|v| v.0);
            let final_value = if lifecycle == ForecastLifecycle::Completed {
                Some(value)
            } else {
                remaining.and_then(|v| value.checked_add(v))
            };
            let wall_seconds = session
                .started_at
                .and_then(|at| (chrono::Utc::now() - at).to_std().ok())
                .map(|d| d.as_secs_f64())
                .filter(|v| *v > 0.0);
            let wall_rate = wall_seconds.map(|seconds| value as f64 / seconds);
            let active_rate = tracker
                .cost_rate(registry, session.model.value.as_deref(), now)
                .filter(|v| *v >= 0.0);
            CostForecast {
                so_far_microusd: Some(value),
                wall_clock_rate_microusd: wall_rate,
                active_model_rate_microusd: active_rate,
                remaining_microusd: remaining,
                final_microusd: final_value,
                range: final_value.map(|v| ForecastRange {
                    lower: value,
                    upper: v.saturating_mul(2),
                }),
                coverage_percent: Some(coverage),
                confidence: Some(ForecastConfidence::Low),
                reason: (lifecycle == ForecastLifecycle::Completed)
                    .then(|| "completed turn".into()),
            }
        },
    );
    let compaction = compaction_forecast(session);
    ActiveForecast {
        lifecycle,
        current,
        throughput,
        completion,
        tokens,
        cost,
        compaction,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use codexscope_core::{MetricQuality, MetricValue, SessionStatus, TokenSemantics};

    fn metrics(input: u64, cached: u64, output: u64, reasoning: u64) -> TokenMetrics {
        let exact = |value| MetricValue {
            value: Some(value),
            quality: MetricQuality::Exact,
        };
        TokenMetrics {
            input: exact(input),
            cached_input: exact(cached),
            output: exact(output),
            reasoning: exact(reasoning),
            total: exact(input + output + reasoning),
            semantics: TokenSemantics::Cumulative,
        }
    }

    fn session_with_turn(
        status: SessionStatus,
        key: &str,
        started_at: Option<chrono::DateTime<chrono::Utc>>,
    ) -> SessionSnapshot {
        let summary = codexscope_core::SessionSummary {
            session_id: "lifecycle-test".into(),
            last_modified: chrono::Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: None,
                path: None,
            },
            active: true,
        };
        let mut session = SessionSnapshot::new(
            &summary,
            codexscope_core::Capabilities {
                rollout_jsonl: true,
                app_server: true,
                rate_limits: true,
            },
        );
        session.status = status;
        session.timing.current_turn = Some(codexscope_core::TurnTiming {
            turn_id: Some(key.into()),
            total: codexscope_core::TimingMetric {
                started_at,
                ..Default::default()
            },
            ..Default::default()
        });
        session
    }

    #[test]
    fn lifecycle_resolver_requires_a_real_generating_turn() {
        let mut idle = session_with_turn(SessionStatus::Idle, "stale", Some(chrono::Utc::now()));
        idle.timing.current_turn = None;
        assert_eq!(
            resolve_lifecycle(&idle, false, None).lifecycle,
            ForecastLifecycle::Idle
        );

        let stale = session_with_turn(SessionStatus::Idle, "stale", Some(chrono::Utc::now()));
        assert_eq!(
            resolve_lifecycle(&stale, false, None).lifecycle,
            ForecastLifecycle::Idle
        );

        let starting =
            session_with_turn(SessionStatus::Generating, "new", Some(chrono::Utc::now()));
        let resolved = resolve_lifecycle(&starting, false, None);
        assert_eq!(resolved.lifecycle, ForecastLifecycle::Starting);
        assert_eq!(resolved.turn_key.as_deref(), Some("new"));

        let missing_start = session_with_turn(SessionStatus::Generating, "no-start", None);
        let resolved = resolve_lifecycle(&missing_start, false, None);
        assert_eq!(resolved.lifecycle, ForecastLifecycle::Starting);
        assert!(resolved.reason.is_some());
    }

    #[test]
    fn lifecycle_hold_is_only_completed_then_idle_and_cannot_resurrect() {
        let started = chrono::Utc::now() - chrono::Duration::seconds(30);
        let active = session_with_turn(SessionStatus::Generating, "turn-1", Some(started));
        assert_eq!(
            resolve_lifecycle(&active, false, None).lifecycle,
            ForecastLifecycle::Active
        );

        let mut completed = active.clone();
        completed.status = SessionStatus::Completed;
        completed.timing.current_turn = None;
        completed.timing.latest_completed_turn = Some(Default::default());
        assert_eq!(
            resolve_lifecycle(&completed, true, None).lifecycle,
            ForecastLifecycle::Completed
        );
        assert_eq!(
            resolve_lifecycle(&completed, false, None).lifecycle,
            ForecastLifecycle::Idle
        );

        let heartbeat = session_with_turn(SessionStatus::Generating, "turn-1", Some(started));
        assert_eq!(
            resolve_lifecycle(&heartbeat, false, Some("turn-1")).lifecycle,
            ForecastLifecycle::Idle
        );
    }

    #[test]
    fn idle_forecast_clears_elapsed_and_projection_values() {
        let session = session_with_turn(SessionStatus::Idle, "stale", Some(chrono::Utc::now()));
        let tracker = ThroughputTracker::default();
        let resolved = resolve_lifecycle(&session, false, None);
        let forecast = active_forecast(&session, &tracker, None, &[], Instant::now(), &resolved);
        assert_eq!(forecast.lifecycle, ForecastLifecycle::Idle);
        assert!(forecast.completion.elapsed_seconds.is_none());
        assert!(forecast.completion.remaining_seconds.is_none());
        assert!(forecast.tokens.remaining.is_none());
        assert!(forecast.tokens.final_estimate.is_none());
        assert!(forecast.cost.remaining_microusd.is_none());
        assert!(forecast.cost.final_microusd.is_none());
    }

    #[test]
    fn cached_input_is_a_subset_and_uncached_saturates() {
        let value = TokenCounts::from_metrics(&metrics(10, 20, 3, 2));
        assert_eq!(value.uncached_input, 0);
        assert_eq!(
            TokenCounts::from_session_metrics(&metrics(56_000_000, 0, 0, 0)).total,
            56_000_000
        );
        assert_eq!(
            TokenCounts::from_turn_metrics(&metrics(130_000, 0, 870, 0)).total,
            130_870
        );
    }

    #[test]
    fn throughput_uses_bounded_monotonic_samples() {
        let summary = codexscope_core::SessionSummary {
            session_id: "s".into(),
            last_modified: chrono::Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: None,
                path: None,
            },
            active: true,
        };
        let mut session = SessionSnapshot::new(
            &summary,
            codexscope_core::Capabilities {
                rollout_jsonl: false,
                app_server: false,
                rate_limits: false,
            },
        );
        session.status = SessionStatus::Generating;
        session.timing.current_turn = Some(Default::default());
        session.latest_turn_tokens = metrics(100, 20, 10, 2);
        let mut tracker = ThroughputTracker::default();
        let start = Instant::now();
        tracker.observe(&session, start);
        assert_eq!(tracker.snapshot(start).quality, MetricState::Unavailable);
        session.latest_turn_tokens = metrics(200, 40, 30, 4);
        tracker.observe(&session, start + Duration::from_secs(10));
        let result = tracker.snapshot(start + Duration::from_secs(10));
        assert_eq!(result.quality, MetricState::Derived);
        assert!(result.stable.total.is_some());
        assert!(tracker.samples.len() <= MAX_SAMPLES);
    }

    #[test]
    fn throughput_resets_on_idle_turn_change_counter_reset_and_compaction() {
        let summary = codexscope_core::SessionSummary {
            session_id: "s".into(),
            last_modified: chrono::Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: None,
                path: None,
            },
            active: true,
        };
        let mut session = SessionSnapshot::new(
            &summary,
            codexscope_core::Capabilities {
                rollout_jsonl: true,
                app_server: true,
                rate_limits: true,
            },
        );
        session.status = codexscope_core::SessionStatus::Generating;
        session.timing.current_turn = Some(Default::default());
        session.latest_turn_tokens = metrics(100, 0, 10, 0);
        let mut tracker = ThroughputTracker::default();
        let start = Instant::now();
        tracker.observe(&session, start);
        session.latest_turn_tokens = metrics(200, 0, 20, 0);
        tracker.observe(&session, start + Duration::from_secs(1));
        assert_eq!(
            tracker.snapshot(start + Duration::from_secs(1)).quality,
            MetricState::Derived
        );

        session.timing.current_turn = None;
        session.status = codexscope_core::SessionStatus::Idle;
        tracker.observe(&session, start + Duration::from_secs(2));
        assert_eq!(
            tracker.snapshot(start + Duration::from_secs(2)).quality,
            MetricState::Unavailable
        );

        session.status = codexscope_core::SessionStatus::Generating;
        let new_turn = codexscope_core::TurnTiming {
            turn_id: Some("new-turn".into()),
            ..Default::default()
        };
        session.timing.current_turn = Some(new_turn);
        session.latest_turn_tokens = metrics(10, 0, 1, 0);
        tracker.observe(&session, start + Duration::from_secs(3));
        assert_eq!(
            tracker.snapshot(start + Duration::from_secs(3)).quality,
            MetricState::Unavailable
        );

        session.latest_turn_tokens = metrics(5, 0, 1, 0);
        tracker.observe(&session, start + Duration::from_secs(4));
        assert_eq!(
            tracker.snapshot(start + Duration::from_secs(4)).quality,
            MetricState::Unavailable
        );
        session.last_compaction_at = Some(chrono::Utc::now());
        session.latest_turn_tokens = metrics(15, 0, 2, 0);
        tracker.observe(&session, start + Duration::from_secs(5));
        assert_eq!(
            tracker.snapshot(start + Duration::from_secs(5)).quality,
            MetricState::Unavailable
        );
    }

    #[test]
    fn token_forecast_never_decreases_observed_values() {
        let current = TokenCounts {
            input: 100,
            total: 200,
            ..Default::default()
        };
        let result = token_forecast(
            current,
            &[TokenCounts {
                input: 50,
                total: 150,
                ..Default::default()
            }],
        );
        assert_eq!(result.final_estimate, None);
        assert_eq!(result.remaining, None);
    }

    #[test]
    fn active_token_forecast_does_not_turn_an_exhausted_baseline_into_zero_remaining() {
        let current = TokenCounts {
            input: 10_000,
            output: 500,
            total: 10_500,
            ..Default::default()
        };
        let result = token_forecast(
            current,
            &[TokenCounts {
                input: 1_000,
                output: 100,
                total: 1_100,
                ..Default::default()
            }],
        );
        assert_eq!(result.remaining, None);
        assert_eq!(result.final_estimate, None);
    }

    #[test]
    fn token_cost_accepts_provider_prefixed_codex_model_id() {
        let at = chrono::Utc::now();
        let registry = OpenRouterPricingRegistry {
            schema_version: 1,
            fetched_at: at,
            mappings: [(
                "gpt-5.6-luna".into(),
                crate::openrouter::OpenRouterModelMapping {
                    codex_model_id: "gpt-5.6-luna".into(),
                    openrouter_model_id: Some("openai/gpt-5.6-luna".into()),
                    canonical_slug: None,
                    pricing: Some(crate::openrouter::OpenRouterModelPricing {
                        model_id: "openai/gpt-5.6-luna".into(),
                        canonical_slug: None,
                        prompt: Some(1_000_000_000_000),
                        completion: Some(2_000_000_000_000),
                        internal_reasoning: Some(2_000_000_000_000),
                        input_cache_read: Some(500_000_000_000),
                        input_cache_write: None,
                        request: None,
                    }),
                    fetched_at: at,
                    status: crate::openrouter::MappingStatus::Mapped,
                },
            )]
            .into_iter()
            .collect(),
        };
        let cost = token_cost(
            Some(&registry),
            Some("openai/gpt-5.6-luna"),
            TokenCounts {
                input: 10,
                uncached_input: 10,
                output: 2,
                total: 12,
                ..Default::default()
            },
        );
        assert!(cost.is_some());

        let mut session = active_session_for_rate_tests();
        session.model.value = Some("gpt-5.6-luna".into());
        let mut tracker = ThroughputTracker::default();
        let start = Instant::now();
        tracker.observe(&session, start);
        session.latest_turn_tokens = metrics(100, 0, 0, 0);
        tracker.observe(&session, start + Duration::from_secs(2));
        let rate = tracker
            .cost_rate(
                Some(&registry),
                session.model.value.as_deref(),
                start + Duration::from_secs(2),
            )
            .unwrap();
        assert!((rate - 50.0).abs() < 0.01);
    }

    #[test]
    fn active_forecast_separates_turn_from_session_and_completed_state() {
        let summary = codexscope_core::SessionSummary {
            session_id: "s".into(),
            last_modified: chrono::Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: None,
                path: None,
            },
            active: true,
        };
        let mut session = SessionSnapshot::new(
            &summary,
            codexscope_core::Capabilities {
                rollout_jsonl: true,
                app_server: true,
                rate_limits: true,
            },
        );
        session.tokens = metrics(56_000_000, 0, 0, 0);
        session.latest_turn_tokens = metrics(130_000, 0, 870, 0);
        session.timing.current_turn = Some(Default::default());
        let tracker = ThroughputTracker::default();
        let resolved = resolve_lifecycle(&session, false, None);
        let view = active_forecast(&session, &tracker, None, &[], Instant::now(), &resolved);
        assert_eq!(view.current.total, 130_870);
        assert_ne!(
            view.current.total,
            TokenCounts::from_session_metrics(&session.tokens).total
        );

        session.timing.current_turn = None;
        let mut completed = codexscope_core::TurnTiming::default();
        completed.total.duration.value = Some(codexscope_core::DurationValue {
            milliseconds: 247_000,
        });
        completed.total.completed_at = Some(chrono::Utc::now() - chrono::Duration::seconds(5));
        session.timing.latest_completed_turn = Some(completed);
        let resolved = resolve_lifecycle(&session, true, None);
        let view = active_forecast(&session, &tracker, None, &[], Instant::now(), &resolved);
        assert_eq!(view.lifecycle, ForecastLifecycle::Completed);
        assert_eq!(view.completion.total_seconds, Some(247));
        assert!(view.tokens.remaining.is_none());
        assert!(view.cost.remaining_microusd.is_none());

        session
            .timing
            .latest_completed_turn
            .as_mut()
            .unwrap()
            .total
            .completed_at = Some(chrono::Utc::now() - chrono::Duration::seconds(20));
        let resolved = resolve_lifecycle(&session, false, None);
        let view = active_forecast(&session, &tracker, None, &[], Instant::now(), &resolved);
        assert_eq!(view.lifecycle, ForecastLifecycle::Idle);
    }

    #[test]
    fn compaction_risk_thresholds_are_centralized() {
        let summary = codexscope_core::SessionSummary {
            session_id: "s".into(),
            last_modified: chrono::Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: None,
                path: None,
            },
            active: true,
        };
        let mut session = SessionSnapshot::new(
            &summary,
            codexscope_core::Capabilities {
                rollout_jsonl: false,
                app_server: false,
                rate_limits: false,
            },
        );
        session.context.used_tokens = MetricValue {
            value: Some(90),
            quality: MetricQuality::Exact,
        };
        session.context.capacity_tokens = MetricValue {
            value: Some(100),
            quality: MetricQuality::Exact,
        };
        let result = compaction_forecast(&session);
        assert_eq!(result.risk.as_deref(), Some("High"));
    }

    #[test]
    fn compaction_requires_used_context_and_context_growth() {
        let summary = codexscope_core::SessionSummary {
            session_id: "s".into(),
            last_modified: chrono::Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: None,
                path: None,
            },
            active: true,
        };
        let mut session = SessionSnapshot::new(
            &summary,
            codexscope_core::Capabilities {
                rollout_jsonl: true,
                app_server: true,
                rate_limits: true,
            },
        );
        session.context.capacity_tokens = MetricValue {
            value: Some(258_400),
            quality: MetricQuality::Exact,
        };
        let result = compaction_forecast(&session);
        assert!(result.used.is_none());
        assert!(result.utilization_percent.is_none());
        assert!(result.estimated_seconds_to_next.is_none());
        assert_eq!(result.reason.as_deref(), Some("context growth unavailable"));
    }

    fn active_session_for_rate_tests() -> SessionSnapshot {
        let summary = codexscope_core::SessionSummary {
            session_id: "rate-session".into(),
            last_modified: chrono::Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: Some("safe".into()),
                path: None,
            },
            active: true,
        };
        let mut session = SessionSnapshot::new(
            &summary,
            codexscope_core::Capabilities {
                rollout_jsonl: true,
                app_server: false,
                rate_limits: false,
            },
        );
        session.status = SessionStatus::Generating;
        session.timing.current_turn = Some(codexscope_core::TurnTiming {
            turn_id: Some("rate-turn".into()),
            ..Default::default()
        });
        session.latest_turn_tokens = metrics(0, 0, 0, 0);
        session
    }

    #[test]
    fn throughput_uses_exact_elapsed_delta_and_250ms_instant_window() {
        let mut session = active_session_for_rate_tests();
        let mut tracker = ThroughputTracker::default();
        let start = Instant::now();
        tracker.observe(&session, start);
        session.latest_turn_tokens = metrics(1_000, 0, 0, 0);
        tracker.observe(&session, start + Duration::from_secs(2));
        let view = tracker.snapshot(start + Duration::from_secs(2));
        assert_eq!(view.instant.total, Some(500.0));
        assert_eq!(view.short.total, Some(500.0));
        assert_eq!(view.sample_interval_ms, Some(2_000));
        assert!(view.latest_sample_changed);
    }

    #[test]
    fn stable_window_survives_boundary_jitter() {
        let mut session = active_session_for_rate_tests();
        let mut tracker = ThroughputTracker::default();
        let start = Instant::now();
        tracker.observe(&session, start);
        session.latest_turn_tokens = metrics(1_000, 0, 0, 0);
        tracker.observe(&session, start + Duration::from_millis(10_050));
        let view = tracker.snapshot(start + Duration::from_millis(10_050));
        assert!((view.stable.total.unwrap() - (1_000.0 / 10.05)).abs() < 0.01);
    }

    #[test]
    fn throughput_handles_irregular_intervals_without_startup_spikes() {
        let mut session = active_session_for_rate_tests();
        let mut tracker = ThroughputTracker::default();
        let start = Instant::now();
        tracker.observe(&session, start);
        assert_eq!(tracker.snapshot(start).instant.total, None);
        session.latest_turn_tokens = metrics(1_000, 0, 0, 0);
        tracker.observe(&session, start + Duration::from_millis(1_500));
        let rate = tracker.snapshot(start + Duration::from_millis(1_500));
        assert!((rate.instant.total.unwrap() - (1_000.0 / 1.5)).abs() < 0.01);
        session.latest_turn_tokens = metrics(1_100, 0, 0, 0);
        tracker.observe(&session, start + Duration::from_millis(1_750));
        let rate = tracker.snapshot(start + Duration::from_millis(1_750));
        assert!(rate.instant.total.unwrap().is_finite());
        assert!(rate.instant.total.unwrap() >= 0.0);
    }

    #[test]
    fn unchanged_samples_decay_then_become_stale() {
        let mut session = active_session_for_rate_tests();
        let mut tracker = ThroughputTracker::default();
        let start = Instant::now();
        tracker.observe(&session, start);
        session.latest_turn_tokens = metrics(1_000, 0, 0, 0);
        tracker.observe(&session, start + Duration::from_secs(1));
        tracker.observe(&session, start + Duration::from_secs(2));
        let aging = tracker.snapshot(start + Duration::from_secs(2));
        assert!(aging.primary.total.is_some());
        assert!(aging.primary.total.unwrap() > 0.0);
        assert_eq!(aging.stable.total, None);
        assert_eq!(aging.freshness, Freshness::Aging);
        let stale = tracker.snapshot(start + Duration::from_secs(5));
        assert_eq!(stale.freshness, Freshness::Stale);
        assert_eq!(stale.stable.total, None);
    }

    #[test]
    fn task_rate_is_full_turn_and_not_cumulative_session_rate() {
        let mut session = active_session_for_rate_tests();
        session.tokens = metrics(9_000_000, 0, 0, 0);
        let mut tracker = ThroughputTracker::default();
        let start = Instant::now();
        tracker.observe(&session, start);
        session.latest_turn_tokens = metrics(1_000, 0, 0, 0);
        tracker.observe(&session, start + Duration::from_secs(2));
        let view = tracker.snapshot(start + Duration::from_secs(2));
        assert_eq!(view.task.total, Some(500.0));
        assert_ne!(view.task.total, Some(4_500_000.0));
    }
}
