use crate::openrouter::{
    LifetimeEstimate, LifetimeEstimateDebug, PricingSnapshot, estimate_debug, estimate_lifetime,
};
use chrono::{DateTime, Datelike, Local, NaiveDate, Utc};
use codexscope_core::value::{
    MetricQuality as ValueQuality, PricingRegistry, TokenBuckets, cost_for_buckets,
};
use codexscope_core::{AccountUsageSnapshot, MetricQuality, SessionSnapshot, SessionStatus};
use codexscope_storage::{StoredSession, StoredTurn};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::time::Duration;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UsageTotals {
    pub input: u64,
    pub cached: u64,
    pub output: u64,
    pub reasoning: u64,
    pub tasks: u64,
    pub sessions: u64,
    pub duration_ms: u64,
    pub api_equivalent_microusd: u64,
    pub priced_tokens: u64,
    pub unpriced_tokens: u64,
    pub display_total_override: Option<u64>,
}
impl UsageTotals {
    pub fn total(self) -> u64 {
        if let Some(total) = self.display_total_override {
            return total;
        }
        self.input
            .saturating_add(self.output)
            .saturating_add(self.reasoning)
    }
    fn add_turn(&mut self, t: &StoredTurn) {
        self.input = self.input.saturating_add(t.input_tokens.unwrap_or(0));
        self.cached = self
            .cached
            .saturating_add(t.cached_input_tokens.unwrap_or(0));
        self.output = self.output.saturating_add(t.output_tokens.unwrap_or(0));
        self.reasoning = self
            .reasoning
            .saturating_add(t.reasoning_tokens.unwrap_or(0));
        self.tasks = self
            .tasks
            .saturating_add(u64::from(t.completed_at.is_some()));
        self.duration_ms = self.duration_ms.saturating_add(t.duration_ms.unwrap_or(0));
        self.add_value(
            t.model.as_deref(),
            TokenBuckets {
                input_tokens: t.input_tokens.unwrap_or(0),
                cached_read_tokens: t.cached_input_tokens.unwrap_or(0),
                output_tokens: t.output_tokens.unwrap_or(0),
                reasoning_tokens: t.reasoning_tokens.unwrap_or(0),
                ..Default::default()
            },
        );
    }
    fn add_session(&mut self, s: &StoredSession) {
        self.input = self.input.saturating_add(s.input_tokens);
        self.cached = self.cached.saturating_add(s.cached_input_tokens);
        self.output = self.output.saturating_add(s.output_tokens);
        self.reasoning = self.reasoning.saturating_add(s.reasoning_tokens);
        self.sessions = self.sessions.saturating_add(1);
        self.tasks = self.tasks.saturating_add(s.completed_turns);
        self.duration_ms = self.duration_ms.saturating_add(
            parse_time(s.ended_at.as_deref())
                .zip(parse_time(s.started_at.as_deref()))
                .map(|(e, b)| (e - b).num_milliseconds().max(0) as u64)
                .unwrap_or(0),
        );
        self.add_value(
            s.model.as_deref(),
            TokenBuckets {
                input_tokens: s.input_tokens,
                cached_read_tokens: s.cached_input_tokens,
                output_tokens: s.output_tokens,
                reasoning_tokens: s.reasoning_tokens,
                request_count: s.completed_turns,
                ..Default::default()
            },
        );
    }
    fn add_value(&mut self, model: Option<&str>, buckets: TokenBuckets) {
        let Some(model) = model else {
            self.unpriced_tokens = self
                .unpriced_tokens
                .saturating_add(buckets.billing_style_tokens());
            return;
        };
        let value = cost_for_buckets(
            &PricingRegistry::bundled(),
            model,
            &buckets,
            false,
            ValueQuality::Derived,
        );
        self.api_equivalent_microusd = self
            .api_equivalent_microusd
            .saturating_add(value.total_microusd);
        self.priced_tokens = self.priced_tokens.saturating_add(value.priced_tokens);
        self.unpriced_tokens = self.unpriced_tokens.saturating_add(value.unpriced_tokens);
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Quality {
    Exact,
    CodexReported,
    Derived,
    #[default]
    Unavailable,
}
#[derive(Debug, Clone)]
pub struct Records {
    pub current_streak: u32,
    pub longest_streak: u32,
    pub longest_task: Option<Duration>,
    pub peak_task: Option<u64>,
    pub peak_day: Option<(NaiveDate, u64)>,
    pub peak_day_value_microusd: Option<u64>,
    pub peak_task_value_microusd: Option<u64>,
    pub longest_task_value_microusd: Option<u64>,
}
#[derive(Debug, Clone)]
pub struct RecentSession {
    pub id: String,
    pub project: String,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub duration: Option<Duration>,
    pub tokens: u64,
    pub ended_at: Option<DateTime<Utc>>,
    pub status: String,
    pub api_equivalent_microusd: Option<u64>,
    pub pricing_coverage: Option<f64>,
}
#[derive(Debug, Clone, Default)]
pub struct CostDetail {
    pub tokens_by_model: BTreeMap<String, u64>,
    pub cost_by_model_microusd: BTreeMap<String, u64>,
    pub cost_by_category_microusd: BTreeMap<String, u64>,
    pub rates: BTreeMap<String, (u64, Option<u64>, u64)>,
    pub priced_tokens: u64,
    pub unpriced_tokens: u64,
    pub registry_revision: String,
    pub quality: String,
    pub buckets_by_model: BTreeMap<String, TokenBuckets>,
}
#[derive(Debug, Clone)]
pub struct PreSessionView {
    pub today: UsageTotals,
    pub week: UsageTotals,
    pub all_time: UsageTotals,
    pub active_days: u32,
    pub average_day: u64,
    pub first_tracked: Option<NaiveDate>,
    pub records: Records,
    pub recent: Option<RecentSession>,
    pub history_enabled: bool,
    pub quality: Quality,
    pub source: SourceKind,
    pub truncated: bool,
    pub cost_detail: CostDetail,
    pub account_usage: Option<AccountUsageSnapshot>,
    pub local_all_time_tokens: u64,
    pub openrouter_estimate: Option<LifetimeEstimate>,
    pub openrouter_estimate_debug: Option<LifetimeEstimateDebug>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SourceKind {
    Account,
    Persistent,
    CurrentRun,
    Mixed,
    Empty,
    #[default]
    Unavailable,
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SanitizedSessionRecord {
    pub session_id: String,
    pub project: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    pub last_activity_at: Option<DateTime<Utc>>,
    pub status: String,
    pub input: u64,
    pub cached: u64,
    pub output: u64,
    pub reasoning: u64,
    pub completed_tasks: u64,
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SanitizedTaskRecord {
    pub session_id: String,
    pub task_key: String,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub duration_ms: Option<u64>,
    pub input: Option<u64>,
    pub cached: Option<u64>,
    pub output: Option<u64>,
    pub reasoning: Option<u64>,
    pub model: Option<String>,
    pub quality: Quality,
    pub complete: bool,
}
pub trait MetricsHistorySource {
    fn sessions(&self) -> Vec<SanitizedSessionRecord>;
    fn tasks(&self) -> Vec<SanitizedTaskRecord>;
    fn source_kind(&self) -> SourceKind;
    fn truncated(&self) -> bool {
        false
    }
}
#[derive(Debug, Clone, Default)]
pub struct StoredMetricsSource {
    pub sessions: Vec<SanitizedSessionRecord>,
    pub tasks: Vec<SanitizedTaskRecord>,
    pub kind: SourceKind,
    pub was_truncated: bool,
}
impl MetricsHistorySource for StoredMetricsSource {
    fn sessions(&self) -> Vec<SanitizedSessionRecord> {
        self.sessions.clone()
    }
    fn tasks(&self) -> Vec<SanitizedTaskRecord> {
        self.tasks.clone()
    }
    fn source_kind(&self) -> SourceKind {
        self.kind
    }
    fn truncated(&self) -> bool {
        self.was_truncated
    }
}
#[derive(Debug, Clone)]
pub struct RuntimeMetricsSource {
    sessions: VecDeque<SanitizedSessionRecord>,
    tasks: VecDeque<SanitizedTaskRecord>,
    max_sessions: usize,
    max_tasks: usize,
    truncated: bool,
}
impl RuntimeMetricsSource {
    pub fn new(max_sessions: usize, max_tasks: usize) -> Self {
        Self {
            sessions: VecDeque::new(),
            tasks: VecDeque::new(),
            max_sessions: max_sessions.max(1),
            max_tasks: max_tasks.max(1),
            truncated: false,
        }
    }
    pub fn observe_snapshot(&mut self, snapshot: &SessionSnapshot) -> bool {
        let session = SanitizedSessionRecord {
            session_id: snapshot.session_id.clone(),
            project: snapshot.project.display_name.clone(),
            model: snapshot.model.value.clone(),
            effort: snapshot.reasoning_effort.value.clone(),
            started_at: snapshot.started_at,
            ended_at: matches!(
                snapshot.status,
                SessionStatus::Completed | SessionStatus::Disconnected
            )
            .then_some(snapshot.last_activity_at)
            .flatten(),
            last_activity_at: snapshot.last_activity_at,
            status: format!("{:?}", snapshot.status),
            input: snapshot.tokens.input.value.unwrap_or(0),
            cached: snapshot.tokens.cached_input.value.unwrap_or(0),
            output: snapshot.tokens.output.value.unwrap_or(0),
            reasoning: snapshot.tokens.reasoning.value.unwrap_or(0),
            completed_tasks: snapshot.timing.completed_turns,
        };
        let mut changed = self.upsert_session(session);
        if let Some(turn) = snapshot.timing.latest_completed_turn.as_ref() {
            if let Some(completed_at) = turn.total.completed_at {
                let key = turn
                    .turn_id
                    .clone()
                    .or_else(|| {
                        turn.total.started_at.map(|started| {
                            format!("{}:{}", started.to_rfc3339(), completed_at.to_rfc3339())
                        })
                    })
                    .unwrap_or_else(|| completed_at.to_rfc3339());
                let task = SanitizedTaskRecord {
                    session_id: snapshot.session_id.clone(),
                    task_key: key,
                    started_at: turn.total.started_at,
                    completed_at: Some(completed_at),
                    duration_ms: turn.total.duration.value.map(|d| d.milliseconds),
                    input: snapshot.latest_turn_tokens.input.value,
                    cached: snapshot.latest_turn_tokens.cached_input.value,
                    output: snapshot.latest_turn_tokens.output.value,
                    reasoning: snapshot.latest_turn_tokens.reasoning.value,
                    model: turn
                        .model
                        .value
                        .clone()
                        .or_else(|| snapshot.model.value.clone()),
                    quality: quality_from_metrics(snapshot),
                    complete: true,
                };
                changed |= self.upsert_task(task);
            }
        }
        if let Some(turn) = snapshot.timing.current_turn.as_ref() {
            if turn.total.completed_at.is_none() {
                let key = format!(
                    "incomplete:{}",
                    turn.turn_id
                        .clone()
                        .or_else(|| turn.total.started_at.map(|v| v.to_rfc3339()))
                        .unwrap_or_else(|| "unknown".into())
                );
                changed |= self.upsert_task(SanitizedTaskRecord {
                    session_id: snapshot.session_id.clone(),
                    task_key: key,
                    started_at: turn.total.started_at,
                    completed_at: None,
                    duration_ms: None,
                    input: snapshot.latest_turn_tokens.input.value,
                    cached: snapshot.latest_turn_tokens.cached_input.value,
                    output: snapshot.latest_turn_tokens.output.value,
                    reasoning: snapshot.latest_turn_tokens.reasoning.value,
                    model: turn
                        .model
                        .value
                        .clone()
                        .or_else(|| snapshot.model.value.clone()),
                    quality: quality_from_metrics(snapshot),
                    complete: false,
                });
            }
        }
        changed
    }
    fn upsert_session(&mut self, value: SanitizedSessionRecord) -> bool {
        if let Some(existing) = self
            .sessions
            .iter_mut()
            .find(|s| s.session_id == value.session_id)
        {
            if *existing == value {
                return false;
            }
            *existing = value;
            return true;
        }
        self.sessions.push_back(value);
        self.trim();
        true
    }
    fn upsert_task(&mut self, value: SanitizedTaskRecord) -> bool {
        if let Some(existing) = self
            .tasks
            .iter_mut()
            .find(|t| t.session_id == value.session_id && t.task_key == value.task_key)
        {
            if *existing == value {
                return false;
            }
            *existing = value;
            return true;
        }
        self.tasks.push_back(value);
        self.trim();
        true
    }
    fn trim(&mut self) {
        while self.sessions.len() > self.max_sessions {
            self.sessions.pop_front();
            self.truncated = true;
        }
        while self.tasks.len() > self.max_tasks {
            self.tasks.pop_front();
            self.truncated = true;
        }
    }
}
impl MetricsHistorySource for RuntimeMetricsSource {
    fn sessions(&self) -> Vec<SanitizedSessionRecord> {
        self.sessions.iter().cloned().collect()
    }
    fn tasks(&self) -> Vec<SanitizedTaskRecord> {
        self.tasks.iter().cloned().collect()
    }
    fn source_kind(&self) -> SourceKind {
        SourceKind::CurrentRun
    }
    fn truncated(&self) -> bool {
        self.truncated
    }
}
#[derive(Debug, Clone)]
pub struct CombinedMetricsSource {
    sessions: Vec<SanitizedSessionRecord>,
    tasks: Vec<SanitizedTaskRecord>,
    kind: SourceKind,
    was_truncated: bool,
}
impl CombinedMetricsSource {
    pub fn new<P: MetricsHistorySource, R: MetricsHistorySource>(
        persistent: &P,
        runtime: &R,
    ) -> Self {
        let mut sessions = persistent.sessions();
        for value in runtime.sessions() {
            if let Some(existing) = sessions
                .iter_mut()
                .find(|s| s.session_id == value.session_id)
            {
                *existing = value;
            } else {
                sessions.push(value);
            }
        }
        let mut tasks = persistent.tasks();
        for value in runtime.tasks() {
            if let Some(existing) = tasks
                .iter_mut()
                .find(|t| t.session_id == value.session_id && t.task_key == value.task_key)
            {
                *existing = value;
            } else {
                tasks.push(value);
            }
        }
        let kind = if sessions.is_empty() && tasks.is_empty() {
            SourceKind::Empty
        } else if persistent.sessions().is_empty() && persistent.tasks().is_empty() {
            SourceKind::CurrentRun
        } else if runtime.sessions().is_empty() && runtime.tasks().is_empty() {
            SourceKind::Persistent
        } else {
            SourceKind::Mixed
        };
        Self {
            sessions,
            tasks,
            kind,
            was_truncated: persistent.truncated() || runtime.truncated(),
        }
    }
}
impl MetricsHistorySource for CombinedMetricsSource {
    fn sessions(&self) -> Vec<SanitizedSessionRecord> {
        self.sessions.clone()
    }
    fn tasks(&self) -> Vec<SanitizedTaskRecord> {
        self.tasks.clone()
    }
    fn source_kind(&self) -> SourceKind {
        self.kind
    }
    fn truncated(&self) -> bool {
        self.was_truncated
    }
}
pub fn aggregate_source<S: MetricsHistorySource>(
    source: &S,
    now: DateTime<Local>,
    history_enabled: bool,
) -> PreSessionView {
    let sessions = source
        .sessions()
        .into_iter()
        .map(to_stored_session)
        .collect::<Vec<_>>();
    let tasks = source
        .tasks()
        .into_iter()
        .map(to_stored_task)
        .collect::<Vec<_>>();
    let mut view = aggregate(&sessions, &tasks, now);
    view.history_enabled = history_enabled;
    view.source = source.source_kind();
    view.truncated = source.truncated();
    if !history_enabled {
        view.first_tracked = None;
        view.records.current_streak = 0;
        view.records.longest_streak = 0;
    }
    view
}
fn to_stored_session(s: SanitizedSessionRecord) -> StoredSession {
    StoredSession {
        session_id: s.session_id,
        project: s.project.unwrap_or_else(|| "Codex session".into()),
        surface: "Cli".into(),
        started_at: s.started_at.map(|v| v.to_rfc3339()),
        ended_at: s.ended_at.map(|v| v.to_rfc3339()),
        last_activity_at: s.last_activity_at.map(|v| v.to_rfc3339()),
        status: s.status,
        model: s.model,
        reasoning_effort: s.effort,
        completed_turns: s.completed_tasks,
        input_tokens: s.input,
        cached_input_tokens: s.cached,
        output_tokens: s.output,
        reasoning_tokens: s.reasoning,
        total_tokens: s.input.saturating_add(s.output).saturating_add(s.reasoning),
        known_cost_microunits: None,
        unpriced_tokens: 0,
        updated_at: s
            .last_activity_at
            .map(|v| v.to_rfc3339())
            .unwrap_or_default(),
    }
}
fn to_stored_task(t: SanitizedTaskRecord) -> StoredTurn {
    StoredTurn {
        session_id: t.session_id,
        turn_key: t.task_key,
        started_at: t.started_at.map(|v| v.to_rfc3339()),
        completed_at: t.completed_at.map(|v| v.to_rfc3339()),
        duration_ms: t.duration_ms,
        first_model_event_latency_ms: None,
        busy_ms: None,
        unaccounted_ms: None,
        command_ms: None,
        unique_command_ms: None,
        tool_ms: None,
        unique_tool_ms: None,
        unique_mcp_ms: None,
        unique_web_search_ms: None,
        approval_wait_ms: None,
        user_wait_ms: None,
        model_active_ms: None,
        throughput: None,
        input_tokens: t.input,
        cached_input_tokens: t.cached,
        output_tokens: t.output,
        reasoning_tokens: t.reasoning,
        model: t.model,
        cost_microunits: None,
        quality: format!("{:?}", t.quality),
        completion_status: if t.complete {
            "completed".into()
        } else {
            "incomplete".into()
        },
    }
}
pub fn empty(history_enabled: bool) -> PreSessionView {
    PreSessionView {
        today: UsageTotals::default(),
        week: UsageTotals::default(),
        all_time: UsageTotals::default(),
        active_days: 0,
        average_day: 0,
        first_tracked: None,
        records: Records {
            current_streak: 0,
            longest_streak: 0,
            longest_task: None,
            peak_task: None,
            peak_day: None,
            peak_day_value_microusd: None,
            peak_task_value_microusd: None,
            longest_task_value_microusd: None,
        },
        recent: None,
        history_enabled,
        quality: Quality::Unavailable,
        source: if history_enabled {
            SourceKind::Empty
        } else {
            SourceKind::Unavailable
        },
        truncated: false,
        cost_detail: CostDetail::default(),
        account_usage: None,
        local_all_time_tokens: 0,
        openrouter_estimate: None,
        openrouter_estimate_debug: None,
    }
}
pub fn aggregate(
    sessions: &[StoredSession],
    turns: &[StoredTurn],
    now: chrono::DateTime<Local>,
) -> PreSessionView {
    let today = now.date_naive();
    let week_start = today - chrono::Duration::days(today.weekday().num_days_from_monday() as i64);
    let mut day_totals: HashMap<NaiveDate, u64> = HashMap::new();
    let mut day_costs: HashMap<NaiveDate, u64> = HashMap::new();
    let mut active = HashSet::new();
    let mut today_totals = UsageTotals::default();
    let mut week = UsageTotals::default();
    let mut all_turns = UsageTotals::default();
    let mut durations = Vec::new();
    let mut peak_task = None;
    let mut peak_task_value = None;
    let mut keys = HashSet::new();
    for t in turns {
        if !keys.insert((t.session_id.clone(), t.turn_key.clone())) {
            continue;
        }
        let Some(completed) = parse_time(t.completed_at.as_deref()) else {
            continue;
        };
        let date = completed.with_timezone(&Local).date_naive();
        let mut part = UsageTotals::default();
        part.add_turn(t);
        all_turns.input = all_turns.input.saturating_add(part.input);
        all_turns.cached = all_turns.cached.saturating_add(part.cached);
        all_turns.output = all_turns.output.saturating_add(part.output);
        all_turns.reasoning = all_turns.reasoning.saturating_add(part.reasoning);
        all_turns.tasks = all_turns.tasks.saturating_add(1);
        all_turns.duration_ms = all_turns.duration_ms.saturating_add(part.duration_ms);
        let total = part.total();
        let task_buckets = TokenBuckets {
            input_tokens: t.input_tokens.unwrap_or(0),
            cached_read_tokens: t.cached_input_tokens.unwrap_or(0),
            output_tokens: t.output_tokens.unwrap_or(0),
            reasoning_tokens: t.reasoning_tokens.unwrap_or(0),
            ..Default::default()
        };
        let task_cost = t.model.as_deref().map(|m| {
            cost_for_buckets(
                &PricingRegistry::bundled(),
                m,
                &task_buckets,
                false,
                ValueQuality::Derived,
            )
            .total_microusd
        });
        *day_totals.entry(date).or_default() = day_totals
            .get(&date)
            .copied()
            .unwrap_or(0)
            .saturating_add(total);
        active.insert(date);
        if let Some(cost) = task_cost {
            *day_costs.entry(date).or_default() += cost;
        }
        if date == today {
            merge(&mut today_totals, part)
        }
        if date >= week_start && date <= today {
            merge(&mut week, part)
        }
        if let Some(ms) = t.duration_ms {
            durations.push(ms)
        }
        if peak_task.is_none_or(|v| total >= v) {
            peak_task = Some(total);
            peak_task_value = task_cost;
        }
    }
    let mut all = UsageTotals::default();
    let registry = PricingRegistry::bundled();
    let mut cost_detail = CostDetail {
        registry_revision: "bundled-2026-07-17".into(),
        quality: "Derived".into(),
        ..Default::default()
    };
    for s in sessions {
        all.add_session(s);
        let buckets = TokenBuckets {
            input_tokens: s.input_tokens,
            cached_read_tokens: s.cached_input_tokens,
            output_tokens: s.output_tokens,
            reasoning_tokens: s.reasoning_tokens,
            request_count: s.completed_turns,
            ..Default::default()
        };
        if let Some(model) = s.model.as_deref() {
            let c = cost_for_buckets(&registry, model, &buckets, false, ValueQuality::Derived);
            let key = PricingRegistry::canonicalize(model).unwrap_or_else(|| model.to_owned());
            *cost_detail.tokens_by_model.entry(key.clone()).or_default() +=
                buckets.billing_style_tokens();
            let aggregate = cost_detail.buckets_by_model.entry(key.clone()).or_default();
            aggregate.input_tokens = aggregate.input_tokens.saturating_add(buckets.input_tokens);
            aggregate.cached_read_tokens = aggregate
                .cached_read_tokens
                .saturating_add(buckets.cached_read_tokens);
            aggregate.cache_write_tokens = aggregate
                .cache_write_tokens
                .saturating_add(buckets.cache_write_tokens);
            aggregate.output_tokens = aggregate
                .output_tokens
                .saturating_add(buckets.output_tokens);
            aggregate.reasoning_tokens = aggregate
                .reasoning_tokens
                .saturating_add(buckets.reasoning_tokens);
            *cost_detail
                .cost_by_model_microusd
                .entry(key.clone())
                .or_default() += c.total_microusd;
            *cost_detail
                .cost_by_category_microusd
                .entry("uncached_input".into())
                .or_default() += c.uncached_input_microusd;
            *cost_detail
                .cost_by_category_microusd
                .entry("cached_read".into())
                .or_default() += c.cached_read_microusd;
            *cost_detail
                .cost_by_category_microusd
                .entry("output".into())
                .or_default() += c.output_microusd;
            *cost_detail
                .cost_by_category_microusd
                .entry("reasoning".into())
                .or_default() += c.reasoning_microusd;
            cost_detail.priced_tokens += c.priced_tokens;
            cost_detail.unpriced_tokens += c.unpriced_tokens;
            if let Some(price) =
                PricingRegistry::canonicalize(model).and_then(|id| registry.get(&id))
            {
                cost_detail.rates.insert(
                    key,
                    (
                        price.uncached_input_per_million_microusd,
                        price.cached_read_per_million_microusd,
                        price.output_per_million_microusd,
                    ),
                );
            }
        } else {
            cost_detail.unpriced_tokens += buckets.billing_style_tokens();
        }
    }
    if all.total() == 0 {
        all = all_turns
    }
    all.sessions = sessions.len() as u64;
    let mut days: Vec<_> = active.iter().copied().collect();
    days.sort_unstable();
    let longest = streak(&days);
    let current = current_streak(today, &active);
    let peak_day = day_totals
        .iter()
        .max_by(|(ad, av), (bd, bv)| av.cmp(bv).then_with(|| ad.cmp(bd)))
        .map(|(d, v)| (*d, *v));
    let longest_task_value = turns
        .iter()
        .filter(|t| t.completed_at.is_some())
        .max_by_key(|t| t.duration_ms.unwrap_or(0))
        .and_then(|t| {
            let b = TokenBuckets {
                input_tokens: t.input_tokens.unwrap_or(0),
                cached_read_tokens: t.cached_input_tokens.unwrap_or(0),
                output_tokens: t.output_tokens.unwrap_or(0),
                reasoning_tokens: t.reasoning_tokens.unwrap_or(0),
                ..Default::default()
            };
            t.model.as_deref().map(|m| {
                cost_for_buckets(
                    &PricingRegistry::bundled(),
                    m,
                    &b,
                    false,
                    ValueQuality::Derived,
                )
                .total_microusd
            })
        });
    let recent = sessions
        .iter()
        .max_by_key(|s| parse_time(s.last_activity_at.as_deref()))
        .map(|s| RecentSession {
            id: s.session_id.clone(),
            project: s.project.clone(),
            model: s.model.clone(),
            effort: s.reasoning_effort.clone(),
            duration: parse_time(s.ended_at.as_deref())
                .zip(parse_time(s.started_at.as_deref()))
                .and_then(|(e, b)| (e >= b).then(|| (e - b).to_std().ok()).flatten()),
            tokens: s
                .input_tokens
                .saturating_add(s.output_tokens)
                .saturating_add(s.reasoning_tokens),
            ended_at: parse_time(s.ended_at.as_deref()),
            status: s.status.clone(),
            api_equivalent_microusd: {
                let b = TokenBuckets {
                    input_tokens: s.input_tokens,
                    cached_read_tokens: s.cached_input_tokens,
                    output_tokens: s.output_tokens,
                    reasoning_tokens: s.reasoning_tokens,
                    ..Default::default()
                };
                s.model
                    .as_deref()
                    .map(|m| {
                        cost_for_buckets(
                            &PricingRegistry::bundled(),
                            m,
                            &b,
                            false,
                            ValueQuality::Derived,
                        )
                    })
                    .and_then(|c| (c.priced_tokens > 0).then_some(c.total_microusd))
            },
            pricing_coverage: {
                let b = TokenBuckets {
                    input_tokens: s.input_tokens,
                    cached_read_tokens: s.cached_input_tokens,
                    output_tokens: s.output_tokens,
                    reasoning_tokens: s.reasoning_tokens,
                    ..Default::default()
                };
                s.model.as_deref().map(|m| {
                    let c = cost_for_buckets(
                        &PricingRegistry::bundled(),
                        m,
                        &b,
                        false,
                        ValueQuality::Derived,
                    );
                    if b.billing_style_tokens() == 0 {
                        0.0
                    } else {
                        c.priced_tokens as f64 * 100.0 / b.billing_style_tokens() as f64
                    }
                })
            },
        });
    let week_days = day_totals
        .keys()
        .filter(|d| **d >= week_start && **d <= today)
        .count() as u32;
    let quality = if sessions.is_empty() && turns.is_empty() {
        Quality::Unavailable
    } else if turns.iter().any(|t| t.quality != "Exact") {
        Quality::Derived
    } else {
        Quality::Exact
    };
    let local_all_time_tokens = all.total();
    PreSessionView {
        today: today_totals,
        week,
        all_time: all,
        active_days: week_days,
        average_day: if week_days == 0 {
            0
        } else {
            week.total() / u64::from(week_days)
        },
        first_tracked: sessions
            .iter()
            .filter_map(|s| parse_time(s.started_at.as_deref()))
            .map(|d| d.with_timezone(&Local).date_naive())
            .min(),
        records: Records {
            current_streak: current,
            longest_streak: longest,
            longest_task: durations.into_iter().max().map(Duration::from_millis),
            peak_task,
            peak_day,
            peak_day_value_microusd: peak_day.and_then(|(d, _)| day_costs.get(&d).copied()),
            peak_task_value_microusd: peak_task_value,
            longest_task_value_microusd: longest_task_value,
        },
        recent,
        history_enabled: true,
        quality,
        source: SourceKind::Persistent,
        truncated: false,
        cost_detail,
        account_usage: None,
        local_all_time_tokens,
        openrouter_estimate: None,
        openrouter_estimate_debug: None,
    }
}

pub fn apply_account_usage(view: &mut PreSessionView, usage: &AccountUsageSnapshot) {
    view.account_usage = Some(usage.clone());
    let available = matches!(
        usage.availability,
        codexscope_core::AccountUsageAvailability::Available
            | codexscope_core::AccountUsageAvailability::Stale
    );
    if !available {
        return;
    }
    view.quality = Quality::CodexReported;
    view.source = SourceKind::Account;
    if let Some(total) = usage.lifetime_tokens {
        view.all_time.display_total_override = Some(total);
    }
    let mut buckets = usage.daily_usage_buckets.clone().unwrap_or_default();
    buckets.sort_by(|a, b| a.start_date.cmp(&b.start_date));
    if let Some(today) = buckets.iter().find(|bucket| {
        NaiveDate::parse_from_str(&bucket.start_date, "%Y-%m-%d").ok()
            == Some(Local::now().date_naive())
    }) {
        view.today.display_total_override = Some(today.tokens);
    }
    let week_start = Local::now().date_naive() - chrono::Duration::days(6);
    let week_total = buckets
        .iter()
        .filter_map(|bucket| {
            let date = NaiveDate::parse_from_str(&bucket.start_date, "%Y-%m-%d").ok()?;
            (date >= week_start && date <= Local::now().date_naive()).then_some(bucket.tokens)
        })
        .fold(0_u64, u64::saturating_add);
    if usage.daily_usage_buckets.is_some() {
        view.week.display_total_override = Some(week_total);
        view.active_days = buckets.iter().filter(|bucket| bucket.tokens > 0).count() as u32;
        view.average_day = if view.active_days == 0 {
            0
        } else {
            week_total / u64::from(view.active_days)
        };
    }
    if let Some(value) = usage.current_streak_days {
        view.records.current_streak = value.min(u64::from(u32::MAX)) as u32;
    }
    if let Some(value) = usage.longest_streak_days {
        view.records.longest_streak = value.min(u64::from(u32::MAX)) as u32;
    }
    if let Some(value) = usage.longest_running_turn_seconds {
        view.records.longest_task = Some(Duration::from_secs(value));
    }
    if let Some(value) = usage.peak_daily_tokens {
        view.records.peak_day = Some((
            buckets
                .iter()
                .max_by_key(|bucket| bucket.tokens)
                .and_then(|bucket| NaiveDate::parse_from_str(&bucket.start_date, "%Y-%m-%d").ok())
                .unwrap_or_else(|| Local::now().date_naive()),
            value,
        ));
    }
}

pub fn apply_openrouter_pricing(view: &mut PreSessionView, pricing: &PricingSnapshot) {
    let mut estimate = estimate_lifetime(
        pricing.registry.as_ref(),
        &view.cost_detail.buckets_by_model,
        view.account_usage
            .as_ref()
            .and_then(|usage| usage.lifetime_tokens),
    );
    if pricing.error.is_some() {
        estimate.error = pricing.error.clone();
    }
    view.openrouter_estimate_debug = Some(estimate_debug(pricing.registry.as_ref(), &estimate));
    view.openrouter_estimate = Some(estimate);
}
fn quality_from_metrics(snapshot: &SessionSnapshot) -> Quality {
    let qualities = [
        snapshot.latest_turn_tokens.input.quality,
        snapshot.latest_turn_tokens.cached_input.quality,
        snapshot.latest_turn_tokens.output.quality,
        snapshot.latest_turn_tokens.reasoning.quality,
    ];
    if qualities.iter().all(|q| *q == MetricQuality::Exact) {
        Quality::Exact
    } else {
        Quality::Derived
    }
}
fn merge(a: &mut UsageTotals, b: UsageTotals) {
    a.input = a.input.saturating_add(b.input);
    a.cached = a.cached.saturating_add(b.cached);
    a.output = a.output.saturating_add(b.output);
    a.reasoning = a.reasoning.saturating_add(b.reasoning);
    a.tasks = a.tasks.saturating_add(b.tasks);
    a.duration_ms = a.duration_ms.saturating_add(b.duration_ms);
    a.api_equivalent_microusd = a
        .api_equivalent_microusd
        .saturating_add(b.api_equivalent_microusd);
    a.priced_tokens = a.priced_tokens.saturating_add(b.priced_tokens);
    a.unpriced_tokens = a.unpriced_tokens.saturating_add(b.unpriced_tokens)
}
fn parse_time(v: Option<&str>) -> Option<DateTime<Utc>> {
    v.and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc))
}
fn streak(days: &[NaiveDate]) -> u32 {
    let mut best = 0;
    let mut run = 0;
    for p in days.windows(2) {
        run = if p[1] - p[0] == chrono::Duration::days(1) {
            run + 1
        } else {
            1
        };
        best = best.max(run)
    }
    if !days.is_empty() { best.max(1) } else { 0 }
}
fn current_streak(today: NaiveDate, active: &HashSet<NaiveDate>) -> u32 {
    if !active.contains(&today) {
        return 0;
    }
    let mut d = today;
    let mut n = 0;
    while active.contains(&d) {
        n += 1;
        d -= chrono::Duration::days(1)
    }
    n
}
pub fn format_tokens(v: u64) -> String {
    let s = v.to_string();
    let mut o = String::new();
    for (i, c) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            o.push(',')
        }
        o.push(c)
    }
    o.chars().rev().collect()
}
pub fn compact_tokens(v: u64) -> String {
    if v >= 1_000_000 {
        format!("{:.2}M", v as f64 / 1_000_000.0)
    } else if v >= 1_000 {
        format!("{:.1}K", v as f64 / 1_000.0)
    } else {
        v.to_string()
    }
}
pub fn format_duration(v: Duration) -> String {
    let s = v.as_secs();
    if s >= 3600 {
        format!("{}h {}m", s / 3600, (s % 3600) / 60)
    } else if s >= 60 {
        format!("{}m {}s", s / 60, s % 60)
    } else {
        format!("{s}s")
    }
}
pub fn short_id(id: &str) -> String {
    if id.chars().count() > 10 {
        format!(
            "{}…{}",
            id.chars().take(8).collect::<String>(),
            id.chars()
                .rev()
                .take(4)
                .collect::<String>()
                .chars()
                .rev()
                .collect::<String>()
        )
    } else {
        id.to_owned()
    }
}
pub fn middle_path(path: &str, width: usize) -> String {
    if path.chars().count() <= width {
        return path.to_owned();
    }
    let tail = path.rsplit(['\\', '/']).next().unwrap_or(path);
    if width <= tail.len() + 4 {
        return tail.chars().take(width).collect();
    }
    let left = (width - tail.len() - 1) / 2;
    format!("{}…{}", path.chars().take(left).collect::<String>(), tail)
}
pub fn plural(value: u64, singular: &str) -> String {
    let word = if value == 1 {
        singular
    } else {
        match singular {
            "day" => "days",
            "session" => "sessions",
            "task" => "tasks",
            _ => singular,
        }
    };
    format!("{value} {word}")
}
#[cfg(test)]
mod tests {
    use super::*;
    use codexscope_core::{Capabilities, MetricValue, SessionSummary, TimingMetric, TurnTiming};
    use std::path::PathBuf;
    fn snapshot(id: &str, at: DateTime<Utc>) -> SessionSnapshot {
        let summary = SessionSummary {
            session_id: id.into(),
            last_modified: at,
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: Some("safe-project".into()),
                path: Some(PathBuf::from(r"C:\private\ignored")),
            },
            active: true,
        };
        let mut s = SessionSnapshot::new(
            &summary,
            Capabilities {
                rollout_jsonl: true,
                app_server: false,
                rate_limits: false,
            },
        );
        s.started_at = Some(at - chrono::Duration::minutes(5));
        s.last_activity_at = Some(at);
        s.status = SessionStatus::Completed;
        s.tokens.input.value = Some(100);
        s.tokens.output.value = Some(20);
        s.tokens.reasoning.value = Some(5);
        s.tokens.cached_input.value = Some(50);
        s.latest_turn_tokens.input.value = Some(100);
        s.latest_turn_tokens.output.value = Some(20);
        s.latest_turn_tokens.reasoning.value = Some(5);
        s.latest_turn_tokens.cached_input.value = Some(50);
        let turn = TurnTiming {
            turn_id: Some("turn-1".into()),
            total: TimingMetric {
                started_at: Some(at - chrono::Duration::minutes(2)),
                completed_at: Some(at),
                duration: MetricValue {
                    value: Some(codexscope_core::DurationValue {
                        milliseconds: 120_000,
                    }),
                    quality: MetricQuality::Exact,
                },
            },
            ..Default::default()
        };
        s.timing.latest_completed_turn = Some(turn);
        s.timing.completed_turns = 1;
        s
    }
    #[test]
    fn formatting() {
        assert_eq!(format_tokens(1_482_731), "1,482,731");
        assert_eq!(compact_tokens(1_482_731), "1.48M");
        assert_eq!(format_duration(Duration::from_secs(2538)), "42m 18s");
        assert_eq!(short_id("019f6d8bbec9"), "019f6d8b…bec9")
    }
    #[test]
    fn streak_requires_today() {
        let d = NaiveDate::from_ymd_opt(2026, 7, 16).unwrap();
        let mut s = HashSet::new();
        s.insert(d - chrono::Duration::days(1));
        assert_eq!(current_streak(d, &s), 0);
        s.insert(d);
        assert_eq!(current_streak(d, &s), 2)
    }

    #[test]
    fn account_usage_overrides_dashboard_records_without_rewriting_local_metrics() {
        let mut view = empty(true);
        view.all_time.input = 12;
        view.all_time.output = 8;
        view.all_time.sessions = 2;
        view.local_all_time_tokens = view.all_time.total();
        let usage = AccountUsageSnapshot::reported(
            Some(900),
            Some(400),
            Some(3),
            Some(8),
            Some(61),
            Some(vec![codexscope_core::AccountUsageDailyBucket {
                start_date: "2026-07-17".into(),
                tokens: 90,
            }]),
            Utc::now(),
        );
        apply_account_usage(&mut view, &usage);
        assert_eq!(view.all_time.total(), 900);
        assert_eq!(view.local_all_time_tokens, 20);
        assert_eq!(view.records.current_streak, 3);
        assert_eq!(view.records.longest_streak, 8);
        assert_eq!(view.records.longest_task, Some(Duration::from_secs(61)));
        assert_eq!(view.source, SourceKind::Account);
        assert_eq!(view.quality, Quality::CodexReported);
    }
    #[test]
    fn runtime_source_ingests_deduplicated_sanitized_metrics() {
        let at = Utc::now();
        let mut source = RuntimeMetricsSource::new(10, 10);
        let s = snapshot("session-a", at);
        assert!(source.observe_snapshot(&s));
        assert!(!source.observe_snapshot(&s));
        assert_eq!(source.sessions().len(), 1);
        assert_eq!(source.tasks().len(), 1);
        assert_eq!(source.tasks()[0].input, Some(100));
        let view = aggregate_source(&source, at.with_timezone(&Local), false);
        assert_eq!(view.source, SourceKind::CurrentRun);
        assert_eq!(view.all_time.total(), 125);
        assert_eq!(view.records.longest_task, Some(Duration::from_secs(120)));
        assert_eq!(view.records.current_streak, 0);
    }
    #[test]
    fn runtime_source_bounds_and_evicts_oldest_sanitized_records() {
        let at = Utc::now();
        let mut source = RuntimeMetricsSource::new(2, 2);
        for i in 0..3 {
            source.observe_snapshot(&snapshot(
                &format!("session-{i}"),
                at + chrono::Duration::seconds(i),
            ));
        }
        assert_eq!(source.sessions().len(), 2);
        assert_eq!(source.tasks().len(), 2);
        assert!(source.truncated());
        assert!(
            !source
                .sessions()
                .iter()
                .any(|s| s.session_id == "session-0")
        );
    }
    #[test]
    fn combined_source_deduplicates_persisted_and_runtime_keys() {
        let at = Utc::now();
        let mut runtime = RuntimeMetricsSource::new(10, 10);
        runtime.observe_snapshot(&snapshot("session-a", at));
        let persistent = StoredMetricsSource {
            sessions: runtime.sessions(),
            tasks: runtime.tasks(),
            kind: SourceKind::Persistent,
            was_truncated: false,
        };
        let combined = CombinedMetricsSource::new(&persistent, &runtime);
        assert_eq!(combined.source_kind(), SourceKind::Mixed);
        assert_eq!(combined.sessions().len(), 1);
        assert_eq!(combined.tasks().len(), 1);
    }
}
