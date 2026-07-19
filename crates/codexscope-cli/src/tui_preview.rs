use chrono::{DateTime, Utc};
use codexscope_core::{
    AccountUsageSnapshot, RateLimitAccountSnapshot, SessionSnapshot, SessionStatus,
};
use codexscope_storage::{HistoryDatabase, default_database_path};
use crossterm::{
    event::{self, Event, KeyCode, KeyModifiers},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{
    Frame, Terminal,
    backend::{CrosstermBackend, TestBackend},
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};
use serde::Deserialize;
use serde::Serialize;
use std::time::{Duration, Instant};
use std::{
    collections::VecDeque,
    fs,
    io::{self, BufRead, IsTerminal, Stdout},
    path::PathBuf,
    process::{ChildStderr, ChildStdout, Command, Stdio},
    sync::{Arc, Mutex, mpsc},
    thread,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreviewState {
    Active,
    Idle,
    Empty,
    Unavailable,
    PreSessionCurrentRun,
    PreSessionEmpty,
    PreSessionPersistent,
}

#[derive(Debug, Clone, Copy)]
pub struct PreviewOptions {
    pub state: PreviewState,
    pub narrow: bool,
    pub dump_text: bool,
}

#[derive(Debug, Clone)]
pub struct LiveOptions {
    pub all_sessions: bool,
    pub active_only: bool,
    pub session: Option<String>,
    pub no_limits: bool,
    pub no_history: bool,
    pub synthetic: bool,
    pub hold: bool,
    pub history_path: Option<PathBuf>,
    pub history_enabled: bool,
}

#[derive(Debug, Clone)]
struct DashboardViewModel {
    header: HeaderView,
    activity: Option<ActivityView>,
    context: Option<ContextView>,
    limits: Option<LimitsView>,
    turn_tokens: Option<TokenView>,
    session_tokens: Option<TokenView>,
    timing: Option<TimingView>,
    cost: Option<CostView>,
    process_state: Option<ProcessStateFields>,
    observability: Option<crate::forecast::ActiveForecast>,
    latency: Option<LatencySnapshot>,
    last_turn: Option<LastTurnSummary>,
    pre_session: Option<crate::pre_session::PreSessionView>,
}

#[derive(Debug, Clone, Default)]
struct LatencySnapshot {
    snapshot_age_ms: Option<u64>,
    poll_latency_ms: Option<u64>,
    ingestion_latency_ms: Option<u64>,
    render_latency_ms: Option<u64>,
    event_gap_ms: Option<u64>,
    token_update_gap_ms: Option<u64>,
    turn_startup_latency_ms: Option<u64>,
    first_output_latency_ms: Option<u64>,
    completion_propagation_latency_ms: Option<u64>,
    reason: Option<String>,
}

#[derive(Debug, Clone, Default)]
struct LastTurnSummary {
    turn_key: Option<String>,
    duration_ms: Option<u64>,
    tokens: Option<u64>,
    average_rate: Option<f64>,
    peak_rate: Option<f64>,
    first_output_ms: Option<u64>,
    completion_age_seconds: Option<u64>,
    cost: Option<String>,
}

#[derive(Debug, Clone)]
struct CompletedTurnHold {
    summary: LastTurnSummary,
    detected_at: Instant,
}

#[derive(Debug, Default)]
struct LatencyTracker {
    last_source_at: Option<DateTime<Utc>>,
    previous_received_at: Option<Instant>,
    last_received_at: Option<Instant>,
    last_state_updated_at: Option<Instant>,
    last_token_change_received_at: Option<Instant>,
    current_turn_id: Option<String>,
    current_turn_started_at: Option<DateTime<Utc>>,
    last_token_total: Option<u64>,
    last_output_tokens: Option<u64>,
    turn_startup_latency_ms: Option<u64>,
    first_output_latency_ms: Option<u64>,
    completion_propagation_latency_ms: Option<u64>,
    event_gap_ms: Option<u64>,
    token_update_gap_ms: Option<u64>,
    ingestion_latency_ms: Option<u64>,
    render_latency_ms: Option<u64>,
}

impl LatencyTracker {
    fn observe(
        &mut self,
        session: &SessionSnapshot,
        source_at: Option<DateTime<Utc>>,
        received_at: Instant,
    ) {
        self.previous_received_at = self.last_received_at;
        self.last_received_at = Some(received_at);
        self.ingestion_latency_ms = Some(0);
        if let (Some(previous), Some(current)) = (self.last_source_at, source_at) {
            self.event_gap_ms = (current - previous)
                .to_std()
                .ok()
                .map(|d| d.as_millis().min(u128::from(u64::MAX)) as u64);
        }
        self.last_source_at = source_at;
        let turn = session.timing.current_turn.as_ref();
        let turn_id = turn.and_then(|t| t.turn_id.clone());
        if turn_id != self.current_turn_id {
            self.current_turn_id = turn_id;
            self.current_turn_started_at = turn.and_then(|t| t.total.started_at);
            self.last_token_total = None;
            self.last_output_tokens = None;
            self.turn_startup_latency_ms = None;
            self.first_output_latency_ms = None;
        }
        let tokens = crate::forecast::TokenCounts::from_turn_metrics(&session.latest_turn_tokens);
        let token_changed = self.last_token_total != Some(tokens.total);
        if token_changed && tokens.total > 0 {
            if let Some(previous) = self.last_token_change_received_at {
                self.token_update_gap_ms =
                    Some(received_at.duration_since(previous).as_millis() as u64);
            }
            self.last_token_change_received_at = Some(received_at);
            if self.turn_startup_latency_ms.is_none() {
                if let Some(started) = self.current_turn_started_at {
                    self.turn_startup_latency_ms = (source_at.unwrap_or_else(Utc::now) - started)
                        .to_std()
                        .ok()
                        .map(|d| d.as_millis().min(u128::from(u64::MAX)) as u64);
                }
            }
            let output_changed = self.last_output_tokens != Some(tokens.output);
            if self.first_output_latency_ms.is_none() && output_changed && tokens.output > 0 {
                if let Some(started) = self.current_turn_started_at {
                    self.first_output_latency_ms = (source_at.unwrap_or_else(Utc::now) - started)
                        .to_std()
                        .ok()
                        .map(|d| d.as_millis().min(u128::from(u64::MAX)) as u64);
                }
            }
        }
        self.last_token_total = Some(tokens.total);
        self.last_output_tokens = Some(tokens.output);
        if let Some(completed) = session.timing.latest_completed_turn.as_ref() {
            if let (Some(completed_at), Some(received)) = (completed.total.completed_at, source_at)
            {
                self.completion_propagation_latency_ms = (received - completed_at)
                    .to_std()
                    .ok()
                    .map(|d| d.as_millis().min(u128::from(u64::MAX)) as u64);
            }
        }
    }

    fn mark_state_updated(&mut self, updated_at: Instant) {
        self.last_state_updated_at = Some(updated_at);
        self.ingestion_latency_ms = self
            .last_received_at
            .map(|received| updated_at.duration_since(received).as_millis() as u64);
    }

    fn mark_rendered(&mut self, rendered_at: Instant) {
        self.render_latency_ms = self
            .last_state_updated_at
            .map(|updated| rendered_at.duration_since(updated).as_millis() as u64);
    }

    fn snapshot(&self, now: Instant, wall_now: DateTime<Utc>) -> LatencySnapshot {
        LatencySnapshot {
            snapshot_age_ms: self
                .last_source_at
                .map(|at| (wall_now - at).to_std().unwrap_or_default().as_millis() as u64),
            poll_latency_ms: None,
            ingestion_latency_ms: self.ingestion_latency_ms,
            render_latency_ms: self.render_latency_ms,
            event_gap_ms: self.event_gap_ms,
            token_update_gap_ms: self.token_update_gap_ms,
            turn_startup_latency_ms: self.turn_startup_latency_ms,
            first_output_latency_ms: self.first_output_latency_ms,
            completion_propagation_latency_ms: self.completion_propagation_latency_ms,
            reason: if self.last_source_at.is_none() {
                Some("source timestamp unavailable".into())
            } else {
                let _ = now;
                Some("App Server poll timing unavailable from session bridge".into())
            },
        }
    }
}

#[derive(Debug, Clone)]
struct HeaderView {
    model: Option<String>,
    effort: Option<String>,
    project: String,
    status: String,
    updated: String,
    capture: String,
}

#[derive(Debug, Clone)]
struct ActivityView {
    title: String,
    category: String,
    operation: Option<String>,
    elapsed: Option<String>,
    summary: Option<String>,
}

#[derive(Debug, Clone)]
struct ContextView {
    used: String,
    capacity: String,
    remaining: String,
    ratio: Option<f64>,
}

#[derive(Debug, Clone)]
struct LimitsView {
    used: f64,
    reset: String,
    credits: Option<String>,
}

#[derive(Debug, Clone)]
struct TokenView {
    input: String,
    cached: String,
    uncached: String,
    output: String,
    reasoning: String,
    total: String,
    cost: Option<String>,
}

#[derive(Debug, Clone)]
struct TimingView {
    turn: Option<String>,
    tools: Option<String>,
    first_response: Option<String>,
    approval: Option<String>,
}

#[derive(Debug, Clone)]
struct CostView {
    latest: String,
    known: String,
}

struct TerminalGuard {
    active: bool,
}

impl TerminalGuard {
    fn enter(stdout: &mut Stdout) -> io::Result<Self> {
        enable_raw_mode()?;
        execute!(*stdout, EnterAlternateScreen, crossterm::cursor::Hide)?;
        Ok(Self { active: true })
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        if self.active {
            let _ = disable_raw_mode();
            let mut stdout = io::stdout();
            let _ = execute!(stdout, crossterm::cursor::Show, LeaveAlternateScreen);
        }
    }
}

pub fn run(options: PreviewOptions) -> io::Result<()> {
    let no_color = std::env::var_os("NO_COLOR").is_some();
    let view = sample_view(options.state);
    if options.dump_text {
        let width = if options.narrow { 68 } else { 120 };
        let height = if options.narrow { 28 } else { 32 };
        let mut terminal = Terminal::new(TestBackend::new(width, height))?;
        terminal.draw(|frame| render(frame, &view, no_color))?;
        print_buffer(terminal.backend());
        return Ok(());
    }
    if !io::stdout().is_terminal() {
        return Err(io::Error::new(
            io::ErrorKind::NotConnected,
            "tui-preview requires an interactive terminal; use --dump-text for plain text",
        ));
    }
    let mut stdout = io::stdout();
    let _guard = TerminalGuard::enter(&mut stdout)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;
    terminal.clear()?;
    loop {
        terminal.draw(|frame| render(frame, &view, no_color))?;
        if event::poll(Duration::from_millis(250))? {
            match event::read()? {
                Event::Key(key)
                    if matches!(key.code, KeyCode::Char('q') | KeyCode::Esc)
                        || (key.code == KeyCode::Char('c')
                            && key.modifiers.contains(KeyModifiers::CONTROL)) =>
                {
                    break;
                }
                Event::Resize(_, _) => {}
                _ => {}
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Deserialize)]
struct WatchLine {
    record_type: String,
    #[serde(default)]
    source_timestamp: Option<DateTime<Utc>>,
    #[serde(default)]
    requested_refresh_ms: Option<u64>,
    #[serde(default)]
    effective_refresh_ms: Option<u64>,
    session: Option<SessionSnapshot>,
    account: Option<RateLimitAccountSnapshot>,
    account_usage: Option<AccountUsageSnapshot>,
    openrouter_pricing: Option<crate::openrouter::PricingSnapshot>,
    capture: Option<CaptureSessionState>,
    #[serde(flatten)]
    process: ProcessStateFields,
    #[serde(skip)]
    bridge_received_at: Option<Instant>,
}

#[derive(Debug, Clone, Serialize)]
struct TokenSourceAudit {
    source_timestamp: Option<DateTime<Utc>>,
    turn_key: Option<String>,
    input: Option<u64>,
    cached_input: Option<u64>,
    output: Option<u64>,
    reasoning: Option<u64>,
    total: Option<u64>,
    input_quality: String,
    cached_input_quality: String,
    output_quality: String,
    reasoning_quality: String,
    total_quality: String,
    semantics: String,
    source_event_type: Option<String>,
    token_metrics_updated_at: Option<DateTime<Utc>>,
    sampled: bool,
    deduplicated: bool,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
struct ProcessStateFields {
    #[serde(default)]
    process_detection_state: Option<String>,
    #[serde(default)]
    codex_processes_detected: u64,
    #[serde(default)]
    unmatched_codex_processes: u64,
    #[serde(default)]
    associated_codex_processes: u64,
    #[serde(default)]
    ambiguous_process_associations: u64,
    #[serde(default)]
    process_polling_active: bool,
    #[serde(default)]
    last_process_scan_at: Option<DateTime<Utc>>,
    #[serde(default)]
    process_scan_failures: u64,
    #[serde(default)]
    last_sanitized_process_error: Option<String>,
    #[serde(default)]
    session_source_available: bool,
    #[serde(default)]
    idle_session_associated: bool,
    #[serde(default)]
    association_confidence: Option<String>,
    #[serde(default)]
    association_basis: Option<String>,
    #[serde(default)]
    selected_session: Option<String>,
    #[serde(default)]
    rollout_attached: bool,
    #[serde(default)]
    rollout_attachment_policy: Option<String>,
    #[serde(default)]
    session_activity_state: Option<String>,
    #[serde(default)]
    current_directory_available: bool,
    #[serde(default)]
    waiting_reason: Option<String>,
    #[serde(default)]
    current_directory: Option<String>,
    #[serde(default)]
    selected_model: Option<String>,
    #[serde(default)]
    selected_effort: Option<String>,
    #[serde(default)]
    selected_session_started_at: Option<DateTime<Utc>>,
}

impl ProcessStateFields {
    fn valid(&self) -> bool {
        self.process_detection_state.is_some()
    }
}

#[derive(Debug, Clone, Default)]
struct BridgeCounters {
    watch_child_starts: u64,
    json_lines_received: u64,
    json_parse_failures: u64,
    session_snapshots_received: u64,
    limit_snapshots_received: u64,
    process_state_records_received: u64,
    process_state_parse_failures: u64,
    process_state_updates_applied: u64,
    process_state_duplicates_suppressed: u64,
    stderr_lines_received: u64,
    stderr_lines_dropped: u64,
    snapshots_coalesced: u64,
    snapshots_discarded: u64,
    snapshots_published: u64,
    snapshots_consumed: u64,
    snapshots_with_changed_tokens: u64,
    bridge_lines_received: u64,
    snapshots_parsed: u64,
    last_bridge_receive_at: Option<DateTime<Utc>>,
    last_source_snapshot_at: Option<DateTime<Utc>>,
    last_tui_consume_at: Option<DateTime<Utc>>,
    last_token_change_at: Option<DateTime<Utc>>,
    requested_refresh_ms: Option<u64>,
    effective_refresh_ms: Option<u64>,
    queue_depth: u64,
    oldest_queued_at: Option<Instant>,
    token_source_audit: VecDeque<TokenSourceAudit>,
    selected_session_mismatches: u64,
    child_exits: u64,
    child_forced_kills: u64,
    child_reaps: u64,
    runtime_status_writes: u64,
    runtime_status_write_failures: u64,
    runtime_status_removals: u64,
    tui_redraws: u64,
    duplicate_redraws_suppressed: u64,
    runtime_status_identical_writes_suppressed: u64,
    runtime_status_rate_limited_writes_suppressed: u64,
    runtime_sessions_observed: u64,
    runtime_tasks_started: u64,
    runtime_tasks_completed: u64,
    runtime_token_updates: u64,
    runtime_records_deduplicated: u64,
    runtime_source_refreshes: u64,
    render_duration_ms_last: u64,
    render_duration_ms_max: u64,
    event_loop_duration_ms_last: u64,
    event_loop_duration_ms_max: u64,
    poll_duration_ms_last: u64,
    dropped_render_ticks: u64,
}

impl BridgeCounters {
    fn inc(value: &mut u64) {
        *value = value.saturating_add(1);
    }
}

#[derive(Default)]
struct BridgeParser {
    partial: String,
}

impl BridgeParser {
    fn feed(&mut self, bytes: &[u8], counters: &mut BridgeCounters) -> Vec<WatchLine> {
        self.partial.push_str(&String::from_utf8_lossy(bytes));
        let mut output = Vec::new();
        while let Some(index) = self.partial.find('\n') {
            let line = self.partial[..index].trim_end_matches('\r').to_owned();
            self.partial.drain(..=index);
            if line.trim().is_empty() {
                continue;
            }
            BridgeCounters::inc(&mut counters.json_lines_received);
            BridgeCounters::inc(&mut counters.bridge_lines_received);
            match serde_json::from_str::<WatchLine>(&line) {
                Ok(value) => {
                    BridgeCounters::inc(&mut counters.snapshots_parsed);
                    if value.record_type == "session_snapshot" {
                        BridgeCounters::inc(&mut counters.session_snapshots_received);
                    } else if value.record_type == "account_rate_limits" {
                        BridgeCounters::inc(&mut counters.limit_snapshots_received);
                    } else if value.record_type == "process_state" {
                        if value.process.valid() {
                            BridgeCounters::inc(&mut counters.process_state_records_received);
                        } else {
                            BridgeCounters::inc(&mut counters.process_state_parse_failures);
                            continue;
                        }
                    }
                    output.push(value);
                }
                Err(_) => BridgeCounters::inc(&mut counters.json_parse_failures),
            }
        }
        output
    }

    fn finish(&mut self, counters: &mut BridgeCounters) {
        if !self.partial.trim().is_empty() {
            BridgeCounters::inc(&mut counters.json_parse_failures);
        }
        self.partial.clear();
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
struct CaptureSessionState {
    #[serde(default)]
    attached: bool,
    #[serde(default)]
    created_after_monitor_start: bool,
    #[serde(default)]
    tail_mode: String,
    #[serde(default)]
    post_attachment_events: u64,
    #[serde(default)]
    normalized_events_after_attachment: u64,
    #[serde(default)]
    rollout_bytes_after_attachment: u64,
    #[serde(default)]
    initial_bytes_consumed: u64,
    #[serde(default)]
    initial_records_observed: u64,
    #[serde(default)]
    initial_normalized_events: u64,
    #[serde(default)]
    current_tail_offset: u64,
    #[serde(default)]
    identity_mismatch_count: u64,
    #[serde(default)]
    last_post_attachment_event_at: Option<DateTime<Utc>>,
    #[serde(default)]
    disconnected_at: Option<DateTime<Utc>>,
    #[serde(default)]
    attachment_error: Option<String>,
}

impl CaptureSessionState {
    fn health(&self) -> &'static str {
        if self.attachment_error.is_some() {
            return "ERROR";
        }
        if self.post_attachment_events == 0 {
            return if self.attached { "ATTACHED" } else { "WAITING" };
        }
        if self.disconnected_at.is_some() {
            return "OFFLINE";
        }
        match self.last_post_attachment_event_at {
            Some(at)
                if (Utc::now() - at).to_std().unwrap_or_default() <= Duration::from_secs(30) =>
            {
                "CAPTURING"
            }
            Some(_) => "IDLE",
            None => "ATTACHED",
        }
    }

    fn health_for(&self, snapshot: Option<&SessionSnapshot>) -> &'static str {
        if snapshot.is_some_and(|session| {
            matches!(
                session.status,
                SessionStatus::Idle | SessionStatus::Completed
            ) && session.timing.current_turn.is_none()
                && session.timing.active_operations.is_empty()
        }) {
            return "IDLE";
        }
        self.health()
    }
}

fn spawn_bridge_readers(
    stdout: ChildStdout,
    stderr: Option<ChildStderr>,
    tx: mpsc::SyncSender<WatchLine>,
    counters: Arc<Mutex<BridgeCounters>>,
) -> Vec<thread::JoinHandle<()>> {
    let mut handles = Vec::with_capacity(2);
    if let Some(stderr) = stderr {
        let counters = Arc::clone(&counters);
        handles.push(thread::spawn(move || {
            for line in io::BufReader::new(stderr).lines().map_while(Result::ok) {
                if let Ok(mut counters) = counters.lock() {
                    BridgeCounters::inc(&mut counters.stderr_lines_received);
                    if sanitize_stderr(&line).is_none() || line.len() > 4096 {
                        BridgeCounters::inc(&mut counters.stderr_lines_dropped);
                    }
                }
            }
        }));
    }
    handles.push(thread::spawn(move || {
        let mut parser = BridgeParser::default();
        let mut reader = io::BufReader::new(stdout);
        let mut buffer = [0_u8; 8192];
        loop {
            let read = match std::io::Read::read(&mut reader, &mut buffer) {
                Ok(0) | Err(_) => break,
                Ok(read) => read,
            };
            let values = {
                let mut counters = counters.lock().expect("bridge counters");
                parser.feed(&buffer[..read], &mut counters)
            };
            for mut value in values {
                value.bridge_received_at = Some(Instant::now());
                if let Ok(mut counters) = counters.lock() {
                    counters.last_bridge_receive_at = Some(Utc::now());
                    counters.queue_depth = counters.queue_depth.saturating_add(1);
                    if counters.oldest_queued_at.is_none() {
                        counters.oldest_queued_at = value.bridge_received_at;
                    }
                }
                if tx.try_send(value).is_err() {
                    let mut counters = counters.lock().expect("bridge counters");
                    BridgeCounters::inc(&mut counters.snapshots_discarded);
                    counters.queue_depth = counters.queue_depth.saturating_sub(1);
                    if counters.queue_depth == 0 {
                        counters.oldest_queued_at = None;
                    }
                }
            }
        }
        let mut counters = counters.lock().expect("bridge counters");
        parser.finish(&mut counters);
    }));
    handles
}

pub fn run_live(options: LiveOptions) -> io::Result<()> {
    if options.synthetic && !io::stdout().is_terminal() {
        if options.hold {
            return run_synthetic_runtime_headless(Duration::from_secs(5));
        }
        return run_synthetic_dump();
    }
    if !io::stdout().is_terminal() {
        return Err(io::Error::new(
            io::ErrorKind::NotConnected,
            "tui requires an interactive terminal",
        ));
    }
    if options.synthetic {
        return run_synthetic_live(options.hold);
    }
    let mut command = Command::new(std::env::current_exe()?);
    command.args(["watch", "--json", "--no-clear", "--refresh-ms", "250"]);
    command.env("CODEXSCOPE_OWNER_PID", std::process::id().to_string());
    if options.all_sessions {
        command.arg("--all-sessions");
    }
    if options.active_only {
        command.arg("--active-only");
    }
    if let Some(session) = &options.session {
        command.args(["--session", session]);
    }
    if options.no_limits {
        command.env("CODEXSCOPE_TUI_NO_LIMITS", "1");
    }
    if options.no_history {
        command.env("CODEXSCOPE_TUI_NO_HISTORY", "1");
    }
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn()?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("watch output unavailable"))?;
    let bridge_counters = Arc::new(Mutex::new(BridgeCounters::default()));
    if let Ok(mut counters) = bridge_counters.lock() {
        BridgeCounters::inc(&mut counters.watch_child_starts);
    }
    let (tx, rx) = mpsc::sync_channel::<WatchLine>(128);
    let _bridge_readers = spawn_bridge_readers(
        stdout,
        child.stderr.take(),
        tx,
        Arc::clone(&bridge_counters),
    );
    let result = run_live_terminal(
        &rx,
        Arc::clone(&bridge_counters),
        options.history_path.as_ref(),
        options.history_enabled,
    );
    remove_runtime_status(&runtime_status_path(), &bridge_counters);
    let already_exited = child.try_wait().ok().flatten().is_some();
    if !already_exited {
        let _ = child.kill();
        if let Ok(mut counters) = bridge_counters.lock() {
            BridgeCounters::inc(&mut counters.child_forced_kills);
        }
    }
    if child.wait().is_ok() {
        if let Ok(mut counters) = bridge_counters.lock() {
            BridgeCounters::inc(&mut counters.child_exits);
            BridgeCounters::inc(&mut counters.child_reaps);
        }
    }
    result
}

fn load_pre_session(
    history_enabled: bool,
    path: Option<&PathBuf>,
) -> crate::pre_session::StoredMetricsSource {
    if !history_enabled {
        return crate::pre_session::StoredMetricsSource {
            kind: crate::pre_session::SourceKind::Empty,
            ..Default::default()
        };
    }
    let Ok(db) =
        HistoryDatabase::open_read_only(path.cloned().unwrap_or_else(default_database_path))
    else {
        return crate::pre_session::StoredMetricsSource {
            kind: crate::pre_session::SourceKind::Unavailable,
            ..Default::default()
        };
    };
    let Ok(sessions) = db.list(10_000, false) else {
        return crate::pre_session::StoredMetricsSource {
            kind: crate::pre_session::SourceKind::Unavailable,
            ..Default::default()
        };
    };
    let mut turns = Vec::new();
    for session in &sessions {
        if let Ok(mut values) = db.turns(&session.session_id) {
            turns.append(&mut values);
        }
    }
    crate::pre_session::StoredMetricsSource {
        sessions: sessions
            .into_iter()
            .map(|s| crate::pre_session::SanitizedSessionRecord {
                session_id: s.session_id,
                project: Some(s.project),
                model: s.model,
                effort: s.reasoning_effort,
                started_at: s.started_at.as_deref().and_then(parse_rfc3339),
                ended_at: s.ended_at.as_deref().and_then(parse_rfc3339),
                last_activity_at: s.last_activity_at.as_deref().and_then(parse_rfc3339),
                status: s.status,
                input: s.input_tokens,
                cached: s.cached_input_tokens,
                output: s.output_tokens,
                reasoning: s.reasoning_tokens,
                completed_tasks: s.completed_turns,
            })
            .collect(),
        tasks: turns
            .into_iter()
            .map(|t| crate::pre_session::SanitizedTaskRecord {
                session_id: t.session_id,
                task_key: t.turn_key,
                started_at: t.started_at.as_deref().and_then(parse_rfc3339),
                completed_at: t.completed_at.as_deref().and_then(parse_rfc3339),
                duration_ms: t.duration_ms,
                input: t.input_tokens,
                cached: t.cached_input_tokens,
                output: t.output_tokens,
                reasoning: t.reasoning_tokens,
                model: t.model,
                quality: if t.quality == "Exact" {
                    crate::pre_session::Quality::Exact
                } else {
                    crate::pre_session::Quality::Derived
                },
                complete: t.completion_status == "completed",
            })
            .collect(),
        kind: crate::pre_session::SourceKind::Persistent,
        was_truncated: false,
    }
}
fn parse_rfc3339(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    chrono::DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|v| v.with_timezone(&chrono::Utc))
}
fn build_pre_session(
    persistent: &crate::pre_session::StoredMetricsSource,
    runtime: &crate::pre_session::RuntimeMetricsSource,
    history_enabled: bool,
) -> crate::pre_session::PreSessionView {
    if history_enabled {
        let combined = crate::pre_session::CombinedMetricsSource::new(persistent, runtime);
        crate::pre_session::aggregate_source(&combined, chrono::Local::now(), true)
    } else {
        crate::pre_session::aggregate_source(runtime, chrono::Local::now(), false)
    }
}

fn actual_token_baselines(
    persistent: &crate::pre_session::StoredMetricsSource,
    runtime: &crate::pre_session::RuntimeMetricsSource,
) -> Vec<crate::forecast::TokenCounts> {
    [
        crate::pre_session::MetricsHistorySource::tasks(persistent),
        crate::pre_session::MetricsHistorySource::tasks(runtime),
    ]
    .into_iter()
    .flatten()
    .filter(|task| task.complete)
    .filter_map(|task| {
        let input = task.input?;
        let output = task.output?;
        let cached = task.cached.unwrap_or(0);
        let reasoning = task.reasoning.unwrap_or(0);
        Some(crate::forecast::TokenCounts {
            input,
            cached_input: cached,
            uncached_input: input.saturating_sub(cached),
            output,
            reasoning,
            total: input.saturating_add(output).saturating_add(reasoning),
        })
    })
    .collect()
}

fn run_live_terminal(
    rx: &mpsc::Receiver<WatchLine>,
    bridge_counters: Arc<Mutex<BridgeCounters>>,
    history_path: Option<&PathBuf>,
    history_enabled: bool,
) -> io::Result<()> {
    let mut stdout = io::stdout();
    let _guard = TerminalGuard::enter(&mut stdout)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;
    let mut snapshot: Option<SessionSnapshot> = None;
    let mut capture = None;
    let mut process_state: Option<ProcessStateFields> = None;
    let mut limits = None;
    let mut account_usage = None;
    let mut openrouter_pricing = None;
    let mut visible_snapshot = None;
    let mut visible_limits = None;
    let mut paused = false;
    let mut exact = true;
    let mut help = false;
    let mut cost_detail = false;
    let mut forecast_detail = false;
    let mut context_detail = false;
    let mut cost_scroll = 0_u16;
    let mut force_redraw = true;
    let mut last_render_key = None;
    let mut last_draw_at = Instant::now() - Duration::from_millis(75);
    let mut last_update = None;
    let runtime_path = runtime_status_path();
    let monitor_start = chrono::Utc::now();
    let process_started_at =
        crate::process_inspector::current_process_started_at(std::process::id())
            .unwrap_or_else(std::time::SystemTime::now);
    let mut persistent_source = load_pre_session(history_enabled, history_path);
    let mut runtime_source = crate::pre_session::RuntimeMetricsSource::new(1_000, 10_000);
    let mut throughput = crate::forecast::ThroughputTracker::default();
    let mut latency = LatencyTracker::default();
    let mut pre_session = build_pre_session(&persistent_source, &runtime_source, history_enabled);
    let mut last_history_refresh = Instant::now();
    let mut runtime_publication = RuntimeStatusPublication::default();
    let mut last_source_snapshot_at: Option<DateTime<Utc>> = None;
    let mut last_snapshot_session_id: Option<String> = None;
    let mut last_snapshot_semantic: Option<SessionSnapshot> = None;
    let mut completed_hold: Option<CompletedTurnHold> = None;
    let mut previous_active_turn_key: Option<String> = None;
    let mut invalidated_turn_key: Option<String> = None;
    loop {
        let loop_started = Instant::now();
        let mut metrics_changed = false;
        while let Ok(line) = rx.try_recv() {
            let mut actual_snapshot_line = false;
            if let Ok(mut counters) = bridge_counters.lock() {
                counters.queue_depth = counters.queue_depth.saturating_sub(1);
                counters.last_tui_consume_at = Some(Utc::now());
                if counters.queue_depth == 0 {
                    counters.oldest_queued_at = None;
                }
                BridgeCounters::inc(&mut counters.snapshots_consumed);
            }
            if line.record_type == "session_snapshot" {
                let received_at = Instant::now();
                if let Some(session) = line.session.as_ref() {
                    let source_at = line.source_timestamp;
                    let actual_snapshot = (source_at.is_some()
                        && last_source_snapshot_at != source_at)
                        || last_snapshot_session_id.as_deref() != Some(session.session_id.as_str())
                        || (source_at.is_none()
                            && last_snapshot_semantic.as_ref() != Some(session));
                    actual_snapshot_line = actual_snapshot;
                    if let Ok(mut counters) = bridge_counters.lock() {
                        counters.token_source_audit.push_back(token_source_audit(
                            session,
                            source_at,
                            actual_snapshot,
                        ));
                        while counters.token_source_audit.len() > 32 {
                            counters.token_source_audit.pop_front();
                        }
                    }
                    if line.requested_refresh_ms.is_some() {
                        if let Ok(mut counters) = bridge_counters.lock() {
                            counters.requested_refresh_ms = line.requested_refresh_ms;
                            counters.effective_refresh_ms = line.effective_refresh_ms;
                        }
                    }
                    if actual_snapshot {
                        latency.observe(session, source_at, received_at);
                        last_source_snapshot_at = source_at;
                        last_snapshot_session_id = Some(session.session_id.clone());
                        last_snapshot_semantic = Some(session.clone());
                        if let Ok(mut counters) = bridge_counters.lock() {
                            counters.last_source_snapshot_at = source_at;
                        }
                    }
                    let previous = snapshot.as_ref();
                    if actual_snapshot
                        && previous.is_none_or(|old| old.session_id != session.session_id)
                    {
                        BridgeCounters::inc(
                            &mut bridge_counters.lock().unwrap().runtime_sessions_observed,
                        );
                    }
                    if actual_snapshot
                        && session.timing.current_turn.is_some()
                        && previous.is_none_or(|old| old.timing.current_turn.is_none())
                    {
                        BridgeCounters::inc(
                            &mut bridge_counters.lock().unwrap().runtime_tasks_started,
                        );
                    }
                    if actual_snapshot
                        && session.timing.latest_completed_turn.is_some()
                        && previous.is_none_or(|old| {
                            old.timing.latest_completed_turn != session.timing.latest_completed_turn
                        })
                    {
                        BridgeCounters::inc(
                            &mut bridge_counters.lock().unwrap().runtime_tasks_completed,
                        );
                    }
                    if actual_snapshot && token_available(&session.tokens)
                        || token_available(&session.latest_turn_tokens)
                    {
                        BridgeCounters::inc(
                            &mut bridge_counters.lock().unwrap().runtime_token_updates,
                        );
                    }
                    if actual_snapshot
                        && previous.is_some_and(|old| {
                            crate::forecast::TokenCounts::from_turn_metrics(&old.latest_turn_tokens)
                                != crate::forecast::TokenCounts::from_turn_metrics(
                                    &session.latest_turn_tokens,
                                )
                        })
                    {
                        if let Ok(mut counters) = bridge_counters.lock() {
                            counters.last_token_change_at = Some(Utc::now());
                        }
                    }
                    let changed = actual_snapshot && runtime_source.observe_snapshot(session);
                    if actual_snapshot && !changed {
                        BridgeCounters::inc(
                            &mut bridge_counters.lock().unwrap().runtime_records_deduplicated,
                        );
                    }
                    metrics_changed |= changed;
                }
                if let Ok(mut counters) = bridge_counters.lock() {
                    BridgeCounters::inc(&mut counters.snapshots_published);
                    if snapshot.is_some() && !actual_snapshot_line {
                        BridgeCounters::inc(&mut counters.snapshots_coalesced);
                    }
                }
                let previous_latest_completed_turn = snapshot
                    .as_ref()
                    .and_then(|old| old.timing.latest_completed_turn.clone());
                snapshot = line.session;
                if let Some(session) = snapshot.as_ref() {
                    // The source timestamp/session identity was recorded above. A repeated
                    // line is a bridge heartbeat, never a throughput sample.
                    if actual_snapshot_line {
                        throughput.observe_from(session, received_at, "watch_snapshot");
                        latency.mark_state_updated(Instant::now());
                    }
                    let raw_current_key = session.timing.current_turn.as_ref().and_then(|turn| {
                        turn.turn_id
                            .clone()
                            .or_else(|| turn.total.started_at.map(|at| at.to_rfc3339()))
                    });
                    if raw_current_key.as_deref() != invalidated_turn_key.as_deref() {
                        invalidated_turn_key = None;
                    }
                    let hold_active = completed_hold
                        .as_ref()
                        .is_some_and(|hold| hold.detected_at.elapsed() < Duration::from_secs(15));
                    let resolved = crate::forecast::resolve_lifecycle(
                        session,
                        hold_active,
                        invalidated_turn_key.as_deref(),
                    );
                    let completed_reported = session.status == SessionStatus::Completed
                        || previous_latest_completed_turn.as_ref()
                            != session.timing.latest_completed_turn.as_ref();
                    if previous_active_turn_key.is_some()
                        && resolved.turn_key.is_none()
                        && completed_reported
                        && actual_snapshot_line
                    {
                        if let Some(summary) = completed_turn_summary(session, &throughput) {
                            completed_hold = Some(CompletedTurnHold {
                                summary,
                                detected_at: Instant::now(),
                            });
                        }
                    }
                    if resolved.lifecycle == crate::forecast::ForecastLifecycle::Idle {
                        if raw_current_key.is_some() {
                            invalidated_turn_key = raw_current_key;
                        }
                        throughput.reset("no active turn");
                    }
                    previous_active_turn_key = resolved.turn_key;
                }
                capture = line.capture;
                last_update = Some(std::time::Instant::now());
            } else if line.record_type == "account_rate_limits" {
                if let Some(account) = line.account {
                    limits = Some(account);
                }
                if let Some(usage) = line.account_usage {
                    account_usage = Some(usage);
                }
                if let Some(pricing) = line.openrouter_pricing {
                    openrouter_pricing = Some(pricing);
                }
                force_redraw = true;
            } else if line.record_type == "openrouter_pricing" {
                if let Some(pricing) = line.openrouter_pricing {
                    openrouter_pricing = Some(pricing);
                }
                force_redraw = true;
            } else if line.record_type == "process_state" {
                if let Some(previous) = process_state.as_ref() {
                    if previous == &line.process {
                        if let Ok(mut counters) = bridge_counters.lock() {
                            BridgeCounters::inc(&mut counters.process_state_duplicates_suppressed);
                        }
                    } else {
                        let entered_detected = line.process.process_detection_state.as_deref()
                            == Some("CODEX_DETECTED")
                            && process_state
                                .as_ref()
                                .and_then(|v| v.process_detection_state.as_deref())
                                != Some("CODEX_DETECTED");
                        process_state = Some(line.process.clone());
                        if line.process.process_detection_state.as_deref() != Some("CODEX_DETECTED")
                        {
                            throughput.reset("sampling discontinuity");
                        }
                        if entered_detected {
                            metrics_changed = true;
                        }
                        if let Ok(mut counters) = bridge_counters.lock() {
                            BridgeCounters::inc(&mut counters.process_state_updates_applied);
                        }
                    }
                } else {
                    process_state = Some(line.process.clone());
                    if line.process.process_detection_state.as_deref() != Some("CODEX_DETECTED") {
                        throughput.reset("sampling discontinuity");
                    }
                    metrics_changed = true;
                    if let Ok(mut counters) = bridge_counters.lock() {
                        BridgeCounters::inc(&mut counters.process_state_updates_applied);
                    }
                }
            }
        }
        if metrics_changed {
            BridgeCounters::inc(&mut bridge_counters.lock().unwrap().runtime_source_refreshes);
            pre_session = build_pre_session(&persistent_source, &runtime_source, history_enabled);
            last_history_refresh = Instant::now();
            force_redraw = true;
        }
        if snapshot.is_none()
            && process_state.as_ref().is_some_and(|state| {
                state.process_detection_state.as_deref() == Some("CODEX_DETECTED")
            })
            && last_history_refresh.elapsed() >= Duration::from_secs(30)
        {
            persistent_source = load_pre_session(history_enabled, history_path);
            pre_session = build_pre_session(&persistent_source, &runtime_source, history_enabled);
            last_history_refresh = Instant::now();
            force_redraw = true;
        }
        if !paused {
            visible_snapshot = snapshot.clone();
            visible_limits = limits.clone();
        }
        let mut view = visible_snapshot
            .as_ref()
            .map(|session| {
                let base_health = capture
                    .as_ref()
                    .map(|capture| capture.health_for(Some(session)))
                    .unwrap_or("WAITING");
                let source_age =
                    last_source_snapshot_at.and_then(|at| (Utc::now() - at).to_std().ok());
                let health = if session.timing.current_turn.is_some() {
                    match source_age {
                        Some(age) if age > Duration::from_secs(10) => "DISCONNECTED".into(),
                        Some(age) if age > Duration::from_secs(3) => format!(
                            "CAPTURING · DATA: STALE · snapshot {}",
                            format_seconds(age.as_secs_f64())
                        ),
                        Some(_) => base_health.to_owned(),
                        None => "DISCONNECTED".into(),
                    }
                } else {
                    base_health.to_owned()
                };
                let hold_active = completed_hold
                    .as_ref()
                    .is_some_and(|hold| hold.detected_at.elapsed() < Duration::from_secs(15));
                let resolved = crate::forecast::resolve_lifecycle(
                    session,
                    hold_active,
                    invalidated_turn_key.as_deref(),
                );
                live_view(
                    session,
                    visible_limits.as_ref(),
                    &health,
                    exact,
                    openrouter_pricing
                        .as_ref()
                        .and_then(|p| p.registry.as_ref()),
                    &throughput,
                    &actual_token_baselines(&persistent_source, &runtime_source),
                    &latency.snapshot(Instant::now(), Utc::now()),
                    &resolved,
                )
            })
            .unwrap_or_else(|| {
                process_state
                    .as_ref()
                    .filter(|state| {
                        state.process_detection_state.as_deref() == Some("CODEX_DETECTED")
                    })
                    .map(|state| {
                        process_live_view(
                            state,
                            &pre_session,
                            limits.as_ref(),
                            account_usage.as_ref(),
                            openrouter_pricing.as_ref(),
                        )
                    })
                    .unwrap_or_else(|| empty_live_view("CAPTURE: waiting"))
            });
        if let Some(hold) = completed_hold.as_ref() {
            let _ = hold.summary.turn_key.as_deref();
            view.last_turn = Some(hold.summary.clone());
        }

        // live_view() intentionally focuses on the active session and leaves
        // pre_session empty. Attach the enriched account/OpenRouter summary
        // here so both the session and process-only rendering paths expose it.
        if view.pre_session.is_none() {
            let mut enriched_pre_session = pre_session.clone();

            if let Some(usage) = account_usage.as_ref() {
                crate::pre_session::apply_account_usage(&mut enriched_pre_session, usage);
            }

            if let Some(pricing) = openrouter_pricing.as_ref() {
                crate::pre_session::apply_openrouter_pricing(&mut enriched_pre_session, pricing);
            }

            view.pre_session = Some(enriched_pre_session);
        }
        write_runtime_status(
            &runtime_path,
            monitor_start,
            process_started_at,
            visible_snapshot.as_ref(),
            capture.as_ref(),
            limits.as_ref(),
            process_state.as_ref(),
            view.observability.as_ref(),
            &bridge_counters,
            &mut runtime_publication,
        )?;
        if paused {
            view.header.capture = "PAUSED".into();
        }
        let render_key = format!("{view:?}|paused={paused}|help={help}");
        let render_due = force_redraw || last_draw_at.elapsed() >= Duration::from_millis(75);
        if render_due {
            let draw_started = Instant::now();
            terminal.draw(|frame| {
                render(frame, &view, std::env::var_os("NO_COLOR").is_some());
                if cost_detail {
                    render_cost_detail(frame, &view, cost_scroll);
                }
                if forecast_detail {
                    render_forecast_detail(frame, &view, cost_scroll);
                }
                if context_detail {
                    render_context_detail(frame, &view, cost_scroll);
                }
                if help {
                    render_help(frame);
                }
            })?;
            let draw_ms = draw_started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
            if let Ok(mut counters) = bridge_counters.lock() {
                counters.render_duration_ms_last = draw_ms;
                counters.render_duration_ms_max = counters.render_duration_ms_max.max(draw_ms);
                BridgeCounters::inc(&mut counters.tui_redraws);
            }
            latency.mark_rendered(draw_started);
            last_render_key = Some(render_key);
            last_draw_at = Instant::now();
            force_redraw = false;
        } else if last_render_key.as_deref() == Some(render_key.as_str()) {
            if let Ok(mut counters) = bridge_counters.lock() {
                BridgeCounters::inc(&mut counters.duplicate_redraws_suppressed);
            }
        }
        let poll_started = Instant::now();
        let event_ready = event::poll(Duration::from_millis(25))?;
        if let Ok(mut counters) = bridge_counters.lock() {
            counters.poll_duration_ms_last = poll_started.elapsed().as_millis() as u64;
        }
        if event_ready {
            match event::read()? {
                Event::Key(key) => match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => {
                        if help {
                            help = false;
                        } else {
                            break;
                        }
                    }
                    KeyCode::Char('p') => paused = !paused,
                    KeyCode::Char('r') => {
                        terminal.clear()?;
                        force_redraw = true;
                    }
                    KeyCode::Char('e') => exact = !exact,
                    KeyCode::Char('$') => {
                        cost_detail = !cost_detail;
                        cost_scroll = 0;
                    }
                    KeyCode::Char('f') => {
                        forecast_detail = !forecast_detail;
                        cost_scroll = 0;
                    }
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => break,
                    KeyCode::Char('c') => {
                        context_detail = !context_detail;
                        cost_scroll = 0;
                    }
                    KeyCode::Up if cost_detail || forecast_detail || context_detail => {
                        cost_scroll = cost_scroll.saturating_sub(1)
                    }
                    KeyCode::Down if cost_detail || forecast_detail || context_detail => {
                        cost_scroll = cost_scroll.saturating_add(1)
                    }
                    KeyCode::Char('?') => help = true,
                    KeyCode::Tab => {}
                    _ => {}
                },
                Event::Resize(_, _) => {
                    terminal.clear()?;
                    force_redraw = true;
                }
                _ => {}
            }
        }
        if last_update.is_some_and(|at| at.elapsed() > Duration::from_secs(30)) {
            last_update = None;
        }
        let loop_ms = loop_started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
        if let Ok(mut counters) = bridge_counters.lock() {
            counters.event_loop_duration_ms_last = loop_ms;
            counters.event_loop_duration_ms_max = counters.event_loop_duration_ms_max.max(loop_ms);
            if loop_ms > 75 {
                BridgeCounters::inc(&mut counters.dropped_render_ticks);
            }
        }
    }
    remove_runtime_status(&runtime_path, &bridge_counters);
    Ok(())
}

fn remove_runtime_status(path: &PathBuf, counters: &Arc<Mutex<BridgeCounters>>) {
    if fs::remove_file(path).is_ok() {
        if let Ok(mut counters) = counters.lock() {
            BridgeCounters::inc(&mut counters.runtime_status_removals);
        }
    }
}

fn runtime_status_path() -> PathBuf {
    directories::ProjectDirs::from("dev", "CodexScope", "CodexScope")
        .map(|dirs| dirs.cache_dir().join("capture-status.json"))
        .unwrap_or_else(|| PathBuf::from("codexscope-capture-status.json"))
}

#[derive(Default)]
struct RuntimeStatusPublication {
    last_write: Option<Instant>,
    last_bytes: Option<Vec<u8>>,
    last_semantic_bytes: Option<Vec<u8>>,
}

const RUNTIME_STATUS_HEARTBEAT: Duration = Duration::from_secs(2);

#[allow(clippy::too_many_arguments)]
fn write_runtime_status(
    path: &PathBuf,
    monitor_start: chrono::DateTime<chrono::Utc>,
    process_started_at: std::time::SystemTime,
    snapshot: Option<&SessionSnapshot>,
    capture: Option<&CaptureSessionState>,
    limits: Option<&RateLimitAccountSnapshot>,
    process_state: Option<&ProcessStateFields>,
    forecast: Option<&crate::forecast::ActiveForecast>,
    bridge_counters: &Arc<Mutex<BridgeCounters>>,
    publication: &mut RuntimeStatusPublication,
) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let now = chrono::Utc::now();
    let counters = bridge_counters.lock().expect("bridge counters").clone();
    let mut capture_health = if snapshot.is_none()
        && process_state.and_then(|s| s.process_detection_state.as_deref())
            == Some("CODEX_DETECTED")
        && !process_state.is_some_and(|s| s.session_source_available)
    {
        "codex_detected".to_owned()
    } else if snapshot.is_none() && process_state.is_some_and(|s| s.idle_session_associated) {
        "attached_idle".to_owned()
    } else {
        capture
            .map(|capture| capture.health_for(snapshot))
            .unwrap_or("WAITING")
            .to_ascii_lowercase()
    };
    if snapshot.is_some_and(|s| s.timing.current_turn.is_some()) {
        let age = counters
            .last_source_snapshot_at
            .map(|at| (now - at).to_std().unwrap_or_default());
        if age.is_none_or(|value| value > Duration::from_secs(10)) {
            capture_health = "disconnected".into();
        } else if age.is_some_and(|value| value > Duration::from_secs(3)) {
            capture_health = "capturing_stale".into();
        }
    }
    let data_freshness = counters
        .last_source_snapshot_at
        .and_then(|at| (now - at).to_std().ok())
        .map(|age| {
            if age <= Duration::from_secs(1) {
                "Fresh"
            } else if age <= Duration::from_secs(3) {
                "Aging"
            } else if age <= Duration::from_secs(10) {
                "Stale"
            } else {
                "Disconnected"
            }
        })
        .unwrap_or("Disconnected");
    let value = serde_json::json!({
        "schema_version": 1,
        "source": "active_tui",
        "process_id": std::process::id(),
        "process_alive": true,
        "process_start_time_match": true,
        "heartbeat_at": now,
        "monitor_start_time": monitor_start,
        "sessions_discovered": u64::from(snapshot.is_some()),
        "startup_sessions": 0,
        "sessions_created_after_start": 0,
        "eligible_sessions": u64::from(snapshot.is_some()),
        "selected_session": snapshot.map(|s| short_id(&s.session_id)),
        "selected_session_predated_start": capture.map(|c| !c.created_after_monitor_start),
        "selected_session_created_after_start": capture.map(|c| c.created_after_monitor_start).unwrap_or(false),
        "attachment_policy": capture.map(|c| if c.tail_mode == "from_start" { "NewSessionFromStart" } else { "PreExistingFromEof" }).unwrap_or("none"),
        "selected_status": snapshot.map(|s| format!("{:?}", s.status)),
        "rollout_attached": capture.map(|c| c.attached).unwrap_or(false),
        "attached_at": serde_json::Value::Null,
        "post_attachment_events": capture.map(|c| c.post_attachment_events).unwrap_or(0),
        "normalized_events_after_attachment": capture.map(|c| c.normalized_events_after_attachment).unwrap_or(0),
        "rollout_bytes_after_attachment": capture.map(|c| c.rollout_bytes_after_attachment).unwrap_or(0),
        "initial_bytes_consumed": capture.map(|c| c.initial_bytes_consumed).unwrap_or(0),
        "initial_records_observed": capture.map(|c| c.initial_records_observed).unwrap_or(0),
        "initial_normalized_events": capture.map(|c| c.initial_normalized_events).unwrap_or(0),
        "current_tail_offset": capture.map(|c| c.current_tail_offset).unwrap_or(0),
        "identity_mismatch_count": capture.map(|c| c.identity_mismatch_count).unwrap_or(0),
        "first_post_attachment_event_age": serde_json::Value::Null,
        "last_post_attachment_event_age": capture.and_then(|c| c.last_post_attachment_event_at.map(|at| (now - at).num_seconds().max(0))),
        "capture_health": capture_health,
        "watch_child_started": true,
        "watch_child_alive": true,
        "requested_refresh_ms": counters.requested_refresh_ms,
        "effective_refresh_ms": counters.effective_refresh_ms,
        "heartbeat_age_ms": counters.last_bridge_receive_at.map(|at| (now - at).num_milliseconds().max(0)),
        "snapshot_age_ms": counters.last_source_snapshot_at.map(|at| (now - at).num_milliseconds().max(0)),
        "token_update_age_ms": counters.last_token_change_at.map(|at| (now - at).num_milliseconds().max(0)),
        "token_source_audit": &counters.token_source_audit,
        "bridge_lines_received": counters.bridge_lines_received,
        "snapshots_parsed": counters.snapshots_parsed,
        "snapshots_consumed": counters.snapshots_consumed,
        "snapshot_queue_depth": counters.queue_depth,
        "oldest_queued_record_age_ms": counters.oldest_queued_at.map(|at| at.elapsed().as_millis().min(u128::from(u64::MAX)) as u64),
        "process_started_at": chrono::DateTime::<chrono::Utc>::from(process_started_at),
        "json_lines_received": counters.json_lines_received,
        "json_parse_failures": counters.json_parse_failures,
        "session_snapshots_received": counters.session_snapshots_received,
        "limit_snapshots_received": counters.limit_snapshots_received,
        "process_state_records_received": counters.process_state_records_received,
        "process_state_parse_failures": counters.process_state_parse_failures,
        "process_state_updates_applied": counters.process_state_updates_applied,
        "process_state_duplicates_suppressed": counters.process_state_duplicates_suppressed,
        "snapshots_published": counters.snapshots_published,
        "snapshots_coalesced": counters.snapshots_coalesced,
        "snapshots_discarded": counters.snapshots_discarded,
        "snapshots_with_changed_tokens": counters.snapshots_with_changed_tokens,
        "selected_session_mismatches": counters.selected_session_mismatches,
        "stderr_lines_received": counters.stderr_lines_received,
        "stderr_lines_dropped": counters.stderr_lines_dropped,
        "watch_child_exits": counters.child_exits,
        "watch_child_starts": counters.watch_child_starts,
        "watch_child_reaps": counters.child_reaps,
        "watch_child_forced_kills": counters.child_forced_kills,
        "runtime_status_writes": counters.runtime_status_writes,
        "runtime_status_identical_writes_suppressed": counters.runtime_status_identical_writes_suppressed,
        "runtime_status_rate_limited_writes_suppressed": counters.runtime_status_rate_limited_writes_suppressed,
        "runtime_status_last_write_age": publication.last_write.map(|at| at.elapsed().as_secs()),
        "runtime_status_heartbeat_seconds": RUNTIME_STATUS_HEARTBEAT.as_secs(),
        "runtime_status_write_failures": counters.runtime_status_write_failures,
        "runtime_status_removals": counters.runtime_status_removals,
        "tui_redraws": counters.tui_redraws,
        "duplicate_redraws_suppressed": counters.duplicate_redraws_suppressed,
        "last_child_output_age": serde_json::Value::Null,
        "history": "runtime",
        "limits": if limits.is_some() { "available" } else { "unavailable" },
        "last_sanitized_error": serde_json::Value::Null,
        "latest_turn_tokens_available": snapshot.is_some_and(|s| token_available(&s.latest_turn_tokens)),
        "cumulative_tokens_available": snapshot.is_some_and(|s| token_available(&s.tokens)),
        "model_available": snapshot.is_some_and(|s| s.model.value.is_some()),
        "effort_available": snapshot.is_some_and(|s| s.reasoning_effort.value.is_some()),
        "context_available": snapshot.is_some_and(|s| {
            s.context.used_tokens.value.is_some()
                || s.context.capacity_tokens.value.is_some()
                || s.context.remaining_tokens.value.is_some()
        }),
        "cost_available": snapshot.is_some_and(|s| s.cost.latest_turn.total.value.is_some() || s.cost.session.total.value.is_some()),
        "codex_processes_detected": process_state.map(|s| s.codex_processes_detected).unwrap_or(0),
        "unmatched_codex_processes": process_state.map(|s| s.unmatched_codex_processes).unwrap_or(0),
        "associated_codex_processes": process_state.map(|s| s.associated_codex_processes).unwrap_or(0),
        "ambiguous_process_associations": process_state.map(|s| s.ambiguous_process_associations).unwrap_or(0),
        "process_detection_state": process_state.and_then(|s| s.process_detection_state.clone()).unwrap_or_else(|| "WAITING".into()),
        "process_polling_active": process_state.map(|s| s.process_polling_active).unwrap_or(false),
        "last_process_scan_age": process_state.and_then(|s| s.last_process_scan_at.map(|at| (now - at).num_seconds().max(0))),
        "process_scan_failures": process_state.map(|s| s.process_scan_failures).unwrap_or(0),
        "last_sanitized_process_error": process_state.and_then(|s| s.last_sanitized_process_error.clone()),
        "session_source_available": process_state.map(|s| s.session_source_available).unwrap_or(false),
        "idle_session_associated": process_state.map(|s| s.idle_session_associated).unwrap_or(false),
        "association_confidence": process_state.and_then(|s| s.association_confidence.clone()),
        "association_basis": process_state.and_then(|s| s.association_basis.clone()),
        "capture_selected_session": process_state.and_then(|s| s.selected_session.as_deref().map(short_id)),
        "capture_rollout_attached": process_state.map(|s| s.rollout_attached).unwrap_or(false),
        "rollout_attachment_policy": process_state.and_then(|s| s.rollout_attachment_policy.clone()),
        "session_activity_state": process_state.and_then(|s| s.session_activity_state.clone()),
        "current_directory_available": process_state.map(|s| s.current_directory_available).unwrap_or(false),
        "waiting_reason": process_state.and_then(|s| s.waiting_reason.clone()),
        "runtime_sessions_observed": counters.runtime_sessions_observed,
        "runtime_tasks_started": counters.runtime_tasks_started,
        "runtime_tasks_completed": counters.runtime_tasks_completed,
        "runtime_token_updates": counters.runtime_token_updates,
        "runtime_records_deduplicated": counters.runtime_records_deduplicated,
        "runtime_source_refreshes": counters.runtime_source_refreshes,
        "render_duration_ms_last": counters.render_duration_ms_last,
        "render_duration_ms_max": counters.render_duration_ms_max,
        "event_loop_duration_ms_last": counters.event_loop_duration_ms_last,
        "event_loop_duration_ms_max": counters.event_loop_duration_ms_max,
        "poll_duration_ms_last": counters.poll_duration_ms_last,
        "dropped_render_ticks": counters.dropped_render_ticks,
        "active_turn_key_present": snapshot.is_some_and(|s| s.timing.current_turn.is_some()),
        "retained_completed_turn_key_present": snapshot.is_some_and(|s| s.timing.latest_completed_turn.is_some()),
        "throughput_quality": forecast.map(|f| format!("{:?}", f.throughput.quality)),
        "throughput_window": forecast.map(|f| f.throughput.selected_window.clone()),
        "throughput_sample_count": forecast.map(|f| f.throughput.sample_count),
        "throughput_reason": forecast.and_then(|f| f.throughput.unavailable_reason.clone()),
        "data_freshness": data_freshness,
        "forecast": forecast.map(|f| serde_json::json!({
            "sample_count": f.throughput.sample_count,
            "comparable_samples": f.throughput.comparable_samples,
            "window_seconds": f.throughput.window_seconds,
            "instant_rate": f.throughput.instant,
            "short_rate": f.throughput.short,
            "stable_rate": f.throughput.stable,
            "primary_rate": f.throughput.primary,
            "task_rate": f.throughput.task,
            "last_sample_age_seconds": f.throughput.last_sample_age_seconds,
            "last_token_update_age_seconds": f.throughput.last_token_update_age_seconds,
            "sample_interval_ms": f.throughput.sample_interval_ms,
            "sample_source": f.throughput.sample_source,
            "latest_sample_changed": f.throughput.latest_sample_changed,
            "selected_window": f.throughput.selected_window,
            "freshness": f.throughput.freshness,
            "stale_after_seconds": f.throughput.stale_after_seconds,
            "current_total_tokens": f.current.total,
            "final_total_tokens": f.tokens.final_estimate.map(|v| v.total),
            "remaining_total_tokens": f.tokens.remaining.map(|v| v.total),
            "total_rate": f.throughput.primary.total,
            "wall_clock_cost_microusd": f.cost.so_far_microusd,
            "estimated_final_cost_microusd": f.cost.final_microusd,
            "coverage_percent": f.cost.coverage_percent,
            "observed_compactions": f.compaction.observed_count,
            "estimated_additional_compactions": f.compaction.estimated_additional,
            "confidence": f.completion.confidence,
            "unavailable_reasons": [f.completion.reason, f.tokens.reason, f.cost.reason, f.compaction.reason],
        })),
    });
    let bytes = serde_json::to_vec(&value).map_err(io::Error::other)?;
    let mut semantic = value.clone();
    semantic["heartbeat_at"] = serde_json::Value::Null;
    semantic["runtime_status_last_write_age"] = serde_json::Value::Null;
    for key in [
        "runtime_status_writes",
        "runtime_status_identical_writes_suppressed",
        "runtime_status_rate_limited_writes_suppressed",
    ] {
        semantic[key] = serde_json::Value::Null;
    }
    let semantic_bytes = serde_json::to_vec(&semantic).map_err(io::Error::other)?;
    let elapsed = publication.last_write.map(|at| at.elapsed());
    if publication.last_semantic_bytes.as_deref() == Some(semantic_bytes.as_slice())
        && elapsed.is_some_and(|age| age < RUNTIME_STATUS_HEARTBEAT)
    {
        if let Ok(mut counters) = bridge_counters.lock() {
            BridgeCounters::inc(&mut counters.runtime_status_rate_limited_writes_suppressed);
        }
        return Ok(());
    }
    if publication.last_bytes.as_deref() == Some(bytes.as_slice()) {
        if let Ok(mut counters) = bridge_counters.lock() {
            BridgeCounters::inc(&mut counters.runtime_status_identical_writes_suppressed);
        }
        return Ok(());
    }
    let tmp = path.with_extension("json.tmp");
    let result = fs::write(&tmp, &bytes).and_then(|_| fs::rename(tmp, path));
    if result.is_err() {
        let mut counters = bridge_counters.lock().expect("bridge counters");
        BridgeCounters::inc(&mut counters.runtime_status_write_failures);
    } else {
        let mut counters = bridge_counters.lock().expect("bridge counters");
        BridgeCounters::inc(&mut counters.runtime_status_writes);
    }
    result?;
    publication.last_write = Some(Instant::now());
    publication.last_bytes = Some(bytes);
    publication.last_semantic_bytes = Some(semantic_bytes);
    Ok(())
}

fn short_id(id: &str) -> String {
    if id.len() > 10 {
        format!("{}…{}", &id[..4], &id[id.len() - 4..])
    } else {
        id.to_owned()
    }
}

fn sanitize_stderr(line: &str) -> Option<String> {
    let filtered: String = line
        .chars()
        .filter(|c| !c.is_control() || *c == '\t')
        .take(4096)
        .collect();
    (!filtered.is_empty()).then_some(filtered)
}

fn run_synthetic_live(hold: bool) -> io::Result<()> {
    // Synthetic mode is deliberately finite so automated validation never leaves a terminal held.
    let mut stdout = io::stdout();
    let _guard = TerminalGuard::enter(&mut stdout)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;
    if hold {
        let counters = Arc::new(Mutex::new(BridgeCounters {
            watch_child_starts: 0,
            snapshots_published: 1,
            ..Default::default()
        }));
        let path = runtime_status_path();
        let capture = CaptureSessionState {
            attached: true,
            post_attachment_events: 1,
            normalized_events_after_attachment: 1,
            last_post_attachment_event_at: Some(Utc::now()),
            disconnected_at: None,
            attachment_error: None,
            ..Default::default()
        };
        let summary = codexscope_core::SessionSummary {
            session_id: "synthetic-runtime".into(),
            last_modified: Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: Some("synthetic".into()),
                path: None,
            },
            active: true,
        };
        let snapshot = SessionSnapshot::new(
            &summary,
            codexscope_core::Capabilities {
                rollout_jsonl: false,
                app_server: false,
                rate_limits: false,
            },
        );
        let start = crate::process_inspector::current_process_started_at(std::process::id())
            .unwrap_or_else(std::time::SystemTime::now);
        let mut publication = RuntimeStatusPublication::default();
        loop {
            write_runtime_status(
                &path,
                Utc::now(),
                start,
                Some(&snapshot),
                Some(&capture),
                None,
                None,
                None,
                &counters,
                &mut publication,
            )?;
            terminal.draw(|frame| {
                let view = live_view(
                    &snapshot,
                    None,
                    capture.health_for(Some(&snapshot)),
                    true,
                    None,
                    &crate::forecast::ThroughputTracker::default(),
                    &[],
                    &LatencySnapshot::default(),
                    &crate::forecast::resolve_lifecycle(&snapshot, false, None),
                );
                render(frame, &view, std::env::var_os("NO_COLOR").is_some());
            })?;
            if event::poll(Duration::from_millis(100))?
                && matches!(event::read()?, Event::Key(key) if matches!(key.code, KeyCode::Char('q') | KeyCode::Esc))
            {
                break;
            }
        }
        remove_runtime_status(&path, &counters);
        return Ok(());
    }
    let states = [
        PreviewState::Empty,
        PreviewState::Idle,
        PreviewState::Active,
        PreviewState::Idle,
    ];
    for state in states {
        let view = sample_view(state);
        terminal.draw(|frame| render(frame, &view, std::env::var_os("NO_COLOR").is_some()))?;
        std::thread::sleep(Duration::from_millis(350));
    }
    Ok(())
}

fn run_synthetic_runtime_headless(duration: Duration) -> io::Result<()> {
    let counters = Arc::new(Mutex::new(BridgeCounters {
        snapshots_published: 1,
        ..Default::default()
    }));
    let capture = CaptureSessionState {
        attached: true,
        post_attachment_events: 1,
        normalized_events_after_attachment: 1,
        last_post_attachment_event_at: Some(Utc::now()),
        disconnected_at: None,
        attachment_error: None,
        ..Default::default()
    };
    let summary = codexscope_core::SessionSummary {
        session_id: "synthetic-runtime".into(),
        last_modified: Utc::now(),
        rollout_path: None,
        project: codexscope_core::ProjectIdentity {
            display_name: Some("synthetic".into()),
            path: None,
        },
        active: true,
    };
    let snapshot = SessionSnapshot::new(
        &summary,
        codexscope_core::Capabilities {
            rollout_jsonl: false,
            app_server: false,
            rate_limits: false,
        },
    );
    let path = runtime_status_path();
    let mut publication = RuntimeStatusPublication::default();
    let start = crate::process_inspector::current_process_started_at(std::process::id())
        .unwrap_or_else(std::time::SystemTime::now);
    let deadline = std::time::Instant::now() + duration;
    while std::time::Instant::now() < deadline {
        write_runtime_status(
            &path,
            Utc::now(),
            start,
            Some(&snapshot),
            Some(&capture),
            None,
            None,
            None,
            &counters,
            &mut publication,
        )?;
        std::thread::sleep(Duration::from_millis(100));
    }
    remove_runtime_status(&path, &counters);
    Ok(())
}

fn run_synthetic_dump() -> io::Result<()> {
    for state in [
        PreviewState::Empty,
        PreviewState::Idle,
        PreviewState::Active,
        PreviewState::Idle,
    ] {
        let mut terminal = Terminal::new(TestBackend::new(80, 24))?;
        let view = sample_view(state);
        terminal.draw(|frame| render(frame, &view, std::env::var_os("NO_COLOR").is_some()))?;
        print_buffer(terminal.backend());
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn live_view(
    snapshot: &SessionSnapshot,
    limits: Option<&RateLimitAccountSnapshot>,
    capture: &str,
    exact: bool,
    pricing: Option<&crate::openrouter::OpenRouterPricingRegistry>,
    throughput: &crate::forecast::ThroughputTracker,
    baselines: &[crate::forecast::TokenCounts],
    latency: &LatencySnapshot,
    resolved: &crate::forecast::ResolvedLifecycle,
) -> DashboardViewModel {
    let status = match resolved.lifecycle {
        crate::forecast::ForecastLifecycle::Starting
        | crate::forecast::ForecastLifecycle::Active
        | crate::forecast::ForecastLifecycle::Completed => "LIVE",
        crate::forecast::ForecastLifecycle::Idle => "IDLE",
        crate::forecast::ForecastLifecycle::Unavailable => "WAITING",
    };
    let capture = if resolved.lifecycle == crate::forecast::ForecastLifecycle::Idle {
        "IDLE"
    } else {
        capture
    };
    let project = snapshot
        .project
        .display_name
        .as_deref()
        .map(safe_project)
        .unwrap_or_else(|| "Codex session".into());
    let tokens = |metrics: &codexscope_core::TokenMetrics| {
        let mut view = tokens(
            &metric_number(metrics.input.value, exact),
            &metric_number(metrics.cached_input.value, exact),
            &metric_number(metrics.output.value, exact),
            &metric_number(metrics.reasoning.value, exact),
            None,
        );
        view.uncached = metric_number(
            metrics
                .input
                .value
                .map(|value| value.saturating_sub(metrics.cached_input.value.unwrap_or(0))),
            exact,
        );
        view.total = metric_number(
            metrics.total.value.or_else(|| {
                Some(
                    metrics
                        .input
                        .value
                        .unwrap_or(0)
                        .saturating_add(metrics.output.value.unwrap_or(0))
                        .saturating_add(metrics.reasoning.value.unwrap_or(0)),
                )
            }),
            exact,
        );
        view
    };
    let context = (snapshot.context.used_tokens.value.is_some()
        || snapshot.context.capacity_tokens.value.is_some()
        || snapshot.context.remaining_tokens.value.is_some())
    .then(|| ContextView {
        used: metric_number(snapshot.context.used_tokens.value, exact),
        capacity: metric_number(snapshot.context.capacity_tokens.value, exact),
        remaining: snapshot
            .context
            .remaining_tokens
            .value
            .map(|v| metric_number(Some(v), exact))
            .unwrap_or_else(|| "Unavailable".into()),
        ratio: snapshot
            .context
            .used_tokens
            .value
            .zip(snapshot.context.capacity_tokens.value)
            .filter(|(_, capacity)| *capacity > 0)
            .map(|(used, capacity)| used as f64 / capacity as f64),
    });
    let verified =
        capture.starts_with("CAPTURING") || matches!(capture, "IDLE" | "OFFLINE" | "DISCONNECTED");
    let context = verified.then_some(context).flatten();
    let turn_available = token_available(&snapshot.latest_turn_tokens);
    let session_available = token_available(&snapshot.tokens);
    let activity = live_activity(snapshot, status, verified, resolved);
    DashboardViewModel {
        header: HeaderView {
            model: snapshot.model.value.clone(),
            effort: snapshot.reasoning_effort.value.clone(),
            project,
            status: status.into(),
            updated: relative_age(snapshot.last_activity_at),
            capture: format!("CAPTURE: {capture}"),
        },
        activity,
        context,
        limits: limits.and_then(limits_view),
        turn_tokens: (verified && turn_available).then(|| tokens(&snapshot.latest_turn_tokens)),
        session_tokens: (verified && session_available).then(|| {
            let mut view = tokens(&snapshot.tokens);
            let session_counts =
                crate::forecast::TokenCounts::from_session_metrics(&snapshot.tokens);
            view.total = metric_number(Some(session_counts.total), exact);
            view
        }),
        timing: verified.then(|| timing_view(snapshot)).flatten(),
        cost: verified.then(|| cost_view(snapshot)).flatten(),
        process_state: None,
        observability: verified.then(|| {
            crate::forecast::active_forecast(
                snapshot,
                throughput,
                pricing,
                baselines,
                Instant::now(),
                resolved,
            )
        }),
        latency: verified.then(|| latency.clone()),
        last_turn: last_turn_summary(snapshot, throughput),
        pre_session: None,
    }
}

fn live_activity(
    snapshot: &SessionSnapshot,
    status: &str,
    verified: bool,
    resolved: &crate::forecast::ResolvedLifecycle,
) -> Option<ActivityView> {
    if resolved.lifecycle == crate::forecast::ForecastLifecycle::Idle {
        return Some(ActivityView {
            title: "Idle".into(),
            category: "Waiting for the next turn".into(),
            operation: None,
            elapsed: None,
            summary: Some("Session is connected and ready".into()),
        });
    }
    let current = snapshot.timing.current_turn.as_ref();
    let operation = snapshot.timing.active_operations.first();
    let elapsed = resolved
        .started_at
        .map(|at| format_duration((chrono::Utc::now() - at).num_milliseconds().max(0) as u64));
    let category = snapshot
        .latest_activity
        .as_ref()
        .map(|activity| semantic_activity_label(&activity.label))
        .or_else(|| operation.map(|item| format!("{:?}", item.operation_kind)))
        .unwrap_or_else(|| match snapshot.status {
            SessionStatus::WaitingForApproval => "Waiting for approval".into(),
            SessionStatus::Generating => "Generating response".into(),
            SessionStatus::Compacting => "Compacting context".into(),
            SessionStatus::Idle | SessionStatus::Completed => "Waiting for the next turn".into(),
            _ => "Attached to session".into(),
        });
    Some(ActivityView {
        title: if resolved.lifecycle == crate::forecast::ForecastLifecycle::Completed {
            "Completed".into()
        } else if status == "LIVE" {
            "Working".into()
        } else if !verified || status == "WAITING" {
            "Attached".into()
        } else {
            "Idle".into()
        },
        category: if resolved.lifecycle == crate::forecast::ForecastLifecycle::Completed {
            "Turn completed".into()
        } else {
            category
        },
        operation: operation
            .and_then(|item| item.display_name.clone())
            .map(|name| safe_project(&name)),
        elapsed,
        summary: ((!verified || status == "WAITING")
            .then(|| "Attached — waiting for new events".into()))
        .or_else(|| {
            (status == "IDLE" && current.is_none()).then(|| "Session is connected and ready".into())
        }),
    })
}

fn last_turn_summary(
    snapshot: &SessionSnapshot,
    throughput: &crate::forecast::ThroughputTracker,
) -> Option<LastTurnSummary> {
    if snapshot.timing.current_turn.is_some() {
        return None;
    }
    completed_turn_summary(snapshot, throughput)
}

fn completed_turn_summary(
    snapshot: &SessionSnapshot,
    throughput: &crate::forecast::ThroughputTracker,
) -> Option<LastTurnSummary> {
    let turn = snapshot.timing.latest_completed_turn.as_ref()?;
    let duration_ms = turn.total.duration.value.map(|value| value.milliseconds);
    let tokens = crate::forecast::TokenCounts::from_turn_metrics(&snapshot.latest_turn_tokens);
    let average_rate = duration_ms
        .filter(|value| *value > 0)
        .map(|value| tokens.total as f64 / (value as f64 / 1_000.0));
    Some(LastTurnSummary {
        turn_key: turn
            .turn_id
            .clone()
            .or_else(|| turn.total.started_at.map(|at| at.to_rfc3339())),
        duration_ms,
        tokens: (tokens.total > 0).then_some(tokens.total),
        average_rate,
        peak_rate: throughput.last_completed_peak_rate(),
        first_output_ms: turn
            .first_model_event_latency
            .value
            .map(|value| value.milliseconds),
        completion_age_seconds: turn
            .total
            .completed_at
            .and_then(|at| (Utc::now() - at).to_std().ok())
            .map(|value| value.as_secs()),
        cost: snapshot
            .cost
            .latest_turn
            .total
            .value
            .as_ref()
            .map(|value| value.display.clone()),
    })
}

fn semantic_activity_label(label: &str) -> String {
    let lower = label.to_ascii_lowercase();
    if lower.contains("approval") {
        "Waiting for approval".into()
    } else if lower.contains("command") {
        "Running command".into()
    } else if lower.contains("mcp") {
        "Using MCP".into()
    } else if lower.contains("web") || lower.contains("search") {
        "Searching web".into()
    } else if lower.contains("compact") {
        "Compacting context".into()
    } else if lower.contains("complete") || lower.contains("finished") {
        "Turn completed".into()
    } else if lower.contains("turn") && lower.contains("start") {
        "Turn started".into()
    } else if lower.contains("generat") || lower.contains("model") || lower.contains("response") {
        "Generating response".into()
    } else {
        "Processing Codex event".into()
    }
}

fn token_available(tokens: &codexscope_core::TokenMetrics) -> bool {
    [
        tokens.input.value,
        tokens.cached_input.value,
        tokens.output.value,
        tokens.reasoning.value,
    ]
    .into_iter()
    .any(|value| value.is_some())
}

fn token_metric_audit(metric: &codexscope_core::MetricValue<Option<u64>>) -> (Option<u64>, String) {
    (metric.value, format!("{:?}", metric.quality))
}

fn token_source_audit(
    session: &SessionSnapshot,
    source_timestamp: Option<DateTime<Utc>>,
    sampled: bool,
) -> TokenSourceAudit {
    let tokens = &session.latest_turn_tokens;
    let (input, input_quality) = token_metric_audit(&tokens.input);
    let (cached_input, cached_input_quality) = token_metric_audit(&tokens.cached_input);
    let (output, output_quality) = token_metric_audit(&tokens.output);
    let (reasoning, reasoning_quality) = token_metric_audit(&tokens.reasoning);
    let (total, total_quality) = token_metric_audit(&tokens.total);
    TokenSourceAudit {
        source_timestamp,
        turn_key: session.timing.current_turn.as_ref().map(|turn| {
            turn.turn_id
                .clone()
                .or_else(|| turn.total.started_at.map(|at| at.to_rfc3339()))
                .unwrap_or_else(|| "active-turn-without-key".into())
        }),
        input,
        cached_input,
        output,
        reasoning,
        total,
        input_quality,
        cached_input_quality,
        output_quality,
        reasoning_quality,
        total_quality,
        semantics: format!("{:?}", tokens.semantics),
        source_event_type: session
            .latest_activity
            .as_ref()
            .map(|activity| semantic_activity_label(&activity.label)),
        token_metrics_updated_at: session.latest_turn_tokens_updated_at,
        sampled,
        deduplicated: !sampled,
    }
}

fn empty_live_view(capture: &str) -> DashboardViewModel {
    let mut view = sample_view(PreviewState::Empty);
    view.header.capture = capture.into();
    view
}

fn process_live_view(
    state: &ProcessStateFields,
    pre_session: &crate::pre_session::PreSessionView,
    limits: Option<&RateLimitAccountSnapshot>,
    account_usage: Option<&AccountUsageSnapshot>,
    openrouter_pricing: Option<&crate::openrouter::PricingSnapshot>,
) -> DashboardViewModel {
    let mut view = sample_view(PreviewState::Empty);
    if state.session_source_available || state.idle_session_associated {
        view.header.status = "ATTACHED".into();
        view.header.capture = "IDLE".into();
        view.header.model = state.selected_model.clone();
        view.header.effort = state.selected_effort.clone();
    } else if state.codex_processes_detected > 1 {
        view.header.status = format!(
            "{} CODEX PROCESSES DETECTED",
            state.codex_processes_detected
        );
        view.header.capture = "WAITING FOR A SESSION TO BEGIN".into();
    } else {
        view.header.status = "CODEX DETECTED".into();
        view.header.capture = "WAITING FOR FIRST TASK".into();
    }
    view.process_state = Some(state.clone());
    view.observability = None;
    let mut pre_session = pre_session.clone();
    if let Some(usage) = account_usage {
        crate::pre_session::apply_account_usage(&mut pre_session, usage);
    }
    if let Some(pricing) = openrouter_pricing {
        crate::pre_session::apply_openrouter_pricing(&mut pre_session, pricing);
    }
    view.pre_session = Some(pre_session);
    view.limits = limits.and_then(limits_view);
    view
}

fn safe_project(value: &str) -> String {
    value
        .rsplit(['\\', '/'])
        .next()
        .filter(|part| !part.is_empty())
        .unwrap_or("Codex session")
        .to_owned()
}

fn relative_age(value: Option<chrono::DateTime<chrono::Utc>>) -> String {
    value
        .map(|at| format!("{}s ago", (chrono::Utc::now() - at).num_seconds().max(0)))
        .unwrap_or_else(|| "waiting".into())
}

fn metric_number(value: Option<u64>, exact: bool) -> String {
    let Some(value) = value else {
        return "—".into();
    };
    if exact {
        return format_with_commas(value);
    }
    if value >= 1_000_000 {
        format!("{:.1}M", value as f64 / 1_000_000.0)
    } else if value >= 1_000 {
        format!("{:.1}K", value as f64 / 1_000.0)
    } else {
        value.to_string()
    }
}

fn format_with_commas(value: u64) -> String {
    let raw = value.to_string();
    let mut out = String::with_capacity(raw.len() + raw.len() / 3);
    for (index, ch) in raw.chars().enumerate() {
        if index > 0 && (raw.len() - index) % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

fn limits_view(snapshot: &RateLimitAccountSnapshot) -> Option<LimitsView> {
    let primary = snapshot.primary.as_ref()?;
    let used = primary.used_percent.value? / 100.0;
    let reset = primary
        .resets_at
        .value
        .map(|at| format!("resets {}", at.format("%b %-d")))
        .unwrap_or_else(|| "reset unavailable".into());
    Some(LimitsView {
        used,
        reset,
        credits: snapshot
            .reset_credits
            .as_ref()
            .map(|credits| format!("{} credits", credits.available_count)),
    })
}

fn timing_view(snapshot: &SessionSnapshot) -> Option<TimingView> {
    let latest = snapshot.timing.latest_completed_turn.as_ref()?;
    Some(TimingView {
        turn: latest
            .total
            .duration
            .value
            .map(|value| format_duration(value.milliseconds)),
        tools: snapshot
            .timing
            .cumulative_tool_time
            .value
            .map(|value| format_duration(value.milliseconds)),
        first_response: latest
            .first_model_event_latency
            .value
            .map(|value| format_duration(value.milliseconds)),
        approval: snapshot
            .timing
            .cumulative_approval_wait_time
            .value
            .map(|value| format_duration(value.milliseconds)),
    })
}

fn cost_view(snapshot: &SessionSnapshot) -> Option<CostView> {
    let latest = snapshot
        .cost
        .latest_turn
        .total
        .value
        .as_ref()?
        .display
        .clone();
    let known = snapshot
        .cost
        .session
        .total
        .value
        .as_ref()
        .map(|money| money.display.clone())
        .unwrap_or_else(|| "—".into());
    Some(CostView { latest, known })
}

fn format_duration(milliseconds: u64) -> String {
    if milliseconds >= 60_000 {
        format!(
            "{}m {}s",
            milliseconds / 60_000,
            (milliseconds / 1_000) % 60
        )
    } else if milliseconds >= 1_000 {
        format!("{:.1}s", milliseconds as f64 / 1_000.0)
    } else {
        format!("{}ms", milliseconds)
    }
}

fn render_help(frame: &mut Frame<'_>) {
    let area = frame.area();
    let width = area.width.min(48);
    let height = 13;
    let x = area.x + area.width.saturating_sub(width) / 2;
    let y = area.y + area.height.saturating_sub(height) / 2;
    let popup = Rect::new(x, y, width, height.min(area.height));
    let text = vec![
        Line::from(Span::styled(
            "Controls",
            Style::default().add_modifier(Modifier::BOLD),
        )),
        Line::from("q / Esc   quit or close help"),
        Line::from("p         pause visible updates"),
        Line::from("r         redraw"),
        Line::from("e         exact / compact numbers"),
        Line::from("f         forecast detail"),
        Line::from("c         context detail"),
        Line::from("$         cost detail"),
        Line::from("Up/Down    scroll active overlay"),
        Line::from("?         close help"),
    ];
    frame.render_widget(
        Paragraph::new(text).block(Block::default().borders(Borders::ALL).title(" Help ")),
        popup,
    );
}

fn render_cost_detail(frame: &mut Frame<'_>, view: &DashboardViewModel, scroll: u16) {
    let Some(summary) = view.pre_session.as_ref() else {
        return;
    };
    let area = frame.area();
    let width = area.width.saturating_sub(8).min(72);
    let height = area.height.saturating_sub(6).clamp(3, 16);
    let popup = Rect::new(
        (area.width - width) / 2,
        (area.height - height) / 2,
        width,
        height,
    );
    let t = &summary.all_time;
    let detail = &summary.cost_detail;
    let dollars = if t.priced_tokens > 0 {
        format!(
            "${}.{:02}",
            t.api_equivalent_microusd / 1_000_000,
            (t.api_equivalent_microusd % 1_000_000) / 10_000
        )
    } else {
        "Unavailable".into()
    };
    let coverage = if t.total() > 0 {
        format!("{:.1}%", t.priced_tokens as f64 * 100.0 / t.total() as f64)
    } else {
        "Unavailable".into()
    };
    let lines = vec![
        Line::from("Historical cost detail"),
        Line::from(format!(
            "Input {} · cached {} · output {} · reasoning {}",
            crate::pre_session::format_tokens(t.input),
            crate::pre_session::format_tokens(t.cached),
            crate::pre_session::format_tokens(t.output),
            crate::pre_session::format_tokens(t.reasoning)
        )),
        Line::from(format!("API equivalent {dollars} · coverage {coverage}")),
        Line::from(format!(
            "Priced {} · unpriced {}",
            crate::pre_session::format_tokens(t.priced_tokens),
            crate::pre_session::format_tokens(t.unpriced_tokens)
        )),
        Line::from(format!(
            "Models {} · registry {} · quality {}",
            detail
                .tokens_by_model
                .keys()
                .cloned()
                .collect::<Vec<_>>()
                .join(" · "),
            detail.registry_revision,
            detail.quality
        )),
        Line::from(format!("Cost by model {:?}", detail.cost_by_model_microusd)),
        Line::from(format!(
            "Cost by category {:?}",
            detail.cost_by_category_microusd
        )),
        Line::from(format!("Rates {:?}", detail.rates)),
        Line::from(format!(
            "Unknown/unpriced tokens {}",
            crate::pre_session::format_tokens(detail.unpriced_tokens)
        )),
        Line::from("Cache writes Unavailable · long-context adjustments request-evidence only"),
        Line::from("Subscription comparison Unavailable unless explicitly configured"),
        Line::from("API equivalent is hypothetical and is not an invoice or guaranteed saving."),
    ];
    frame.render_widget(
        Paragraph::new(lines).scroll((scroll, 0)).block(
            Block::default()
                .borders(Borders::ALL)
                .title(" $ Cost detail "),
        ),
        popup,
    );
}

fn render_forecast_detail(frame: &mut Frame<'_>, view: &DashboardViewModel, scroll: u16) {
    let Some(metrics) = view.observability.as_ref() else {
        return;
    };
    let area = frame.area();
    let width = area.width.saturating_sub(8).min(82);
    let height = area.height.saturating_sub(6).clamp(4, 20);
    let popup = Rect::new(
        (area.width - width) / 2,
        (area.height - height) / 2,
        width,
        height,
    );
    let lines = vec![
        Line::from("Forecast detail"),
        Line::from(format!(
            "Throughput samples {} · window {:.1}s",
            metrics.throughput.sample_count, metrics.throughput.window_seconds
        )),
        Line::from("Windows instant/short/stable/task: 250ms / 2s / 10s / active-turn"),
        Line::from(format!(
            "Selected {} · freshness {:?} · sample interval {:?}ms",
            metrics.throughput.selected_window,
            metrics.throughput.freshness,
            metrics.throughput.sample_interval_ms
        )),
        Line::from(format!(
            "Last sample age {:?} · token update age {:?} · source {:?}",
            metrics.throughput.last_sample_age_seconds,
            metrics.throughput.last_token_update_age_seconds,
            metrics.throughput.sample_source
        )),
        Line::from(format!(
            "Completion {}",
            metrics.completion.reason.as_deref().unwrap_or("available")
        )),
        Line::from(format!(
            "Token estimate {}",
            metrics.tokens.reason.as_deref().unwrap_or("available")
        )),
        Line::from(format!(
            "Cost estimate {}",
            metrics.cost.reason.as_deref().unwrap_or("available")
        )),
        Line::from("All future values are Estimated; observed counters are Exact or Derived."),
    ];
    frame.render_widget(
        Paragraph::new(lines)
            .scroll((scroll, 0))
            .block(Block::default().borders(Borders::ALL).title(" f Forecast ")),
        popup,
    );
}

fn render_context_detail(frame: &mut Frame<'_>, view: &DashboardViewModel, scroll: u16) {
    let Some(metrics) = view.observability.as_ref() else {
        return;
    };
    let area = frame.area();
    let width = area.width.saturating_sub(8).min(82);
    let height = area.height.saturating_sub(6).clamp(4, 20);
    let popup = Rect::new(
        (area.width - width) / 2,
        (area.height - height) / 2,
        width,
        height,
    );
    let c = &metrics.compaction;
    let lines = vec![
        Line::from("Context and compaction detail"),
        Line::from(format!(
            "Used {:?} · capacity {:?} · remaining {:?}",
            c.used, c.capacity, c.remaining
        )),
        Line::from(format!(
            "Utilization {:?}% · risk {:?}",
            c.utilization_percent, c.risk
        )),
        Line::from(format!(
            "Observed {} · latest {:?}",
            c.observed_count, c.latest_at
        )),
        Line::from(format!(
            "Before {:?} · after {:?} · reclaimed {:?}",
            c.before_tokens, c.after_tokens, c.reclaimed_tokens
        )),
        Line::from(format!(
            "Estimated next {:?}s · additional {:?} · final {:?}",
            c.estimated_seconds_to_next, c.estimated_additional, c.estimated_final_count
        )),
    ];
    frame.render_widget(
        Paragraph::new(lines)
            .scroll((scroll, 0))
            .block(Block::default().borders(Borders::ALL).title(" c Context ")),
        popup,
    );
}

fn sample_view(state: PreviewState) -> DashboardViewModel {
    if matches!(
        state,
        PreviewState::PreSessionCurrentRun
            | PreviewState::PreSessionEmpty
            | PreviewState::PreSessionPersistent
    ) {
        let mut view = sample_view(PreviewState::Empty);
        view.header.status = "CODEX DETECTED".into();
        view.header.capture = "WAITING FOR FIRST TASK".into();
        view.process_state = Some(ProcessStateFields {
            process_detection_state: Some("CODEX_DETECTED".into()),
            codex_processes_detected: 1,
            unmatched_codex_processes: 1,
            ..Default::default()
        });
        let mut summary = crate::pre_session::empty(false);
        if state != PreviewState::PreSessionEmpty {
            summary.history_enabled = state == PreviewState::PreSessionPersistent;
            summary.quality = crate::pre_session::Quality::Exact;
            summary.source = if state == PreviewState::PreSessionPersistent {
                crate::pre_session::SourceKind::Persistent
            } else {
                crate::pre_session::SourceKind::CurrentRun
            };
            summary.today.input = 100_000;
            summary.today.cached = 25_000;
            summary.today.output = 4_000;
            summary.today.reasoning = 1_000;
            summary.week = summary.today;
            summary.all_time = summary.today;
            summary.all_time.sessions = 1;
            summary.all_time.tasks = 1;
            summary.active_days = 1;
            summary.records.longest_task = Some(Duration::from_secs(761));
            summary.records.peak_task = Some(summary.today.total());
            summary.recent = Some(crate::pre_session::RecentSession {
                id: "019f6d8b1234bec9".into(),
                project: r"C:\SyndridCLI".into(),
                model: Some("GPT-5.6 Luna".into()),
                effort: Some("medium".into()),
                duration: Some(Duration::from_secs(761)),
                tokens: summary.today.total(),
                ended_at: Some(Utc::now()),
                status: "Completed".into(),
                api_equivalent_microusd: Some(1_234_000),
                pricing_coverage: Some(100.0),
            });
        }
        view.pre_session = Some(summary);
        return view;
    }
    let header = HeaderView {
        model: (!matches!(state, PreviewState::Unavailable | PreviewState::Empty))
            .then(|| "gpt-5.6-luna".into()),
        effort: (!matches!(state, PreviewState::Unavailable | PreviewState::Empty))
            .then(|| "medium".into()),
        project: if matches!(state, PreviewState::Unavailable | PreviewState::Empty) {
            "Codex session".into()
        } else {
            "SyndridCLI".into()
        },
        status: match state {
            PreviewState::Active => "LIVE".into(),
            PreviewState::Idle => "IDLE".into(),
            PreviewState::Empty => "WAITING".into(),
            PreviewState::Unavailable => "DISCONNECTED".into(),
            PreviewState::PreSessionCurrentRun
            | PreviewState::PreSessionEmpty
            | PreviewState::PreSessionPersistent => "CODEX DETECTED".into(),
        },
        updated: if state == PreviewState::Empty {
            "—".into()
        } else {
            "1s ago".into()
        },
        capture: match state {
            PreviewState::Active => "CAPTURING".into(),
            PreviewState::Idle => "ATTACHED".into(),
            PreviewState::Empty => "CAPTURE: waiting".into(),
            PreviewState::Unavailable => "OFFLINE".into(),
            PreviewState::PreSessionCurrentRun
            | PreviewState::PreSessionEmpty
            | PreviewState::PreSessionPersistent => "WAITING FOR FIRST TASK".into(),
        },
    };
    match state {
        PreviewState::Empty => DashboardViewModel {
            header,
            activity: None,
            context: None,
            limits: None,
            turn_tokens: None,
            session_tokens: None,
            timing: None,
            cost: None,
            process_state: None,
            observability: None,
            latency: None,
            last_turn: None,
            pre_session: None,
        },
        PreviewState::Unavailable => DashboardViewModel {
            header,
            activity: Some(ActivityView {
                title: "Waiting".into(),
                category: "No active work".into(),
                operation: None,
                elapsed: None,
                summary: Some("Telemetry will appear when a verified session is available".into()),
            }),
            context: None,
            limits: None,
            turn_tokens: None,
            session_tokens: None,
            timing: None,
            cost: None,
            process_state: None,
            observability: None,
            latency: None,
            last_turn: None,
            pre_session: None,
        },
        PreviewState::Idle => DashboardViewModel {
            header,
            activity: Some(ActivityView {
                title: "Idle".into(),
                category: "Waiting for the next turn".into(),
                operation: None,
                elapsed: None,
                summary: Some("Session is connected and ready".into()),
            }),
            context: Some(context()),
            limits: Some(limits()),
            turn_tokens: Some(tokens("42.8K", "39.2K", "2.1K", "512", Some("$0.055"))),
            session_tokens: Some(tokens("115.1M", "112.4M", "297.3K", "75.1K", Some("$1.51"))),
            timing: Some(timing()),
            cost: Some(CostView {
                latest: "$0.055".into(),
                known: "$1.51".into(),
            }),
            process_state: None,
            observability: None,
            latency: None,
            last_turn: None,
            pre_session: None,
        },
        PreviewState::Active => DashboardViewModel {
            header,
            activity: Some(ActivityView {
                title: "Working".into(),
                category: "Running tool".into(),
                operation: Some("Editing Rust files".into()),
                elapsed: Some("00:42".into()),
                summary: None,
            }),
            context: Some(context()),
            limits: Some(limits()),
            turn_tokens: Some(tokens("42.8K", "39.2K", "2.1K", "512", Some("$0.055"))),
            session_tokens: Some(tokens("115.1M", "112.4M", "297.3K", "75.1K", Some("$1.51"))),
            timing: Some(timing()),
            cost: Some(CostView {
                latest: "$0.055".into(),
                known: "$1.51".into(),
            }),
            process_state: None,
            observability: None,
            latency: None,
            last_turn: None,
            pre_session: None,
        },
        PreviewState::PreSessionCurrentRun
        | PreviewState::PreSessionEmpty
        | PreviewState::PreSessionPersistent => unreachable!(),
    }
}

fn context() -> ContextView {
    ContextView {
        used: "188K".into(),
        capacity: "258K".into(),
        remaining: "29% remaining".into(),
        ratio: Some(0.73),
    }
}

fn limits() -> LimitsView {
    LimitsView {
        used: 0.61,
        reset: "resets Jul 23".into(),
        credits: Some("2 credits".into()),
    }
}

fn tokens(
    input: &str,
    cached: &str,
    output: &str,
    reasoning: &str,
    cost: Option<&str>,
) -> TokenView {
    TokenView {
        input: input.into(),
        cached: cached.into(),
        uncached: "—".into(),
        output: output.into(),
        reasoning: reasoning.into(),
        total: "—".into(),
        cost: cost.map(str::to_owned),
    }
}

fn timing() -> TimingView {
    TimingView {
        turn: Some("1m 48s".into()),
        tools: Some("42s".into()),
        first_response: Some("1.7s".into()),
        approval: Some("18s".into()),
    }
}

fn render(frame: &mut Frame<'_>, view: &DashboardViewModel, no_color: bool) {
    let area = frame.area();
    if area.width < 50 || area.height < 15 {
        let text = vec![
            Line::from(Span::styled("CodexScope", heading_style(no_color))),
            Line::from(""),
            Line::from(Span::styled(
                "Terminal too small",
                Style::default().add_modifier(Modifier::BOLD),
            )),
            Line::from("Resize to at least 50 × 15"),
        ];
        frame.render_widget(Paragraph::new(text).centered(), area);
        return;
    }
    let footer_height = if area.width < 80 { 1 } else { 2 };
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(1),
            Constraint::Length(footer_height),
        ])
        .split(area);
    render_header(frame, chunks[0], &view.header, no_color);
    if view.pre_session.is_some()
        && view
            .process_state
            .as_ref()
            .is_some_and(|state| state.process_detection_state.as_deref() == Some("CODEX_DETECTED"))
    {
        render_pre_session(frame, chunks[1], view, no_color);
    } else if view.header.status == "WAITING" && view.activity.is_none() {
        render_empty(frame, chunks[1], no_color);
    } else {
        render_dashboard(frame, chunks[1], view, no_color);
    }
    render_footer(frame, chunks[2], no_color);
}

fn render_pre_session(
    frame: &mut Frame<'_>,
    area: Rect,
    view: &DashboardViewModel,
    no_color: bool,
) {
    let Some(summary) = view.pre_session.as_ref() else {
        return;
    };
    let narrow = area.width < 80;
    let compact_height = area.height <= 20;
    let all_time_height = if summary.openrouter_estimate.is_some() {
        if compact_height { 12 } else { 14 }
    } else if compact_height {
        4
    } else {
        6
    };
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(if narrow || compact_height { 5 } else { 8 }),
            Constraint::Length(all_time_height),
            Constraint::Length(if narrow {
                if compact_height { 8 } else { 12 }
            } else if compact_height {
                5
            } else {
                6
            }),
            Constraint::Min(3),
        ])
        .split(area);
    let pair = |a: Rect, _b: Rect| {
        Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
            .split(a)
    };
    let top = pair(rows[0], rows[0]);
    render_usage_panel(
        frame,
        top[0],
        "Today",
        &summary.today,
        summary,
        view.limits.as_ref(),
        no_color,
    );
    render_usage_panel(
        frame,
        top[1],
        "This week",
        &summary.week,
        summary,
        view.limits.as_ref(),
        no_color,
    );
    let middle = pair(rows[1], rows[1]);
    render_all_time(frame, middle[0], summary, no_color);
    render_records(frame, middle[1], summary, no_color);
    let bottom = if narrow {
        Layout::default()
            .direction(Direction::Vertical)
            .constraints(if compact_height {
                [Constraint::Length(3), Constraint::Length(2)]
            } else {
                [Constraint::Length(6), Constraint::Length(6)]
            })
            .split(rows[2])
            .to_vec()
    } else {
        pair(rows[2], rows[2]).to_vec()
    };
    render_environment(
        frame,
        bottom[0],
        view.process_state.as_ref(),
        summary,
        no_color,
    );
    render_readiness(
        frame,
        bottom[1],
        view.process_state.as_ref(),
        summary,
        no_color,
    );
    render_recent(frame, rows[3], summary, no_color);
}

fn panel(
    frame: &mut Frame<'_>,
    area: Rect,
    title: &str,
    lines: Vec<Line<'static>>,
    no_color: bool,
) {
    frame.render_widget(
        Paragraph::new(lines).block(
            Block::default()
                .borders(Borders::ALL)
                .title(Span::styled(format!(" {title} "), heading_style(no_color))),
        ),
        area,
    );
}
fn token_lines(
    t: &crate::pre_session::UsageTotals,
    include_detail: bool,
    quality: crate::pre_session::Quality,
) -> Vec<Line<'static>> {
    let mut lines = vec![
        Line::from(format!(
            "{} tokens",
            crate::pre_session::compact_tokens(t.total())
        )),
        Line::from(format!(
            "{} {}",
            crate::pre_session::format_tokens(t.total()),
            match quality {
                crate::pre_session::Quality::Exact => "exact",
                crate::pre_session::Quality::CodexReported => "Codex reported",
                crate::pre_session::Quality::Derived => "derived",
                crate::pre_session::Quality::Unavailable => "unavailable",
            }
        )),
    ];
    if t.priced_tokens > 0 {
        let dollars = format!(
            "${}.{:02}",
            t.api_equivalent_microusd / 1_000_000,
            (t.api_equivalent_microusd % 1_000_000) / 10_000
        );
        lines.push(Line::from(format!("Local API equivalent  {dollars}")));
        lines.push(Line::from(format!(
            "Local pricing coverage {:.1}%",
            if t.total() == 0 {
                0.0
            } else {
                t.priced_tokens as f64 * 100.0 / t.total() as f64
            }
        )));
    } else if t.unpriced_tokens > 0 {
        lines.push(Line::from("Local API equivalent  Partial"));
        lines.push(Line::from("Local pricing coverage Unavailable"));
    }
    if include_detail {
        for (label, value) in [
            ("Input", t.input),
            ("Cached", t.cached),
            ("Output", t.output),
            ("Reasoning", t.reasoning),
        ] {
            lines.push(Line::from(format!(
                "{label:<10}{:>12}",
                crate::pre_session::format_tokens(value)
            )))
        }
    }
    lines
}
fn render_usage_panel(
    frame: &mut Frame<'_>,
    area: Rect,
    title: &str,
    t: &crate::pre_session::UsageTotals,
    s: &crate::pre_session::PreSessionView,
    limits: Option<&LimitsView>,
    no_color: bool,
) {
    if !s.history_enabled {
        if s.quality != crate::pre_session::Quality::Unavailable {
            let label = format!("{title} · This run");
            let mut lines = token_lines(t, area.width >= 34 && area.height >= 8, s.quality);
            lines.push(Line::from("Runtime-only metrics"));
            panel(frame, area, &label, lines, no_color);
            return;
        }
        panel(
            frame,
            area,
            title,
            vec![
                Line::from("Runtime metrics"),
                Line::from("No activity recorded this run"),
            ],
            no_color,
        );
        return;
    }
    if s.quality == crate::pre_session::Quality::Unavailable {
        panel(
            frame,
            area,
            title,
            vec![
                Line::from("Historical metrics"),
                Line::from("No persisted usage data"),
            ],
            no_color,
        );
        return;
    }
    let mut lines = token_lines(t, area.width >= 34 && area.height >= 8, s.quality);
    if title == "This week" && area.height >= 6 {
        lines.push(Line::from(format!("Active days   {}", s.active_days)));
        lines.push(Line::from(format!(
            "Avg/day       {}",
            crate::pre_session::format_tokens(s.average_day)
        )));
        if let Some(l) = limits {
            lines.push(Line::from(format!(
                "Account quota  {:.0}% used",
                l.used * 100.0
            )));
        }
    }
    panel(frame, area, title, lines, no_color)
}
fn render_all_time(
    frame: &mut Frame<'_>,
    area: Rect,
    s: &crate::pre_session::PreSessionView,
    no_color: bool,
) {
    if !s.history_enabled {
        if s.quality != crate::pre_session::Quality::Unavailable {
            let t = &s.all_time;
            let l = vec![
                Line::from(format!(
                    "{} tokens",
                    crate::pre_session::compact_tokens(t.total())
                )),
                Line::from(format!(
                    "{} exact · This run",
                    crate::pre_session::format_tokens(t.total())
                )),
                Line::from(format!("Sessions      {}", t.sessions)),
                Line::from(format!("Tasks         {}", t.tasks)),
                Line::from("Runtime-only metrics"),
            ];
            panel(frame, area, "All-time · This run", l, no_color);
            return;
        }
        panel(
            frame,
            area,
            "All-time tracked",
            vec![
                Line::from("Runtime metrics"),
                Line::from("No activity recorded this run"),
            ],
            no_color,
        );
        return;
    }
    if s.quality == crate::pre_session::Quality::Unavailable {
        panel(
            frame,
            area,
            "All-time tracked",
            vec![
                Line::from("Historical metrics"),
                Line::from("No persisted usage data"),
            ],
            no_color,
        );
        return;
    }
    let t = &s.all_time;
    let mut l = token_lines(t, false, s.quality);
    l.push(Line::from(format!("Sessions      {}", t.sessions)));
    l.push(Line::from(format!("Tasks         {}", t.tasks)));
    l.push(Line::from(
        "Local API equivalent is shown for the attributed subset.",
    ));
    if let Some(estimate) = &s.openrouter_estimate {
        l.extend(openrouter_estimate_lines(estimate));
    }
    l.push(Line::from(format!(
        "First tracked {}",
        s.first_tracked
            .map(|d| d.format("%b %-d, %Y").to_string())
            .unwrap_or_else(|| "Unavailable".into())
    )));
    panel(frame, area, "All-time tracked", l, no_color)
}
fn render_records(
    frame: &mut Frame<'_>,
    area: Rect,
    s: &crate::pre_session::PreSessionView,
    no_color: bool,
) {
    let r = &s.records;
    let l = vec![
        Line::from(format!(
            "Current streak   {}",
            if s.history_enabled {
                crate::pre_session::plural(r.current_streak as u64, "day")
            } else {
                "This run only".into()
            }
        )),
        Line::from(format!(
            "Longest streak   {}",
            if s.history_enabled {
                crate::pre_session::plural(r.longest_streak as u64, "day")
            } else {
                "History disabled".into()
            }
        )),
        Line::from(format!(
            "Longest task     {}",
            r.longest_task
                .map(crate::pre_session::format_duration)
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Longest value    {}",
            r.longest_task_value_microusd
                .map(|v| format!("${}.{:02}", v / 1_000_000, (v % 1_000_000) / 10_000))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Peak task        {} tokens",
            r.peak_task
                .map(crate::pre_session::format_tokens)
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Peak task value  {}",
            r.peak_task_value_microusd
                .map(|v| format!("${}.{:02}", v / 1_000_000, (v % 1_000_000) / 10_000))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Peak day         {}",
            r.peak_day
                .map(|(_, v)| format!("{} tokens", crate::pre_session::format_tokens(v)))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Peak day value   {}",
            r.peak_day_value_microusd
                .map(|v| format!("${}.{:02}", v / 1_000_000, (v % 1_000_000) / 10_000))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from("API equivalent is hypothetical and is not an invoice or guaranteed saving."),
    ];
    let mut l = l;
    if let Some(usage) = &s.account_usage {
        l.push(Line::from(format!(
            "Account source    Codex reported{}",
            if matches!(
                usage.availability,
                codexscope_core::AccountUsageAvailability::Stale
            ) {
                " (stale)"
            } else {
                ""
            }
        )));
        if let Some(buckets) = &usage.daily_usage_buckets {
            let values = buckets
                .iter()
                .filter_map(|bucket| {
                    chrono::NaiveDate::parse_from_str(&bucket.start_date, "%Y-%m-%d")
                        .ok()
                        .map(|date| (date, bucket.tokens))
                })
                .collect::<std::collections::BTreeMap<_, _>>();
            let calendar = values
                .keys()
                .next()
                .zip(values.keys().next_back())
                .map(|(start, end)| {
                    let mut date = *start;
                    let mut days = Vec::new();
                    while date <= *end {
                        days.push(format!(
                            "{} {}",
                            date.format("%m-%d"),
                            crate::pre_session::compact_tokens(
                                values.get(&date).copied().unwrap_or(0)
                            )
                        ));
                        date += chrono::Duration::days(1);
                    }
                    days.into_iter()
                        .rev()
                        .take(7)
                        .collect::<Vec<_>>()
                        .into_iter()
                        .rev()
                        .collect::<Vec<_>>()
                        .join(" · ")
                })
                .unwrap_or_else(|| "Unavailable".into());
            l.push(Line::from(format!("Daily activity   {calendar}")));
        }
        l.push(Line::from(format!(
            "Local history    {} tokens",
            crate::pre_session::format_tokens(s.local_all_time_tokens)
        )));
        l.push(Line::from(
            "Difference       Not represented in available local sources",
        ));
    }
    if let Some(estimate) = &s.openrouter_estimate {
        l.push(Line::from(format!(
            "OpenRouter-priced subset value {}",
            estimate
                .priced_subset_microusd
                .map(format_microusd)
                .unwrap_or_else(|| "Unavailable".into())
        )));
        l.push(Line::from(format!(
            "OpenRouter pricing coverage {}",
            estimate
                .coverage_percent
                .map(|value| format!("{value:.1}%"))
                .unwrap_or_else(|| "Unavailable".into())
        )));
        l.push(Line::from(format!(
            "Estimated OpenRouter lifetime value {}",
            estimate
                .estimated_lifetime_microusd
                .map(format_microusd)
                .unwrap_or_else(|| "Unavailable".into())
        )));
        l.push(Line::from(format!(
            "Confidence        {}",
            estimate
                .confidence
                .as_ref()
                .map(|confidence| format!("{confidence:?}"))
                .unwrap_or_else(|| "Unavailable".into())
        )));
        l.push(Line::from(format!(
            "Pricing source    {}{}",
            estimate.source,
            if estimate.stale { " (stale)" } else { "" }
        )));
        l.push(Line::from(format!(
            "Pricing updated   {}",
            estimate
                .fetched_at
                .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
                .unwrap_or_else(|| "Unavailable".into())
        )));
        l.push(Line::from(format!("Method            {}", estimate.method)));
        if let Some(error) = &estimate.error {
            l.push(Line::from(format!(
                "OpenRouter estimate unavailable: {error}"
            )));
        }
        l.push(Line::from(
            "Extrapolated from locally attributed tokens; actual historical mix, routing, caching, and prices may differ.",
        ));
    }
    panel(frame, area, "Records & streaks", l, no_color)
}

fn format_microusd(value: u64) -> String {
    let cents = value.saturating_add(5_000) / 10_000;
    format!("${}.{:02}", cents / 100, cents % 100)
}

fn openrouter_estimate_lines(estimate: &crate::openrouter::LifetimeEstimate) -> Vec<Line<'static>> {
    let mut lines = vec![
        Line::from(format!(
            "OpenRouter-priced subset {}",
            estimate
                .priced_subset_microusd
                .map(format_microusd)
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Estimated OpenRouter lifetime value {}",
            estimate
                .estimated_lifetime_microusd
                .map(format_microusd)
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "OpenRouter pricing coverage {}",
            estimate
                .coverage_percent
                .map(|value| format!("{value:.1}%"))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Confidence        {}",
            estimate
                .confidence
                .as_ref()
                .map(|confidence| format!("{confidence:?}"))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Pricing source    {}{}",
            estimate.source,
            if estimate.stale { " (stale)" } else { "" }
        )),
        Line::from(format!(
            "Pricing updated   {}",
            estimate
                .fetched_at
                .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!("Method            {}", estimate.method)),
    ];
    if let Some(reason) = &estimate.error {
        lines.push(Line::from(format!(
            "OpenRouter estimate unavailable: {reason}"
        )));
    }
    lines
}
fn render_environment(
    frame: &mut Frame<'_>,
    area: Rect,
    state: Option<&ProcessStateFields>,
    s: &crate::pre_session::PreSessionView,
    no_color: bool,
) {
    let count = state.map(|v| v.codex_processes_detected).unwrap_or(0);
    let last = s
        .recent
        .as_ref()
        .map(|r| {
            crate::pre_session::middle_path(&r.project, area.width.saturating_sub(24) as usize)
        })
        .unwrap_or_else(|| "Unavailable".into());
    let current_directory = if area.width < 50 {
        "After first task"
    } else {
        "Available after first task"
    };
    let current_directory = state
        .and_then(|value| value.current_directory.as_deref())
        .map(|value| crate::pre_session::middle_path(value, area.width.saturating_sub(24) as usize))
        .unwrap_or_else(|| {
            if state.is_some_and(|value| value.session_source_available) {
                "Unavailable from live attachment".into()
            } else {
                current_directory.into()
            }
        });
    let l = if area.height <= 6 {
        vec![
            Line::from(format!("Current directory   {current_directory}")),
            Line::from(format!("Last directory      {last}")),
            Line::from(format!("External processes  {count}")),
            Line::from(format!(
                "Detection Native Windows · History {}",
                if s.history_enabled {
                    "Enabled"
                } else {
                    "Disabled"
                }
            )),
        ]
    } else {
        vec![
            Line::from(format!("Current directory   {current_directory}")),
            Line::from(format!("Last directory      {last}")),
            Line::from(format!("External processes  {count}")),
            Line::from("Detection            Native Windows"),
            Line::from("Polling              2s"),
            Line::from(if s.history_enabled {
                "History             Enabled"
            } else {
                "History             Disabled"
            }),
        ]
    };
    panel(frame, area, "Codex environment", l, no_color)
}
fn render_readiness(
    frame: &mut Frame<'_>,
    area: Rect,
    state: Option<&ProcessStateFields>,
    s: &crate::pre_session::PreSessionView,
    no_color: bool,
) {
    let process = if state.is_some_and(|v| v.codex_processes_detected > 0) {
        "Ready"
    } else {
        "Unavailable"
    };
    let history = if !s.history_enabled {
        "Disabled"
    } else if s.quality == crate::pre_session::Quality::Unavailable {
        "Empty"
    } else {
        "Ready"
    };
    let process_only =
        state.is_none_or(|v| !v.session_source_available && !v.idle_session_associated);
    let l = if process_only {
        if area.height <= 6 {
            vec![
                Line::from(format!("Process detected     {process}")),
                Line::from("Session initialized Waiting for first task"),
                Line::from("Telemetry not started · Metrics empty"),
            ]
        } else {
            vec![
                Line::from(format!("Process detected     {process}")),
                Line::from("Session initialized Waiting for first task"),
                Line::from("Telemetry stream    Not started"),
                Line::from("Runtime metrics     Empty"),
                Line::from(format!("History metrics      {history}")),
            ]
        }
    } else if area.height <= 6 {
        vec![
            Line::from(format!("Process detected     {process}")),
            Line::from("Rollout discovered   Ready"),
            Line::from("Session attached     Ready"),
            Line::from(format!("Telemetry received   Waiting · History {history}")),
        ]
    } else {
        vec![
            Line::from(format!("Process detected     {process}")),
            Line::from("Rollout discovered   Ready"),
            Line::from("Session attached     Ready"),
            Line::from("Telemetry received   Waiting"),
            Line::from(format!("History metrics      {history}")),
        ]
    };
    panel(frame, area, "Capture readiness", l, no_color)
}
fn render_recent(
    frame: &mut Frame<'_>,
    area: Rect,
    s: &crate::pre_session::PreSessionView,
    no_color: bool,
) {
    let l = if let Some(r) = &s.recent {
        vec![
            Line::from(format!(
                "Session ID  {}    Directory  {}",
                crate::pre_session::short_id(&r.id),
                crate::pre_session::middle_path(&r.project, area.width.saturating_sub(48) as usize)
            )),
            Line::from(format!(
                "Model       {}    {}   {}",
                r.model.as_deref().unwrap_or("Unavailable"),
                r.effort.as_deref().unwrap_or("Effort unavailable"),
                r.duration
                    .map(crate::pre_session::format_duration)
                    .unwrap_or_else(|| "Duration unavailable".into())
            )),
            Line::from(format!(
                "Tokens      {} exact    {}    Status {}",
                crate::pre_session::format_tokens(r.tokens),
                r.ended_at
                    .map(|d| relative_age(Some(d)))
                    .unwrap_or_else(|| "Observed time unavailable".into()),
                r.status
            )),
            Line::from(format!(
                "API equivalent {}    Coverage {}",
                r.api_equivalent_microusd
                    .map(|v| format!("${}.{:02}", v / 1_000_000, (v % 1_000_000) / 10_000))
                    .unwrap_or_else(|| "Partial".into()),
                r.pricing_coverage
                    .map(|v| format!("{v:.1}%"))
                    .unwrap_or_else(|| "Unavailable".into())
            )),
        ]
    } else {
        vec![Line::from(if s.history_enabled {
            "No tracked sessions yet"
        } else {
            "No tracked sessions this run"
        })]
    };
    panel(frame, area, "Most recent session", l, no_color)
}

fn render_header(frame: &mut Frame<'_>, area: Rect, header: &HeaderView, no_color: bool) {
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(if no_color { Color::Reset } else { Color::Cyan }))
        .title(Span::styled(" CodexScope ", heading_style(no_color)));
    let inner = block.inner(area);
    frame.render_widget(block, area);
    let identity = [header.model.clone(), header.effort.clone()]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" · ");
    let left = if identity.is_empty() {
        header.project.clone()
    } else {
        format!("{identity}     {}", header.project)
    };
    let right = format!(
        "{} · {} · updated {}",
        header.status, header.capture, header.updated
    );
    let available = inner.width as usize;
    let right_len = right.chars().count().min(available);
    let gap = available.saturating_sub(left.chars().count() + right_len);
    let line = Line::from(vec![
        Span::styled(truncate(&left, available), Style::default()),
        Span::raw(" ".repeat(gap)),
        Span::styled(
            truncate(&right, right_len),
            status_style(&header.status, no_color),
        ),
    ]);
    frame.render_widget(Paragraph::new(line), inner);
}

fn render_dashboard(frame: &mut Frame<'_>, area: Rect, view: &DashboardViewModel, no_color: bool) {
    if let Some(observability) = &view.observability {
        render_observability(frame, area, view, observability, no_color);
        return;
    }
    let narrow = area.width < 80;
    let standard = area.width < 120;
    let activity_height = if view.activity.is_some() { 4 } else { 0 };
    let timing_height = if view.timing.is_some() { 6 } else { 0 };
    let token_height = if view.turn_tokens.is_some() || view.session_tokens.is_some() {
        7
    } else {
        0
    };
    let context_height = if view.context.is_some() || view.limits.is_some() {
        4
    } else {
        0
    };
    let cost_height = if view.cost.is_some() { 2 } else { 0 };
    let sections = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(activity_height),
            Constraint::Length(context_height),
            Constraint::Length(token_height),
            Constraint::Length(timing_height),
            Constraint::Length(cost_height),
            Constraint::Min(0),
        ])
        .split(area);
    if let Some(activity) = &view.activity {
        render_activity(frame, sections[0], activity, no_color);
    }
    if view.context.is_some() || view.limits.is_some() {
        if narrow || standard {
            let stacked = Layout::default()
                .direction(Direction::Vertical)
                .constraints([Constraint::Length(2), Constraint::Length(2)])
                .split(sections[1]);
            if let Some(context) = &view.context {
                render_context(frame, stacked[0], context, no_color);
            }
            if let Some(limits) = &view.limits {
                render_limits(frame, stacked[1], limits, no_color);
            }
        } else {
            let columns = Layout::default()
                .direction(Direction::Horizontal)
                .constraints([Constraint::Percentage(55), Constraint::Percentage(45)])
                .split(sections[1]);
            if let Some(context) = &view.context {
                render_context(frame, columns[0], context, no_color);
            }
            if let Some(limits) = &view.limits {
                render_limits(frame, columns[1], limits, no_color);
            }
        }
    }
    if view.turn_tokens.is_some() || view.session_tokens.is_some() {
        let columns = Layout::default()
            .direction(if standard {
                Direction::Vertical
            } else {
                Direction::Horizontal
            })
            .constraints(if standard {
                vec![Constraint::Length(6), Constraint::Length(6)]
            } else {
                vec![Constraint::Percentage(50), Constraint::Percentage(50)]
            })
            .split(sections[2]);
        let mut index = 0;
        if let Some(turn) = &view.turn_tokens {
            render_tokens(frame, columns[index], "This turn", turn, no_color);
            index += 1;
        }
        if let Some(session) = &view.session_tokens {
            if index < columns.len() {
                render_tokens(frame, columns[index], "Session", session, no_color);
            }
        }
    }
    if let Some(timing) = &view.timing {
        render_timing(frame, sections[3], timing, no_color);
    }
    if let Some(cost) = &view.cost {
        render_cost(frame, sections[4], cost, no_color);
    }
}

fn render_observability(
    frame: &mut Frame<'_>,
    area: Rect,
    view: &DashboardViewModel,
    metrics: &crate::forecast::ActiveForecast,
    no_color: bool,
) {
    let narrow = area.width < 90;
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(4),
            Constraint::Length(5),
            Constraint::Length(5),
            Constraint::Length(5),
            Constraint::Min(6),
        ])
        .split(area);
    if let Some(activity) = &view.activity {
        render_activity(frame, rows[0], activity, no_color);
    }
    let columns = |row: Rect| {
        Layout::default()
            .direction(if narrow {
                Direction::Vertical
            } else {
                Direction::Horizontal
            })
            .constraints(vec![Constraint::Percentage(50), Constraint::Percentage(50)])
            .split(row)
    };
    let token_lines = vec![
        Line::from(Span::styled(
            "This turn — Exact fields · Derived totals",
            heading_style(no_color),
        )),
        Line::from(format!(
            "Input       {} · cached {}",
            view.turn_tokens
                .as_ref()
                .map(|v| v.input.as_str())
                .unwrap_or("Unavailable"),
            view.turn_tokens
                .as_ref()
                .map(|v| v.cached.as_str())
                .unwrap_or("Unavailable")
        )),
        Line::from(format!(
            "Uncached    {} · output {}",
            view.turn_tokens
                .as_ref()
                .map(|v| v.uncached.as_str())
                .unwrap_or("Unavailable"),
            view.turn_tokens
                .as_ref()
                .map(|v| v.output.as_str())
                .unwrap_or("Unavailable")
        )),
        Line::from(format!(
            "Reasoning   {}",
            view.turn_tokens
                .as_ref()
                .map(|v| v.reasoning.as_str())
                .unwrap_or("Unavailable")
        )),
        Line::from(format!(
            "Total       {}",
            format_with_commas(metrics.current.total)
        )),
    ];
    frame.render_widget(
        Paragraph::new(token_lines).block(Block::default().borders(Borders::ALL)),
        columns(rows[1])[0],
    );
    let rate = |v: Option<f64>| {
        v.map(|x| format!("{x:.1} tok/s"))
            .unwrap_or_else(|| "Unavailable".into())
    };
    let throughput_lines = vec![
        Line::from(Span::styled(
            format!("Live throughput — {:?}", metrics.throughput.quality),
            heading_style(no_color),
        )),
        Line::from(format!(
            "Stable rate      {}",
            rate(metrics.throughput.primary.total)
        )),
        Line::from(format!(
            "Input rate       {}",
            rate(metrics.throughput.primary.input)
        )),
        Line::from(format!(
            "Cached rate      {}",
            rate(metrics.throughput.primary.cached_input)
        )),
        Line::from(format!(
            "Output rate      {}",
            rate(metrics.throughput.primary.output)
        )),
        Line::from(format!(
            "Reasoning rate   {}",
            rate(metrics.throughput.primary.reasoning)
        )),
        Line::from(format!(
            "Instant/short    {} / {}",
            rate(metrics.throughput.instant.total),
            rate(metrics.throughput.short.total)
        )),
        Line::from(format!(
            "Samples/window   {} / {:.1}s · token age {}",
            metrics.throughput.comparable_samples,
            metrics.throughput.window_seconds,
            metrics
                .throughput
                .last_token_update_age_seconds
                .map(format_seconds)
                .unwrap_or_else(|| "Unavailable".into())
        )),
    ];
    frame.render_widget(
        Paragraph::new(throughput_lines).block(Block::default().borders(Borders::ALL)),
        columns(rows[1])[1],
    );
    let completion = &metrics.completion;
    let lifecycle = format!("{:?}", metrics.lifecycle);
    let elapsed_label = if metrics.lifecycle == crate::forecast::ForecastLifecycle::Completed {
        "Final duration"
    } else {
        "Elapsed"
    };
    let completion_title = if metrics.lifecycle == crate::forecast::ForecastLifecycle::Completed {
        "Completion — Completed".to_owned()
    } else {
        format!("Completion forecast — {lifecycle}")
    };
    let completion_lines = vec![
        Line::from(Span::styled(completion_title, heading_style(no_color))),
        Line::from(format!("Status           {lifecycle}")),
        Line::from(format!(
            "{elapsed_label:<16}{}",
            completion
                .elapsed_seconds
                .map(|seconds| format_duration(seconds.saturating_mul(1000)))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Remaining        {}",
            if metrics.lifecycle == crate::forecast::ForecastLifecycle::Completed {
                "—".into()
            } else {
                completion
                    .remaining_seconds
                    .map(|v| format_duration(v * 1000))
                    .unwrap_or_else(|| "Unavailable".into())
            }
        )),
        Line::from(format!(
            "Completion       {}",
            completion
                .completion_at
                .map(|v| v.format("%H:%M:%S").to_string())
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Range            {}",
            completion
                .range
                .as_ref()
                .map(|r| format!(
                    "{}–{}",
                    format_duration(r.lower * 1000),
                    format_duration(r.upper * 1000)
                ))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Confidence       {}",
            completion
                .confidence
                .map(|v| format!("{v:?}"))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Reason           {}",
            completion.reason.as_deref().unwrap_or("—")
        )),
        Line::from(format!(
            "Completed        {}",
            completion
                .completed_seconds_ago
                .map(|v| format!("{}s ago", v))
                .unwrap_or_else(|| "—".into())
        )),
    ];
    frame.render_widget(
        Paragraph::new(completion_lines).block(Block::default().borders(Borders::ALL)),
        columns(rows[2])[0],
    );
    let token_forecast = &metrics.tokens;
    let token_title = if metrics.lifecycle == crate::forecast::ForecastLifecycle::Completed {
        "Turn usage — Completed".to_owned()
    } else {
        format!("Projected turn usage — {:?}", metrics.lifecycle)
    };
    let token_lines = vec![
        Line::from(Span::styled(token_title, heading_style(no_color))),
        Line::from(format!(
            "Remaining        {}",
            if metrics.lifecycle == crate::forecast::ForecastLifecycle::Completed {
                "—".into()
            } else {
                token_forecast
                    .remaining
                    .map(|v| format_with_commas(v.total))
                    .unwrap_or_else(|| "Unavailable".into())
            }
        )),
        Line::from(format!(
            "Final total      {}",
            token_forecast
                .final_estimate
                .map(|v| format_with_commas(v.total))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Range            {}",
            token_forecast
                .range
                .as_ref()
                .map(|r| format!(
                    "{}–{}",
                    format_with_commas(r.lower.total),
                    format_with_commas(r.upper.total)
                ))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Confidence       {}",
            token_forecast
                .confidence
                .map(|v| format!("{v:?}"))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Reason           {}",
            token_forecast.reason.as_deref().unwrap_or("—")
        )),
    ];
    frame.render_widget(
        Paragraph::new(token_lines).block(Block::default().borders(Borders::ALL)),
        columns(rows[2])[1],
    );
    let cost = &metrics.cost;
    let money = |v: Option<u64>| {
        v.map(format_rate_microusd)
            .unwrap_or_else(|| "Unavailable".into())
    };
    let cost_title = if metrics.lifecycle == crate::forecast::ForecastLifecycle::Completed {
        "API-equivalent cost — Completed".to_owned()
    } else {
        format!("Projected API-equivalent cost — {:?}", metrics.lifecycle)
    };
    let cost_lines = vec![
        Line::from(Span::styled(cost_title, heading_style(no_color))),
        Line::from(format!(
            "So far           {} · remaining {}",
            money(cost.so_far_microusd),
            if metrics.lifecycle == crate::forecast::ForecastLifecycle::Completed {
                "—".into()
            } else {
                money(cost.remaining_microusd)
            }
        )),
        Line::from(format!(
            "Burn rate        {} /s · active {} /s",
            cost.wall_clock_rate_microusd
                .map(format_rate_per_second)
                .unwrap_or_else(|| "Unavailable".into()),
            cost.active_model_rate_microusd
                .map(format_rate_per_second)
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Final            {} · coverage {}",
            money(cost.final_microusd),
            cost.coverage_percent
                .map(|v| format!("{v:.1}%"))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Confidence       {}",
            cost.confidence
                .map(|v| format!("{v:?}"))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Reason           {}",
            cost.reason.as_deref().unwrap_or("—")
        )),
    ];
    frame.render_widget(
        Paragraph::new(cost_lines).block(Block::default().borders(Borders::ALL)),
        columns(rows[3])[0],
    );
    render_latency(frame, columns(rows[3])[1], view.latency.as_ref(), no_color);
    let c = &metrics.compaction;
    let mut context_lines = vec![
        Line::from(Span::styled(
            "Context and compaction forecast",
            heading_style(no_color),
        )),
        Line::from(format!(
            "Used              {}",
            c.used
                .map(format_with_commas)
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Capacity          {}",
            c.capacity
                .map(format_with_commas)
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Remaining         {}",
            c.remaining
                .map(format_with_commas)
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Utilization       {}",
            c.utilization_percent
                .map(|v| format!("{v:.1}%"))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Risk              {}",
            c.risk.clone().unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Observed          {} · risk {}",
            c.observed_count,
            c.risk.clone().unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Session total     {}",
            view.session_tokens
                .as_ref()
                .map(|v| v.total.as_str())
                .unwrap_or("Unavailable")
        )),
        Line::from(format!(
            "Next compaction   {}",
            c.estimated_seconds_to_next
                .map(|v| format!("~{}", format_duration(v * 1000)))
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Additional        {} · final {}",
            c.estimated_additional
                .map(|v| v.to_string())
                .unwrap_or_else(|| "Unavailable".into()),
            c.estimated_final_count
                .map(|v| v.to_string())
                .unwrap_or_else(|| "Unavailable".into())
        )),
        Line::from(format!(
            "Quality           Exact current · Estimated future · {}",
            c.confidence
                .map(|v| format!("{v:?}"))
                .unwrap_or_else(|| "Unavailable".into())
        )),
    ];
    if let Some(last) = view.last_turn.as_ref() {
        context_lines.push(Line::from("Last turn — Completed"));
        context_lines.push(Line::from(format!(
            "Final {} · avg {} · peak {}",
            last.tokens
                .map(format_with_commas)
                .unwrap_or_else(|| "Unavailable".into()),
            last.average_rate
                .map(|v| format!("{v:.1} tok/s"))
                .unwrap_or_else(|| "Unavailable".into()),
            last.peak_rate
                .map(|v| format!("{v:.1} tok/s"))
                .unwrap_or_else(|| "Unavailable".into())
        )));
        context_lines.push(Line::from(format!(
            "Duration {} · first output {} · age {}",
            last.duration_ms
                .map(format_millis)
                .unwrap_or_else(|| "Unavailable".into()),
            last.first_output_ms
                .map(format_millis)
                .unwrap_or_else(|| "Unavailable".into()),
            last.completion_age_seconds
                .map(|v| format_seconds(v as f64))
                .unwrap_or_else(|| "Unavailable".into())
        )));
        if let Some(cost) = last.cost.as_deref() {
            context_lines.push(Line::from(format!("Final cost {}", cost)));
        }
    }
    frame.render_widget(
        Paragraph::new(context_lines).block(Block::default().borders(Borders::ALL)),
        rows[4],
    );
}

fn render_latency(
    frame: &mut Frame<'_>,
    area: Rect,
    latency: Option<&LatencySnapshot>,
    no_color: bool,
) {
    let value = |value: Option<u64>| {
        value
            .map(format_millis)
            .unwrap_or_else(|| "Unavailable".into())
    };
    let lines = if let Some(latency) = latency {
        vec![
            Line::from(Span::styled("Latency — Derived", heading_style(no_color))),
            Line::from(format!(
                "Snapshot age     {}",
                value(latency.snapshot_age_ms)
            )),
            Line::from(format!(
                "Poll latency     {}",
                value(latency.poll_latency_ms)
            )),
            Line::from(format!(
                "Ingestion/render {} / {}",
                value(latency.ingestion_latency_ms),
                value(latency.render_latency_ms)
            )),
            Line::from(format!(
                "Event/token gap  {} / {}",
                value(latency.event_gap_ms),
                value(latency.token_update_gap_ms)
            )),
            Line::from(format!(
                "Turn startup    {}",
                value(latency.turn_startup_latency_ms)
            )),
            Line::from(format!(
                "First output     {}",
                value(latency.first_output_latency_ms)
            )),
            Line::from(format!(
                "Completion prop.  {}",
                value(latency.completion_propagation_latency_ms)
            )),
            Line::from(format!(
                "Reason           {}",
                latency.reason.as_deref().unwrap_or("—")
            )),
        ]
    } else {
        vec![
            Line::from(Span::styled("Latency — Derived", heading_style(no_color))),
            Line::from("Unavailable · no verified session snapshot"),
        ]
    };
    frame.render_widget(
        Paragraph::new(lines).block(Block::default().borders(Borders::ALL)),
        area,
    );
}

fn format_rate_microusd(value: u64) -> String {
    format!("${}.{:06}", value / 1_000_000, value % 1_000_000)
}

fn format_millis(value: u64) -> String {
    if value < 1_000 {
        format!("{value} ms")
    } else {
        format_seconds(value as f64 / 1_000.0)
    }
}

fn format_seconds(value: f64) -> String {
    if value < 10.0 {
        format!("{value:.1} s")
    } else {
        format!("{value:.0} s")
    }
}

fn format_rate_per_second(value: f64) -> String {
    if value.is_finite() {
        let dollars = value / 1_000_000.0;
        if dollars < 0.01 {
            format!("${dollars:.5}")
        } else {
            format!("${dollars:.4}")
        }
    } else {
        "Unavailable".into()
    }
}

fn render_activity(frame: &mut Frame<'_>, area: Rect, activity: &ActivityView, no_color: bool) {
    let mut lines = vec![Line::from(Span::styled(
        &activity.title,
        heading_style(no_color),
    ))];
    let mut detail = format!("● {}", activity.category);
    if let Some(elapsed) = &activity.elapsed {
        detail.push_str(&format!(
            "                                      elapsed {elapsed}"
        ));
    }
    lines.push(Line::from(Span::styled(
        detail,
        status_style("LIVE", no_color),
    )));
    if let Some(operation) = &activity.operation {
        lines.push(Line::from(format!("  {operation}")));
    }
    if let Some(summary) = &activity.summary {
        lines.push(Line::from(Span::styled(summary, muted_style(no_color))));
    }
    frame.render_widget(Paragraph::new(lines), area);
}

fn render_context(frame: &mut Frame<'_>, area: Rect, context: &ContextView, no_color: bool) {
    let width = area.width.saturating_sub(18) as usize;
    let bar = context
        .ratio
        .map(|ratio| progress_bar(ratio, width))
        .unwrap_or_else(|| "Unavailable".into());
    let lines = vec![
        Line::from(Span::styled("Context", heading_style(no_color))),
        Line::from(format!("Used       {}", context.used)),
        Line::from(format!("Capacity   {}", context.capacity)),
        Line::from(format!("Remaining  {}", context.remaining)),
        Line::from(format!(
            "Utilization {}",
            context
                .ratio
                .map(|ratio| format!("{:.1}% {}", ratio * 100.0, bar))
                .unwrap_or_else(|| "Unavailable".into())
        )),
    ];
    frame.render_widget(Paragraph::new(lines), area);
}

fn render_limits(frame: &mut Frame<'_>, area: Rect, limits: &LimitsView, no_color: bool) {
    let bar = progress_bar(limits.used, area.width.saturating_sub(14) as usize);
    let mut detail = limits.reset.clone();
    if let Some(credits) = &limits.credits {
        detail.push_str(" · ");
        detail.push_str(credits);
    }
    let lines = vec![
        Line::from(Span::styled("Weekly usage", heading_style(no_color))),
        Line::from(format!(
            "{}% used  {}",
            (limits.used * 100.0).round() as u8,
            bar
        )),
        Line::from(Span::styled(detail, muted_style(no_color))),
    ];
    frame.render_widget(Paragraph::new(lines), area);
}

fn render_tokens(
    frame: &mut Frame<'_>,
    area: Rect,
    title: &str,
    tokens: &TokenView,
    no_color: bool,
) {
    let rows = [
        ("Input", &tokens.input),
        ("Cached", &tokens.cached),
        ("Uncached", &tokens.uncached),
        ("Output", &tokens.output),
        ("Reasoning", &tokens.reasoning),
        ("Total", &tokens.total),
    ];
    let mut lines = vec![Line::from(Span::styled(title, heading_style(no_color)))];
    for (label, value) in rows {
        lines.push(Line::from(format!("{label:<10} {value:>10}")));
    }
    if let Some(cost) = &tokens.cost {
        lines.push(Line::from(format!("Cost{cost:>16}")));
    }
    frame.render_widget(Paragraph::new(lines), area);
}

fn render_timing(frame: &mut Frame<'_>, area: Rect, timing: &TimingView, no_color: bool) {
    let mut lines = vec![Line::from(Span::styled("Timing", heading_style(no_color)))];
    for (label, value) in [
        ("Turn", timing.turn.as_ref()),
        ("Tools", timing.tools.as_ref()),
        ("First response", timing.first_response.as_ref()),
        ("Approval wait", timing.approval.as_ref()),
    ] {
        if let Some(value) = value {
            lines.push(Line::from(format!("{label:<16}{value:>8}")));
        }
    }
    frame.render_widget(Paragraph::new(lines), area);
}

fn render_cost(frame: &mut Frame<'_>, area: Rect, cost: &CostView, no_color: bool) {
    let lines = vec![
        Line::from(Span::styled("API-equivalent cost", heading_style(no_color))),
        Line::from(format!(
            "Latest {} · Known session {}",
            cost.latest, cost.known
        )),
    ];
    frame.render_widget(Paragraph::new(lines), area);
}

fn render_empty(frame: &mut Frame<'_>, area: Rect, no_color: bool) {
    let lines = vec![
        Line::from(Span::styled(
            "No active Codex session detected.",
            heading_style(no_color),
        )),
        Line::from(""),
        Line::from("Start Codex in another terminal:"),
        Line::from(Span::styled(
            "  codex",
            Style::default().add_modifier(Modifier::BOLD),
        )),
        Line::from(""),
        Line::from(Span::styled(
            "CodexScope observes events written after attachment.",
            muted_style(no_color),
        )),
        Line::from(Span::styled(
            "Existing private history is not replayed automatically.",
            muted_style(no_color),
        )),
    ];
    frame.render_widget(Paragraph::new(lines), area);
}

fn render_footer(frame: &mut Frame<'_>, area: Rect, no_color: bool) {
    let text = if area.width < 80 {
        "q quit · e exact/compact · f forecast · c context"
    } else {
        "p pause   e exact/compact   f forecast   $ cost   c context   ? help   q quit"
    };
    frame.render_widget(
        Paragraph::new(Line::from(Span::styled(text, muted_style(no_color)))),
        area,
    );
}

fn progress_bar(value: f64, width: usize) -> String {
    let width = width.clamp(6, 36);
    let filled = ((value.clamp(0.0, 1.0) * width as f64).round() as usize).min(width);
    format!("{}{}", "█".repeat(filled), "░".repeat(width - filled))
}

fn truncate(value: &str, width: usize) -> String {
    value.chars().take(width).collect()
}

fn heading_style(no_color: bool) -> Style {
    if no_color {
        Style::default().add_modifier(Modifier::BOLD)
    } else {
        Style::default()
            .fg(Color::Cyan)
            .add_modifier(Modifier::BOLD)
    }
}

fn muted_style(no_color: bool) -> Style {
    if no_color {
        Style::default()
    } else {
        Style::default().fg(Color::DarkGray)
    }
}

fn status_style(status: &str, no_color: bool) -> Style {
    if no_color {
        return Style::default().add_modifier(Modifier::BOLD);
    }
    let color = match status {
        "LIVE" => Color::Green,
        "IDLE" => Color::Cyan,
        "WAITING" => Color::Yellow,
        "DISCONNECTED" => Color::Red,
        _ => Color::Reset,
    };
    Style::default().fg(color).add_modifier(Modifier::BOLD)
}

fn print_buffer(backend: &TestBackend) {
    let area = backend.buffer().area;
    for y in area.y..area.bottom() {
        let mut line = String::new();
        for x in area.x..area.right() {
            line.push_str(
                backend
                    .buffer()
                    .cell((x, y))
                    .map(|cell| cell.symbol())
                    .unwrap_or(" "),
            );
        }
        println!("{}", line.trim_end());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    fn text(state: PreviewState, width: u16, height: u16, no_color: bool) -> String {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        let view = sample_view(state);
        terminal
            .draw(|frame| render(frame, &view, no_color))
            .unwrap();
        let backend = terminal.backend();
        let area = backend.buffer().area;
        (area.y..area.bottom())
            .map(|y| {
                (area.x..area.right())
                    .map(|x| backend.buffer().cell((x, y)).unwrap().symbol())
                    .collect::<String>()
                    .trim_end()
                    .to_owned()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn wide_active_screen_has_hierarchy_and_two_columns() {
        let output = text(PreviewState::Active, 120, 32, false);
        assert!(output.contains("CodexScope"));
        assert!(output.contains("Working"));
        assert!(output.contains("Context"));
        assert!(output.contains("Weekly usage"));
        assert!(output.contains("This turn"));
        assert!(output.contains("Session"));
        assert!(output.contains("Timing"));
    }

    #[test]
    fn standard_and_narrow_layouts_remain_readable() {
        let standard = text(PreviewState::Active, 100, 32, false);
        let narrow = text(PreviewState::Active, 68, 28, false);
        assert!(standard.contains("This turn"));
        assert!(narrow.contains("CodexScope"));
        assert!(!narrow.contains("Terminal too small"));
    }

    #[test]
    fn empty_idle_and_unavailable_states_hide_empty_metric_sections() {
        let empty = text(PreviewState::Empty, 100, 32, false);
        let idle = text(PreviewState::Idle, 100, 32, false);
        let unavailable = text(PreviewState::Unavailable, 100, 32, false);
        assert!(empty.contains("No active Codex session detected."));
        assert!(idle.contains("Idle"));
        assert!(unavailable.contains("No active work"));
        assert!(!unavailable.contains("Input"));
        assert!(!unavailable.contains("Timing"));
    }

    #[test]
    fn too_small_screen_is_safe() {
        let output = text(PreviewState::Active, 49, 14, false);
        assert!(output.contains("Terminal too small"));
        assert!(output.contains("50 × 15"));
    }

    #[test]
    fn no_color_and_privacy_text_are_safe() {
        let output = text(PreviewState::Active, 120, 32, true);
        assert!(output.contains("Running tool"));
        assert!(!output.contains("C:\\"));
        assert!(!output.contains("--force"));
        assert!(!output.contains("prompt"));
    }

    #[test]
    fn long_values_and_large_numbers_are_bounded() {
        let mut view = sample_view(PreviewState::Active);
        view.header.model = Some("a-very-long-model-name-that-must-be-truncated".into());
        view.header.project = "a-very-long-sanitized-project-name".into();
        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        terminal.draw(|frame| render(frame, &view, false)).unwrap();
        assert!(terminal.backend().buffer().area.width == 80);
    }

    #[test]
    fn capture_health_requires_post_attachment_telemetry() {
        let mut capture = CaptureSessionState {
            attached: true,
            post_attachment_events: 0,
            normalized_events_after_attachment: 0,
            last_post_attachment_event_at: None,
            disconnected_at: None,
            attachment_error: None,
            ..Default::default()
        };
        assert_eq!(capture.health(), "ATTACHED");
        capture.post_attachment_events = 1;
        capture.normalized_events_after_attachment = 1;
        capture.last_post_attachment_event_at = Some(Utc::now());
        assert_eq!(capture.health(), "CAPTURING");
        capture.last_post_attachment_event_at = Some(Utc::now() - chrono::Duration::seconds(31));
        assert_eq!(capture.health(), "IDLE");
        capture.disconnected_at = Some(Utc::now());
        assert_eq!(capture.health(), "OFFLINE");
    }

    #[test]
    fn live_helpers_keep_numbers_compact_and_paths_sanitized() {
        assert_eq!(metric_number(Some(42_800), false), "42.8K");
        assert_eq!(metric_number(Some(42_800), true), "42,800");
        assert_eq!(safe_project(r"C:\private\SyndridCLI"), "SyndridCLI");
        assert!(!safe_project(r"C:\private\SyndridCLI").contains("private"));
    }

    #[test]
    fn active_view_model_contains_observability_before_rendering() {
        let summary = codexscope_core::SessionSummary {
            session_id: "active-test".into(),
            last_modified: Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: Some("test".into()),
                path: None,
            },
            active: true,
        };
        let mut snapshot = SessionSnapshot::new(
            &summary,
            codexscope_core::Capabilities {
                rollout_jsonl: true,
                app_server: true,
                rate_limits: true,
            },
        );
        snapshot.status = SessionStatus::Generating;
        let mut tracker = crate::forecast::ThroughputTracker::default();
        let start = Instant::now();
        tracker.observe(&snapshot, start);
        tracker.observe(&snapshot, start + Duration::from_secs(1));
        let view = live_view(
            &snapshot,
            None,
            "CAPTURING",
            true,
            None,
            &tracker,
            &[],
            &LatencySnapshot::default(),
            &crate::forecast::resolve_lifecycle(&snapshot, false, None),
        );
        assert!(view.observability.is_some());
        let mut terminal = Terminal::new(TestBackend::new(120, 40)).unwrap();
        terminal.draw(|frame| render(frame, &view, true)).unwrap();
        let output = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect::<String>();
        assert!(output.contains("Live throughput"));
        assert!(output.contains("Completion forecast"));
        assert!(output.contains("Projected API-equivalent cost"));
        assert!(output.contains("Context and compaction"));
    }

    #[test]
    fn header_activity_and_forecast_share_idle_lifecycle() {
        let summary = codexscope_core::SessionSummary {
            session_id: "stale-lifecycle".into(),
            last_modified: Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: Some("test".into()),
                path: None,
            },
            active: true,
        };
        let mut snapshot = SessionSnapshot::new(
            &summary,
            codexscope_core::Capabilities {
                rollout_jsonl: true,
                app_server: true,
                rate_limits: true,
            },
        );
        snapshot.status = SessionStatus::Idle;
        snapshot.timing.current_turn = Some(codexscope_core::TurnTiming {
            turn_id: Some("old-turn".into()),
            total: codexscope_core::TimingMetric {
                started_at: Some(Utc::now() - chrono::Duration::minutes(5)),
                ..Default::default()
            },
            ..Default::default()
        });
        let tracker = crate::forecast::ThroughputTracker::default();
        let resolved = crate::forecast::resolve_lifecycle(&snapshot, false, None);
        let view = live_view(
            &snapshot,
            None,
            "CAPTURING",
            true,
            None,
            &tracker,
            &[],
            &LatencySnapshot::default(),
            &resolved,
        );
        assert_eq!(resolved.lifecycle, crate::forecast::ForecastLifecycle::Idle);
        assert_eq!(view.header.status, "IDLE");
        assert_eq!(view.header.capture, "CAPTURE: IDLE");
        let activity = view.activity.as_ref().unwrap();
        assert_eq!(activity.title, "Idle");
        assert_eq!(activity.category, "Waiting for the next turn");
        let forecast = view.observability.as_ref().unwrap();
        assert_eq!(forecast.lifecycle, crate::forecast::ForecastLifecycle::Idle);
        assert!(forecast.completion.elapsed_seconds.is_none());
        assert!(forecast.tokens.final_estimate.is_none());
    }

    #[test]
    fn synthetic_states_are_all_renderable_without_private_text() {
        for state in [
            PreviewState::Empty,
            PreviewState::Idle,
            PreviewState::Active,
            PreviewState::Unavailable,
        ] {
            let output = text(state, 80, 24, true);
            assert!(!output.contains("prompt"));
            assert!(!output.contains("C:\\"));
        }
    }

    fn session_line(id: &str) -> String {
        format!(
            r#"{{"record_type":"session_snapshot","session":null,"capture":{{"attached":true,"post_attachment_events":1,"normalized_events_after_attachment":1,"last_post_attachment_event_at":null,"disconnected_at":null,"attachment_error":null}},"account":null,"id":"{id}"}}"#
        )
    }

    #[test]
    fn bridge_buffers_partial_lines_and_recovers_after_malformed_json() {
        let mut parser = BridgeParser::default();
        let mut counters = BridgeCounters::default();
        assert!(
            parser
                .feed(session_line("one").as_bytes(), &mut counters)
                .is_empty()
        );
        let mut output = parser.feed(b"\nnot-json\n", &mut counters);
        output.extend(parser.feed(session_line("two").as_bytes(), &mut counters));
        output.extend(parser.feed(b"\n", &mut counters));
        assert_eq!(output.len(), 2);
        assert_eq!(counters.json_parse_failures, 1);
        assert_eq!(counters.session_snapshots_received, 2);
        parser.finish(&mut counters);
    }

    #[test]
    fn bridge_consumes_session_and_limit_records_independently() {
        let mut parser = BridgeParser::default();
        let mut counters = BridgeCounters::default();
        let input = b"{\"record_type\":\"account_rate_limits\",\"session\":null,\"capture\":null,\"account\":null}\n";
        let values = parser.feed(input, &mut counters);
        assert_eq!(values.len(), 1);
        assert_eq!(counters.limit_snapshots_received, 1);
        assert_eq!(counters.session_snapshots_received, 0);
    }

    #[test]
    fn bridge_preserves_pricing_record_without_rate_limit_record() {
        let mut parser = BridgeParser::default();
        let mut counters = BridgeCounters::default();
        let input = br#"{"record_type":"openrouter_pricing","openrouter_pricing":{"registry":null,"fetched_at":null,"stale":true,"error":"unavailable"}}
"#;
        let values = parser.feed(input, &mut counters);
        assert_eq!(values.len(), 1);
        assert_eq!(values[0].record_type, "openrouter_pricing");
        assert!(values[0].openrouter_pricing.is_some());
    }

    #[test]
    fn live_process_view_contains_openrouter_lifetime_estimate() {
        let fetched_at = chrono::Utc::now();
        let pricing = crate::openrouter::OpenRouterModelPricing {
            model_id: "openai/gpt-5.6-luna".into(),
            canonical_slug: Some("openai/gpt-5.6-luna-20260709".into()),
            prompt: Some(174_556),
            completion: Some(174_556),
            internal_reasoning: Some(174_556),
            input_cache_read: Some(174_556),
            input_cache_write: Some(174_556),
            request: Some(174_556),
        };
        let registry = crate::openrouter::OpenRouterPricingRegistry {
            schema_version: 1,
            fetched_at,
            mappings: std::collections::BTreeMap::from([(
                "gpt-5.6-luna".into(),
                crate::openrouter::OpenRouterModelMapping {
                    codex_model_id: "gpt-5.6-luna".into(),
                    openrouter_model_id: Some("openai/gpt-5.6-luna".into()),
                    canonical_slug: pricing.canonical_slug.clone(),
                    pricing: Some(pricing),
                    fetched_at,
                    status: crate::openrouter::MappingStatus::Mapped,
                },
            )]),
        };
        let mut pre_session = crate::pre_session::empty(true);
        pre_session.account_usage = Some(codexscope_core::AccountUsageSnapshot::reported(
            Some(1_530_577_972),
            None,
            None,
            None,
            None,
            None,
            fetched_at,
        ));
        pre_session.cost_detail.buckets_by_model.insert(
            "gpt-5.6-luna".into(),
            codexscope_core::value::TokenBuckets {
                input_tokens: 627_536_969,
                ..Default::default()
            },
        );
        let state = ProcessStateFields {
            process_detection_state: Some("CODEX_DETECTED".into()),
            codex_processes_detected: 1,
            ..Default::default()
        };
        let view = process_live_view(
            &state,
            &pre_session,
            None,
            pre_session.account_usage.as_ref(),
            Some(&crate::openrouter::PricingSnapshot {
                registry: Some(registry),
                fetched_at: Some(fetched_at),
                stale: false,
                error: None,
            }),
        );
        let estimate = view
            .pre_session
            .as_ref()
            .and_then(|view| view.openrouter_estimate.as_ref())
            .expect("estimate must reach the dashboard view model");
        assert_eq!(estimate.priced_subset_microusd, Some(109_540_343));
        assert_eq!(
            estimate.coverage_percent.unwrap_or_default(),
            41.0000000313607
        );
        assert_eq!(estimate.estimated_lifetime_microusd, Some(267_171_568));
        assert_eq!(
            estimate.confidence,
            Some(crate::openrouter::EstimateConfidence::Low)
        );
        let debug = view
            .pre_session
            .as_ref()
            .and_then(|view| view.openrouter_estimate_debug.as_ref())
            .expect("sanitized estimate debug field must be present");
        assert!(debug.registry_loaded);
        assert_eq!(debug.mapped_models, vec!["gpt-5.6-luna"]);
        assert_eq!(debug.priced_subset_tokens, 627_536_969);
        assert_eq!(debug.codex_lifetime_tokens, Some(1_530_577_972));
        assert_eq!(debug.estimated_lifetime_value_microusd, Some(267_171_568));
        let mut terminal = Terminal::new(TestBackend::new(180, 80)).unwrap();
        terminal.draw(|frame| render(frame, &view, true)).unwrap();
        let rendered = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect::<String>();
        assert!(rendered.contains("OpenRouter-priced subset"));
        assert!(rendered.contains("Estimated OpenRouter lifetime value"));
        assert!(rendered.contains("OpenRouter pricing coverage"));
        assert!(rendered.contains("Confidence"));
        assert!(rendered.contains("Pricing source"));
        assert!(rendered.contains("Pricing updated"));
        assert!(rendered.contains("Method"));
    }

    #[test]
    fn process_state_is_independent_and_drives_process_only_view() {
        let mut parser = BridgeParser::default();
        let mut counters = BridgeCounters::default();
        let line = br#"{"record_type":"process_state","process_detection_state":"CODEX_DETECTED","codex_processes_detected":1,"unmatched_codex_processes":1,"associated_codex_processes":0,"ambiguous_process_associations":0,"process_polling_active":true,"process_scan_failures":0,"last_sanitized_process_error":null}"#;
        let values = parser.feed(line, &mut counters);
        assert!(values.is_empty());
        let values = parser.feed(b"\n", &mut counters);
        assert_eq!(values.len(), 1);
        assert_eq!(counters.process_state_records_received, 1);
        assert!(values[0].process.valid());
        let view = process_live_view(
            &values[0].process,
            &crate::pre_session::empty(false),
            None,
            None,
            None,
        );
        let mut terminal = Terminal::new(TestBackend::new(80, 24)).unwrap();
        terminal.draw(|frame| render(frame, &view, true)).unwrap();
        let text = terminal
            .backend()
            .buffer()
            .content()
            .iter()
            .map(|cell| cell.symbol())
            .collect::<String>();
        assert!(text.contains("CodexScope"));
        assert!(text.contains("CODEX DETECTED"));
        assert!(text.contains("Capture readiness"));
        assert!(text.contains("Today"));
        assert!(text.contains("Runtime metrics"));
        assert!(text.contains("No activity recorded this run"));
        assert!(!text.contains("Historical metrics"));
        assert!(!text.contains("History Empty"));
        assert!(text.contains("WAITING FOR FIRST TASK"));
        assert!(text.contains("first task"));
        assert!(text.contains("Session initialized"));
        assert!(text.contains("Telemetry not started"));
        assert!(text.contains("Metrics empty"));
        assert!(!text.contains("CAPTURE: CODEX DETECTED"));
        assert!(!text.contains("Tokens"));
        assert!(!text.contains("Working"));
    }

    #[test]
    fn duplicate_process_state_is_suppressed_without_clearing_on_limits_or_malformed_json() {
        let mut parser = BridgeParser::default();
        let mut counters = BridgeCounters::default();
        let line = br#"{"record_type":"process_state","process_detection_state":"CODEX_DETECTED","codex_processes_detected":1,"unmatched_codex_processes":1,"process_polling_active":true}"#;
        let mut values = parser.feed(line, &mut counters);
        values.extend(parser.feed(b"\nnot-json\n", &mut counters));
        values.extend(parser.feed(line, &mut counters));
        values.extend(parser.feed(b"\n", &mut counters));
        assert_eq!(counters.process_state_records_received, 2);
        assert_eq!(counters.json_parse_failures, 1);
        let mut retained = None;
        for value in values {
            if value.record_type == "process_state" {
                if retained.as_ref() == Some(&value.process) {
                    counters.process_state_duplicates_suppressed = counters
                        .process_state_duplicates_suppressed
                        .saturating_add(1);
                } else {
                    retained = Some(value.process);
                    counters.process_state_updates_applied =
                        counters.process_state_updates_applied.saturating_add(1);
                }
            }
        }
        assert_eq!(counters.process_state_updates_applied, 1);
        assert_eq!(counters.process_state_duplicates_suppressed, 1);
        assert!(retained.is_some());
    }

    #[test]
    fn runtime_status_publication_is_rate_limited() {
        let path = std::env::temp_dir().join(format!(
            "codexscope-runtime-status-test-{}.json",
            std::process::id()
        ));
        let counters = Arc::new(Mutex::new(BridgeCounters::default()));
        let mut publication = RuntimeStatusPublication::default();
        let start = crate::process_inspector::current_process_started_at(std::process::id())
            .unwrap_or_else(std::time::SystemTime::now);
        let monitor_start = Utc::now();
        write_runtime_status(
            &path,
            monitor_start,
            start,
            None,
            None,
            None,
            None,
            None,
            &counters,
            &mut publication,
        )
        .unwrap();
        write_runtime_status(
            &path,
            monitor_start,
            start,
            None,
            None,
            None,
            None,
            None,
            &counters,
            &mut publication,
        )
        .unwrap();
        let counters = counters.lock().unwrap();
        assert_eq!(counters.runtime_status_writes, 1);
        assert_eq!(counters.runtime_status_rate_limited_writes_suppressed, 1);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn runtime_status_contains_process_only_capture_state() {
        let path = std::env::temp_dir().join(format!(
            "codexscope-runtime-process-state-{}.json",
            std::process::id()
        ));
        let counters = Arc::new(Mutex::new(BridgeCounters::default()));
        let mut publication = RuntimeStatusPublication::default();
        let state = ProcessStateFields {
            process_detection_state: Some("CODEX_DETECTED".into()),
            codex_processes_detected: 1,
            unmatched_codex_processes: 1,
            process_polling_active: true,
            ..Default::default()
        };
        let start = crate::process_inspector::current_process_started_at(std::process::id())
            .unwrap_or_else(std::time::SystemTime::now);
        write_runtime_status(
            &path,
            Utc::now(),
            start,
            None,
            None,
            None,
            Some(&state),
            None,
            &counters,
            &mut publication,
        )
        .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(value["capture_health"], "codex_detected");
        assert_eq!(value["process_detection_state"], "CODEX_DETECTED");
        assert_eq!(value["codex_processes_detected"], 1);
        assert_eq!(value["rollout_attached"], false);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn bridge_channel_is_bounded_and_stderr_is_sanitized() {
        let (tx, rx) = mpsc::sync_channel(1);
        tx.send("old").unwrap();
        assert!(tx.try_send("new").is_err());
        assert_eq!(rx.recv().unwrap(), "old");
        assert_eq!(sanitize_stderr("secret\r\n"), Some("secret".into()));
        assert!(sanitize_stderr(&"x".repeat(5000)).unwrap().len() <= 4096);
    }

    #[test]
    fn fake_child_process_streams_records_and_reaps() {
        let name = if cfg!(windows) {
            "fake_bridge_child.exe"
        } else {
            "fake_bridge_child"
        };
        let path = std::env::current_exe()
            .unwrap()
            .parent()
            .unwrap()
            .join(name);
        if !path.exists() {
            return;
        }
        for mode in ["normal", "multi", "partial", "malformed", "stderr", "eof"] {
            let output = std::process::Command::new(&path)
                .arg(mode)
                .output()
                .unwrap();
            let mut parser = BridgeParser::default();
            let mut counters = BridgeCounters::default();
            let values = parser.feed(&output.stdout, &mut counters);
            parser.finish(&mut counters);
            assert!(output.status.success() || mode == "eof");
            if mode == "malformed" {
                assert_eq!(counters.json_parse_failures, 1);
                assert_eq!(values.len(), 1);
            } else if mode == "multi" {
                assert_eq!(values.len(), 2);
            } else if mode != "eof" {
                assert_eq!(values.len(), 1);
            }
            assert!(!output.stderr.windows(7).any(|w| w == b"prompt\n"));
        }
    }

    #[test]
    fn production_bridge_readers_consume_fake_child_and_reap_it() {
        let name = if cfg!(windows) {
            "fake_bridge_child.exe"
        } else {
            "fake_bridge_child"
        };
        let path = std::env::current_exe()
            .unwrap()
            .parent()
            .unwrap()
            .join(name);
        if !path.exists() {
            return;
        }
        let mut child = Command::new(&path)
            .arg("multi")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let stderr = child.stderr.take().unwrap();
        let counters = Arc::new(Mutex::new(BridgeCounters::default()));
        let (tx, rx) = mpsc::sync_channel(8);
        let handles = spawn_bridge_readers(stdout, Some(stderr), tx, Arc::clone(&counters));
        let first = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let second = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(first.record_type, "session_snapshot");
        assert_eq!(second.record_type, "session_snapshot");
        assert!(child.wait().unwrap().success());
        for handle in handles {
            handle.join().unwrap();
        }
        let counters = counters.lock().unwrap();
        assert_eq!(counters.session_snapshots_received, 2);
        assert_eq!(counters.json_parse_failures, 0);
        assert_eq!(counters.child_forced_kills, 0);
    }

    #[test]
    fn latency_tracker_derives_first_output_and_completion_propagation() {
        let summary = codexscope_core::SessionSummary {
            session_id: "latency-session".into(),
            last_modified: Utc::now(),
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
        let started = Utc::now() - chrono::Duration::milliseconds(2_800);
        session.status = SessionStatus::Generating;
        session.timing.current_turn = Some(codexscope_core::TurnTiming {
            turn_id: Some("latency-turn".into()),
            total: codexscope_core::TimingMetric {
                started_at: Some(started),
                ..Default::default()
            },
            ..Default::default()
        });
        let mut tracker = LatencyTracker::default();
        let base = Instant::now();
        let source = Utc::now();
        tracker.observe(&session, Some(source), base);
        session.latest_turn_tokens.output.value = Some(1);
        tracker.observe(
            &session,
            Some(source + chrono::Duration::milliseconds(2_800)),
            base + Duration::from_millis(2_800),
        );
        let view = tracker.snapshot(base + Duration::from_millis(2_800), Utc::now());
        assert!(view.turn_startup_latency_ms.unwrap() >= 2_000);
        assert!(view.first_output_latency_ms.unwrap() >= 2_000);

        let mut completed = codexscope_core::TurnTiming::default();
        completed.total.completed_at = Some(source + chrono::Duration::milliseconds(2_850));
        session.timing.current_turn = None;
        session.timing.latest_completed_turn = Some(completed);
        tracker.observe(
            &session,
            Some(source + chrono::Duration::milliseconds(2_900)),
            base + Duration::from_millis(2_900),
        );
        let view = tracker.snapshot(base + Duration::from_millis(2_900), Utc::now());
        assert_eq!(view.completion_propagation_latency_ms, Some(50));
    }

    #[test]
    fn token_source_audit_is_sanitized_and_marks_sampling_vs_deduplication() {
        let summary = codexscope_core::SessionSummary {
            session_id: "audit-session".into(),
            last_modified: Utc::now(),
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
        session.timing.current_turn = Some(codexscope_core::TurnTiming {
            turn_id: Some("audit-turn".into()),
            ..Default::default()
        });
        session.latest_turn_tokens.input.value = Some(12);
        session.latest_turn_tokens.cached_input.value = Some(9);
        session.latest_turn_tokens.output.value = Some(3);
        session.latest_turn_tokens.semantics = codexscope_core::TokenSemantics::TurnLocal;
        let sampled = token_source_audit(&session, Some(Utc::now()), true);
        let duplicate = token_source_audit(&session, sampled.source_timestamp, false);
        assert!(sampled.sampled);
        assert!(!sampled.deduplicated);
        assert!(!duplicate.sampled);
        assert!(duplicate.deduplicated);
        assert_eq!(sampled.turn_key.as_deref(), Some("audit-turn"));
        assert_eq!(sampled.input, Some(12));
        assert_eq!(sampled.cached_input, Some(9));
        assert_eq!(sampled.semantics, "TurnLocal");
        let text = serde_json::to_string(&sampled).unwrap();
        assert!(!text.contains("prompt"));
        assert!(!text.contains("payload"));
    }
}
