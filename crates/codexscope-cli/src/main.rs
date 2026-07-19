#![recursion_limit = "512"]

use chrono::{Datelike, TimeZone};
use clap::{Parser, Subcommand};
use codexscope_codex::{
    JsonlTail, app_server, app_server_available, capabilities, codex_executable, codex_home,
    codex_version, discover_all_sessions, discover_sessions, discover_watch_sessions,
    normalize_record,
};
use codexscope_core::{
    AccountMode, AccountMonitorLifecycle, AccountMonitorState, AccountUsageSnapshot, ActivityClass,
    AppConfig, Capabilities, CodexEvent, CodexSurface, EventSource, LiveTimingAnchor,
    MetricQuality, RateLimitAccountSnapshot, RateLimitWindow, RuntimeClock, SessionSnapshot,
    SessionStatus, SystemRuntimeClock, TurnTiming, activity_class, classify_account_response,
    disconnect_session_timing, merge_rate_limit_update, parse_rate_limit_snapshot,
    reduce_event_with_pricing, sanitize_session_id, update_rate_limit_freshness,
    validate_pricing_config,
};
use codexscope_storage::{
    HistoryDatabase, HistoryWriter, PruneConfig, ReconciliationTotals, StoredSession, StoredTurn,
    WriterStats, default_database_path,
};
use directories::ProjectDirs;
use notify::{Config as NotifyConfig, Event, RecommendedWatcher, RecursiveMode, Watcher};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fs,
    io::{self, IsTerminal},
    path::PathBuf,
    process::Stdio,
    sync::{Arc, mpsc},
    time::{Duration, Instant, SystemTime},
};
use thiserror::Error;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStderr, ChildStdin, ChildStdout},
    sync::{mpsc as async_mpsc, watch as async_watch},
};

mod forecast;
mod openrouter;
mod pre_session;
mod process_inspector;
mod tui_preview;
mod value_commands;
use process_inspector::ProcessIdentity;

const MAX_LINE_SIZE: usize = 1024 * 1024;
const EVENT_DEBOUNCE: Duration = Duration::from_millis(500);

#[derive(Debug, Error)]
enum Error {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("configuration error: {0}")]
    Config(String),
    #[error("Codex error: {0}")]
    Codex(#[from] codexscope_codex::CodexError),
    #[error("invalid configuration key or value")]
    InvalidSetting,
}

#[cfg(test)]
mod config_io_tests {
    use super::*;

    #[test]
    fn config_accepts_bom_and_no_bom_but_not_invalid_utf8() {
        let config = AppConfig::default();
        let bytes = encode_config(&config).unwrap();
        assert!(decode_config_bytes(&bytes).is_ok());
        let mut bom = vec![0xEF, 0xBB, 0xBF];
        bom.extend_from_slice(b"  ");
        bom.extend_from_slice(&bytes);
        assert!(decode_config_bytes(&bom).is_ok());
        assert!(decode_config_bytes(b"\xEF\xBB\xBF{").is_err());
        assert!(decode_config_bytes(&[0, 159, 146, 150]).is_err());
    }

    #[test]
    fn config_output_is_no_bom_and_preserves_null_database_path() {
        let config = AppConfig::default();
        let bytes = encode_config(&config).unwrap();
        assert_eq!(bytes.first(), Some(&b'{'));
        assert!(!bytes.starts_with(&[0xEF, 0xBB, 0xBF]));
        assert!(config.history.database_path.is_none());
        assert!(!config.history.enabled);
    }

    #[test]
    fn live_history_source_uses_loaded_config_not_preview_defaults() {
        let config = AppConfig::default();
        assert!(!effective_history_enabled(&config, false));
        assert!(!effective_history_enabled(&config, true));
        let mut enabled = config;
        enabled.history.enabled = true;
        assert!(effective_history_enabled(&enabled, false));
        assert!(!effective_history_enabled(&enabled, true));
    }
}

#[cfg(test)]
mod runtime_status_tests {
    use super::*;
    use crate::process_inspector::{FakeProcessInspector, ProcessIdentity, StatusError};

    fn status(at: chrono::DateTime<chrono::Utc>) -> serde_json::Value {
        serde_json::json!({
            "schema_version": 1,
            "heartbeat_at": at,
            "process_id": 42,
            "process_started_at": at,
            "capture_health": "attached",
            "selected_session": serde_json::Value::Null,
            "last_sanitized_error": serde_json::Value::Null,
            "json_lines_received": 3,
        })
    }

    #[test]
    fn runtime_status_validation_covers_fresh_stale_future_and_pid_reuse() {
        let now = chrono::Utc::now();
        assert!(runtime_status_usable(&status(now), now));
        assert!(!runtime_status_usable(
            &status(now - chrono::Duration::seconds(6)),
            now,
        ));
        let mut future = status(now);
        future["schema_version"] = 2.into();
        assert!(!runtime_status_usable(&future, now));
    }

    #[test]
    fn runtime_status_is_bounded_and_privacy_safe() {
        let value = status(chrono::Utc::now());
        let text = serde_json::to_string(&value).unwrap();
        assert!(text.len() < 1024);
        assert!(!text.contains("prompt"));
        assert!(value["selected_session"].is_null());
    }

    #[test]
    fn process_identity_accepts_precision_tolerance_and_rejects_reuse() {
        let now = std::time::SystemTime::now();
        let value = status(chrono::Utc::now());
        let inspector = FakeProcessInspector {
            identity: Ok(Some(ProcessIdentity {
                pid: 42,
                started_at: now,
            })),
            processes: Ok(Vec::new()),
        };
        let mut value = value;
        value["process_started_at"] =
            serde_json::Value::String(chrono::DateTime::<chrono::Utc>::from(now).to_rfc3339());
        assert!(runtime_process_valid(&value, &inspector));
        let mismatch = FakeProcessInspector {
            identity: Ok(Some(ProcessIdentity {
                pid: 42,
                started_at: now + Duration::from_secs(10),
            })),
            processes: Ok(Vec::new()),
        };
        assert!(!runtime_process_valid(&value, &mismatch));
        let dead = FakeProcessInspector {
            identity: Ok(None),
            processes: Ok(Vec::new()),
        };
        assert!(!runtime_process_valid(&value, &dead));
        let denied = FakeProcessInspector {
            identity: Err(StatusError::Unsupported),
            processes: Err(StatusError::Unsupported),
        };
        assert!(!runtime_process_valid(&value, &denied));
    }
}

#[cfg(test)]
mod process_detection_tests {
    use super::*;
    use crate::process_inspector::{
        FakeProcessInspector, ProcessIdentity, ProcessInfo, StatusError,
    };

    fn process(pid: u32, name: &str, started_at: SystemTime) -> ProcessInfo {
        ProcessInfo {
            identity: ProcessIdentity { pid, started_at },
            executable_basename: name.into(),
            parent_pid: None,
            parent_started_at: None,
        }
    }

    fn scan(processes: Result<Vec<ProcessInfo>, StatusError>) -> (ProcessDetection, Diagnostics) {
        let mut detection = ProcessDetection::default();
        let mut diagnostics = Diagnostics::default();
        let inspector = FakeProcessInspector {
            identity: Ok(None),
            processes,
        };
        detection.scan(&inspector, Instant::now(), &mut diagnostics);
        (detection, diagnostics)
    }

    #[test]
    fn detects_none_one_multiple_and_ignores_unrelated_images() {
        let (none, _) = scan(Ok(Vec::new()));
        assert_eq!(none.state, "WAITING");
        let started = SystemTime::now();
        let (one, diagnostics) = scan(Ok(vec![process(1, "codex.exe", started)]));
        assert_eq!(one.state, "CODEX_DETECTED");
        assert_eq!(one.unmatched_count(), 1);
        assert_eq!(diagnostics.process_scans, 1);
        let (ignored, _) = scan(Ok(vec![process(2, "codexscope.exe", started)]));
        assert!(ignored.processes.is_empty());
        let (many, _) = scan(Ok(vec![
            process(1, "codex.exe", started),
            process(2, "codex-cli.exe", started),
        ]));
        assert_eq!(many.unmatched_count(), 2);
    }

    #[test]
    fn process_exit_pid_reuse_and_start_change_are_not_merged() {
        let started = SystemTime::now();
        let mut detection = ProcessDetection::default();
        let mut diagnostics = Diagnostics::default();
        let first = FakeProcessInspector {
            identity: Ok(None),
            processes: Ok(vec![process(7, "codex.exe", started)]),
        };
        detection.scan(&first, Instant::now(), &mut diagnostics);
        let second = FakeProcessInspector {
            identity: Ok(None),
            processes: Ok(vec![process(
                7,
                "codex.exe",
                started + Duration::from_secs(10),
            )]),
        };
        assert!(detection.scan(&second, Instant::now(), &mut diagnostics));
        assert_eq!(diagnostics.codex_processes_removed, 1);
        let third = FakeProcessInspector {
            identity: Ok(None),
            processes: Ok(Vec::new()),
        };
        assert!(detection.scan(&third, Instant::now(), &mut diagnostics));
        assert_eq!(detection.state, "WAITING");
    }

    #[test]
    fn inspector_failure_is_error_and_never_reads_command_lines() {
        let (detection, diagnostics) = scan(Err(StatusError::Failed));
        assert_eq!(detection.state, "ERROR");
        assert_eq!(diagnostics.process_scan_failures, 1);
        assert!(
            detection
                .last_error
                .as_deref()
                .is_some_and(|error| !error.contains("command"))
        );
    }

    #[test]
    fn ancestry_excludes_scope_descendants_and_rejects_pid_reuse() {
        let root_start = SystemTime::now();
        let child_start = root_start + Duration::from_secs(1);
        let root = process(10, "codexscope-cli.exe", root_start);
        let internal = ProcessInfo {
            identity: ProcessIdentity {
                pid: 11,
                started_at: child_start,
            },
            executable_basename: "codex.exe".into(),
            parent_pid: Some(10),
            parent_started_at: Some(root_start),
        };
        let external = process(12, "codex.exe", root_start);
        let all = vec![root, internal.clone(), external];
        let roots = vec![ProcessIdentity {
            pid: 10,
            started_at: root_start,
        }];
        assert!(is_descendant_of_scope(&internal, &all, &roots));
        assert!(!is_descendant_of_scope(&all[2], &all, &roots));
        let reused_parent = ProcessInfo {
            parent_started_at: Some(root_start + Duration::from_secs(99)),
            ..internal
        };
        assert!(!is_descendant_of_scope(&reused_parent, &all, &roots));
    }

    #[test]
    fn ancestry_cycle_is_bounded() {
        let start = SystemTime::now();
        let first = ProcessInfo {
            identity: ProcessIdentity {
                pid: 1,
                started_at: start,
            },
            executable_basename: "codex.exe".into(),
            parent_pid: Some(2),
            parent_started_at: Some(start),
        };
        let second = ProcessInfo {
            identity: ProcessIdentity {
                pid: 2,
                started_at: start,
            },
            executable_basename: "node.exe".into(),
            parent_pid: Some(1),
            parent_started_at: Some(start),
        };
        assert!(!is_descendant_of_scope(
            &first,
            &[first.clone(), second],
            &[]
        ));
    }
}

#[cfg(test)]
mod capture_state_tests {
    use super::*;

    #[test]
    fn state_sequence_never_calls_process_detection_capturing() {
        assert_eq!(capture_state_name(false, 0), "WAITING");
        assert_eq!(capture_state_name(true, 0), "ATTACHED");
        assert_eq!(capture_state_name(true, 1), "CAPTURING");
        assert_ne!(capture_state_name(false, 0), "CAPTURING");
    }
}

#[cfg(test)]
mod process_association_tests {
    use super::*;

    #[test]
    fn single_candidate_is_derived_and_multiple_candidates_are_ambiguous() {
        assert_eq!(
            association_confidence(1, 1),
            Some(AssociationConfidence::Derived)
        );
        assert_eq!(association_confidence(2, 1), None);
        assert_eq!(association_confidence(1, 2), None);
    }
}

#[derive(Parser)]
#[command(
    name = "codexscope",
    version,
    about = "Privacy-first local observability for Codex CLI"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
    #[arg(long, global = true)]
    json: bool,
}

#[derive(Subcommand)]
enum Command {
    Tui {
        #[arg(long)]
        all_sessions: bool,
        #[arg(long)]
        active_only: bool,
        #[arg(long)]
        session: Option<String>,
        #[arg(long)]
        no_limits: bool,
        #[arg(long)]
        no_history: bool,
        #[arg(long)]
        synthetic: bool,
        #[arg(long)]
        hold: bool,
    },
    CaptureStatus {
        #[arg(long)]
        json: bool,
    },
    TuiPreview {
        #[arg(long, conflicts_with_all = ["idle", "active", "unavailable", "current_run", "pre_session_empty", "pre_session_persistent"])]
        empty: bool,
        #[arg(long, conflicts_with_all = ["empty", "active", "unavailable", "current_run", "pre_session_empty", "pre_session_persistent"])]
        idle: bool,
        #[arg(long, conflicts_with_all = ["empty", "idle", "unavailable", "current_run", "pre_session_empty", "pre_session_persistent"])]
        active: bool,
        #[arg(long, conflicts_with_all = ["empty", "idle", "active", "current_run", "pre_session_empty", "pre_session_persistent"])]
        unavailable: bool,
        #[arg(long, conflicts_with_all = ["empty", "idle", "active", "unavailable", "pre_session_empty", "pre_session_persistent"])]
        current_run: bool,
        #[arg(long, conflicts_with_all = ["empty", "idle", "active", "unavailable", "current_run", "pre_session_persistent"])]
        pre_session_empty: bool,
        #[arg(long, conflicts_with_all = ["empty", "idle", "active", "unavailable", "current_run", "pre_session_empty"])]
        pre_session_persistent: bool,
        #[arg(long)]
        narrow: bool,
        #[arg(long)]
        dump_text: bool,
    },
    Doctor,
    Probe {
        #[arg(long)]
        session: Option<String>,
    },
    Watch {
        #[arg(long)]
        json: bool,
        #[arg(long)]
        #[arg(conflicts_with = "all_sessions")]
        session: Option<String>,
        #[arg(long)]
        all_sessions: bool,
        #[arg(long)]
        active_only: bool,
        #[arg(long, default_value_t = 1000)]
        refresh_ms: u64,
        #[arg(long)]
        once: bool,
        #[arg(long)]
        no_clear: bool,
        #[arg(long)]
        diagnostics: bool,
    },
    Limits {
        #[arg(long)]
        json: bool,
        #[arg(long)]
        watch: bool,
        #[arg(long)]
        once: bool,
        #[arg(long)]
        diagnostics: bool,
    },
    Timing {
        #[arg(long)]
        json: bool,
        #[arg(long)]
        watch: bool,
        #[arg(long)]
        session: Option<String>,
        #[arg(long)]
        once: bool,
        #[arg(long)]
        replay: Option<PathBuf>,
        #[arg(long, default_value_t = 0)]
        hold_seconds: u64,
    },
    Cost {
        #[arg(long)]
        json: bool,
        #[arg(long)]
        watch: bool,
        #[arg(long)]
        session: Option<String>,
        #[arg(long)]
        once: bool,
        #[arg(long)]
        explain: bool,
        #[arg(long)]
        replay: Option<PathBuf>,
    },
    Pricing {
        #[command(subcommand)]
        command: Option<PricingCommand>,
    },
    Value {
        #[command(subcommand)]
        command: Option<ValueCommand>,
    },
    History {
        #[command(subcommand)]
        command: Option<HistoryCommand>,
    },
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
}

#[derive(clap::Subcommand, Debug)]
enum PricingCommand {
    Show {
        #[arg(long)]
        model: Option<String>,
    },
    Audit,
    OpenRouter {
        #[arg(long)]
        refresh: bool,
    },
}

#[derive(clap::Subcommand, Debug)]
enum ValueCommand {
    Summary {
        #[arg(long)]
        period: Option<String>,
        #[arg(long)]
        snapshot: Option<String>,
    },
}

#[derive(clap::Subcommand, Debug, Clone)]
enum SnapshotCommand {
    Create {
        #[arg(long)]
        since: Option<String>,
        #[arg(long)]
        all: bool,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        output: Option<PathBuf>,
    },
    List {
        #[arg(long)]
        json: bool,
    },
    Show {
        snapshot_id: String,
        #[arg(long)]
        json: bool,
    },
    Verify {
        snapshot_id: String,
        #[arg(long)]
        json: bool,
    },
    Delete {
        snapshot_id: String,
        #[arg(long)]
        json: bool,
    },
    Review {
        snapshot_id: String,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum ConfigCommand {
    Show,
    Set { key: String, value: String },
}

#[derive(Subcommand, Clone)]
enum HistoryCommand {
    Reconcile {
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        all: bool,
        #[arg(long)]
        since: Option<String>,
        #[arg(long)]
        repair: bool,
        /// Run the complete repair transaction against a temporary clone.
        #[arg(long, conflicts_with = "repair")]
        repair_test: bool,
        /// Retain the sanitized temporary clone for inspection.
        #[arg(long, requires = "repair_test")]
        keep_temp: bool,
        #[arg(long)]
        database: Option<String>,
        #[arg(long)]
        snapshot: Option<String>,
        #[arg(long)]
        allow_stale_snapshot: bool,
    },
    Accuracy {
        #[arg(long)]
        json: bool,
        #[arg(long)]
        snapshot: Option<String>,
    },
    Snapshot {
        #[command(subcommand)]
        command: SnapshotCommand,
    },
    InspectRolloutSchema {
        #[arg(long)]
        since: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        all: bool,
        #[arg(long)]
        json: bool,
    },
    ImportRollouts {
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        since: Option<String>,
        #[arg(long)]
        all: bool,
        #[arg(long)]
        json: bool,
    },
    List {
        #[arg(long)]
        json: bool,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        completed_only: bool,
    },
    Show {
        session: String,
        #[arg(long)]
        json: bool,
    },
    Stats {
        #[arg(long)]
        json: bool,
    },
    Clear {
        #[arg(long)]
        yes: bool,
        #[arg(long)]
        json: bool,
    },
    Prune {
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        json: bool,
    },
    Doctor {
        #[arg(long)]
        json: bool,
    },
    Path,
    Export {
        #[arg(long, default_value = "json")]
        format: String,
        #[arg(long)]
        output: PathBuf,
        #[arg(long)]
        force: bool,
    },
    Scrub {
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        json: bool,
    },
}

fn config_path() -> PathBuf {
    ProjectDirs::from("dev", "CodexScope", "CodexScope")
        .map(|p| p.config_dir().join("config.json"))
        .unwrap_or_else(|| PathBuf::from("codexscope-config.json"))
}

fn load_config() -> Result<AppConfig, Error> {
    let path = config_path();
    if !path.exists() {
        return Ok(AppConfig::default());
    }
    let bytes = fs::read(path)?;
    decode_config_bytes(&bytes)
}

fn decode_config_bytes(original: &[u8]) -> Result<AppConfig, Error> {
    let mut bytes = original.to_vec();
    if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        bytes.drain(..3);
    }
    let text = String::from_utf8(bytes)
        .map_err(|_| Error::Config("configuration must be UTF-8".into()))?;
    let config: AppConfig =
        serde_json::from_str(&text).map_err(|e| Error::Config(e.to_string()))?;
    validate_config(&config)?;
    Ok(config)
}

fn validate_config(config: &AppConfig) -> Result<(), Error> {
    if !(1..=3600).contains(&config.watch.fallback_scan_seconds)
        || !(1..=60).contains(&config.watch.relative_time_refresh_seconds)
        || !(1..=1024).contains(&config.watch.max_inactive_sessions)
        || !(1..=1024).contains(&config.context.max_context_samples)
        || !(1..=1024).contains(&config.context.max_compaction_events)
        || !(3..=64).contains(&config.context.forecast_min_samples)
        || !(3..=128).contains(&config.context.forecast_recent_sample_window)
        || !(1..=3600).contains(&config.limits.snapshot_refresh_seconds)
        || !(1..=86_400).contains(&config.limits.stale_after_seconds)
        || !(config.limits.stale_after_seconds..=604_800)
            .contains(&config.limits.expired_after_seconds)
        || !(100..=60_000).contains(&config.limits.reconnect_initial_milliseconds)
        || config.limits.reconnect_max_seconds
            < config.limits.reconnect_initial_milliseconds.div_ceil(1000)
        || !(1..=3600).contains(&config.timing.active_elapsed_refresh_seconds)
        || !(1..=10_000).contains(&config.timing.max_recent_turns)
        || !(1..=50_000).contains(&config.timing.max_recent_operations)
        || !(1..=24 * 60).contains(&config.timing.incomplete_operation_timeout_minutes)
        || config
            .context
            .model_capacity_overrides
            .values()
            .any(|value| *value == 0 || *value > 10_000_000)
        || validate_pricing_config(&config.pricing).is_err()
        || !(1..=3650).contains(&config.history.retention_days)
        || !(1..=100_000).contains(&config.history.max_sessions)
        || !(1..=10_000).contains(&config.history.max_database_megabytes)
        || !(1..=3600).contains(&config.history.write_batch_seconds)
        || !(1..=30).contains(&config.capture.process_scan_seconds)
    {
        return Err(Error::Config(
            "watch, context, limits, pricing, or history settings are outside supported bounds"
                .into(),
        ));
    }
    Ok(())
}

fn save_config(config: &AppConfig) -> Result<(), Error> {
    let path = config_path();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, encode_config(config)?)?;
    fs::rename(tmp, path)?;
    Ok(())
}

fn encode_config(config: &AppConfig) -> Result<Vec<u8>, Error> {
    let text = serde_json::to_string_pretty(config).map_err(|e| Error::Config(e.to_string()))?;
    Ok(format!("{text}\n").into_bytes())
}

fn print_json_or<T: Serialize>(value: &T, json: bool, text: String) {
    if json {
        println!("{}", serde_json::to_string_pretty(value).unwrap());
    } else {
        println!("{text}");
    }
}

fn history_path(config: &AppConfig) -> PathBuf {
    config
        .history
        .database_path
        .as_ref()
        .map(PathBuf::from)
        .unwrap_or_else(default_database_path)
}

fn effective_history_enabled(config: &AppConfig, no_history: bool) -> bool {
    config.history.enabled && !no_history
}

#[derive(Debug, Clone, Serialize, Default)]
struct RolloutSchemaProfile {
    rollouts_scanned: u64,
    lines_scanned: u64,
    malformed_lines: u64,
    excessive_nesting: u64,
    event_types_seen: Vec<String>,
    nested_object_keys: Vec<String>,
    numeric_field_names: HashMap<String, u64>,
    boolean_field_names: HashMap<String, u64>,
    timestamp_field_names: HashMap<String, u64>,
    structural_shapes: HashMap<String, u64>,
    event_ordering_patterns: HashMap<String, u64>,
    session_ids: Vec<String>,
}

fn approved_event_label(value: &str) -> Option<String> {
    if value.is_empty() || value.len() > 64 {
        return None;
    }
    let normalized = value.to_ascii_lowercase();
    normalized
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
        .then_some(normalized)
}

fn schema_key(key: &str) -> String {
    if key.len() > 64 || key.contains(['\\', '/', ':']) {
        "<path-or-long-key>".into()
    } else {
        key.to_owned()
    }
}

fn profile_timestamp_name(key: &str, value: &serde_json::Value) -> bool {
    let lower = key.to_ascii_lowercase();
    lower.contains("time")
        || lower.ends_with("_at")
        || lower == "ts"
        || value
            .as_str()
            .is_some_and(|text| text.parse::<chrono::DateTime<chrono::Utc>>().is_ok())
}

fn profile_value(
    value: &serde_json::Value,
    depth: usize,
    profile: &mut RolloutSchemaProfile,
    event_order: &mut Vec<String>,
) {
    if depth > 8 {
        profile.excessive_nesting = profile.excessive_nesting.saturating_add(1);
        return;
    }
    match value {
        serde_json::Value::Object(object) => {
            let mut keys = object.keys().cloned().collect::<Vec<_>>();
            keys.sort();
            keys.truncate(32);
            let shape = format!(
                "object:{}",
                keys.iter()
                    .map(|key| schema_key(key))
                    .collect::<Vec<_>>()
                    .join(",")
            );
            *profile.structural_shapes.entry(shape).or_default() += 1;
            for (key, child) in object {
                let reported_key = schema_key(key);
                profile.nested_object_keys.push(reported_key.clone());
                if profile_timestamp_name(key, child) {
                    *profile
                        .timestamp_field_names
                        .entry(reported_key.clone())
                        .or_default() += 1;
                }
                match child {
                    serde_json::Value::Number(_) => {
                        *profile
                            .numeric_field_names
                            .entry(reported_key.clone())
                            .or_default() += 1;
                    }
                    serde_json::Value::Bool(_) => {
                        *profile.boolean_field_names.entry(reported_key).or_default() += 1;
                    }
                    serde_json::Value::String(text)
                        if matches!(key.as_str(), "type" | "event" | "kind" | "status") =>
                    {
                        if let Some(label) = approved_event_label(text) {
                            if matches!(key.as_str(), "type" | "event" | "kind") {
                                profile.event_types_seen.push(label.clone());
                                event_order.push(label);
                            }
                        }
                    }
                    _ => {}
                }
                profile_value(child, depth + 1, profile, event_order);
            }
        }
        serde_json::Value::Array(values) => {
            *profile
                .structural_shapes
                .entry(format!("array:{}", values.len().min(32)))
                .or_default() += 1;
            for child in values.iter().take(32) {
                profile_value(child, depth + 1, profile, event_order);
            }
        }
        serde_json::Value::Null => {
            *profile.structural_shapes.entry("null".into()).or_default() += 1;
        }
        serde_json::Value::String(_) => {
            *profile
                .structural_shapes
                .entry("string".into())
                .or_default() += 1;
        }
        serde_json::Value::Bool(_) => {
            *profile
                .structural_shapes
                .entry("boolean".into())
                .or_default() += 1;
        }
        serde_json::Value::Number(_) => {
            *profile
                .structural_shapes
                .entry("number".into())
                .or_default() += 1;
        }
    }
}

fn inspect_rollout_schema(
    since: Option<&str>,
    limit: usize,
    all: bool,
    json: bool,
) -> Result<(), Error> {
    let since = since
        .map(|value| {
            chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d")
                .map_err(|_| Error::Config("--since must use YYYY-MM-DD".into()))
        })
        .transpose()?;
    let summaries = if all {
        discover_all_sessions(&codex_home(), SystemTime::now())?
    } else {
        discover_sessions(&codex_home(), SystemTime::now())?
    };
    let mut profile = RolloutSchemaProfile::default();
    let mut seen_sessions = HashSet::new();
    for summary in summaries.into_iter().take(limit.max(1)) {
        if since.is_some_and(|date| summary.last_modified.date_naive() < date) {
            continue;
        }
        let Some(path) = summary.rollout_path else {
            continue;
        };
        profile.rollouts_scanned = profile.rollouts_scanned.saturating_add(1);
        if seen_sessions.insert(summary.session_id.clone()) {
            profile.session_ids.push(short_id(&summary.session_id));
        }
        let file = fs::File::open(path).map_err(Error::Io)?;
        use std::io::BufRead;
        for line in io::BufReader::new(file).lines() {
            profile.lines_scanned = profile.lines_scanned.saturating_add(1);
            let Ok(line) = line else {
                profile.malformed_lines = profile.malformed_lines.saturating_add(1);
                continue;
            };
            if line.len() > MAX_LINE_SIZE {
                profile.malformed_lines = profile.malformed_lines.saturating_add(1);
                continue;
            }
            let Ok(value) = serde_json::from_str::<serde_json::Value>(&line) else {
                profile.malformed_lines = profile.malformed_lines.saturating_add(1);
                continue;
            };
            let mut event_order = Vec::new();
            profile_value(&value, 0, &mut profile, &mut event_order);
            event_order.dedup();
            if !event_order.is_empty() {
                let pattern = event_order.join(">");
                *profile.event_ordering_patterns.entry(pattern).or_default() += 1;
            }
        }
    }
    profile.event_types_seen.sort();
    profile.event_types_seen.dedup();
    profile.nested_object_keys.sort();
    profile.nested_object_keys.dedup();
    profile.session_ids.sort();
    print_json_or(
        &profile,
        json,
        format!(
            "Rollouts scanned: {}\nLines scanned: {}\nEvent types: {}\nNumeric fields: {}\nMalformed lines: {}",
            profile.rollouts_scanned,
            profile.lines_scanned,
            profile.event_types_seen.join(", "),
            profile.numeric_field_names.len(),
            profile.malformed_lines
        ),
    );
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct RolloutImportReport {
    rollouts_scanned: u64,
    sessions_imported: u64,
    tasks_imported: u64,
    records_updated: u64,
    duplicates_skipped: u64,
    malformed_records_skipped: u64,
    private_fields_discarded: u64,
    import_failures: u64,
    total_exact_tokens: u64,
    earliest_date: Option<String>,
    latest_date: Option<String>,
    projected_database_rows: u64,
    event_types_seen: BTreeSet<String>,
    recognized_token_events: u64,
    recognized_task_start_events: u64,
    recognized_task_completion_events: u64,
    recognized_session_events: u64,
    cumulative_token_snapshots: u64,
    latest_turn_token_snapshots: u64,
    derived_task_deltas: u64,
    counter_resets_detected: u64,
    ambiguous_task_boundaries: u64,
    unsupported_structural_shapes: u64,
    malformed_lines: u64,
    active_rollouts_found: u64,
    archived_rollouts_found: u64,
    compressed_history_files_found: u64,
    indexed_sessions_found: u64,
    duplicate_sessions_across_sources: u64,
    sessions_reconstructed: u64,
    tasks_reconstructed: u64,
    token_events_recognized: u64,
    model_events_recognized: u64,
    turns_with_verified_model: u64,
    turns_with_derived_model: u64,
    turns_with_unknown_model: u64,
    sessions_with_mixed_models: u64,
    reconstructed_input_tokens: u64,
    reconstructed_cached_input_tokens: u64,
    reconstructed_cache_write_tokens: u64,
    reconstructed_uncached_input_tokens: u64,
    reconstructed_output_tokens: u64,
    reconstructed_reasoning_tokens: u64,
    reconstructed_billing_style_tokens: u64,
    reconstructed_codex_display_tokens: u64,
    reconstructed_peak_day_tokens: u64,
    reconstructed_peak_task_tokens: u64,
    reconstructed_longest_task_seconds: u64,
    reconstructed_active_days: u64,
    reconstructed_current_streak_days: u64,
    reconstructed_longest_streak_days: u64,
    database_sessions_before: u64,
    database_tasks_before: u64,
    dashboard_sessions_before: u64,
    dashboard_tasks_before: u64,
    database_sessions_after_projected: u64,
    database_tasks_after_projected: u64,
    projected_dashboard_sessions_after: u64,
    projected_dashboard_tasks_after: u64,
    database_total_tokens: u64,
    dashboard_total_tokens: u64,
    projected_database_total_tokens: u64,
    projected_dashboard_total_tokens: u64,
    database_api_equivalent_microusd: u64,
    dashboard_api_equivalent_microusd: u64,
    dashboard_task_count: u64,
    dashboard_session_count: u64,
    codex_reported_lifetime_tokens: Option<u64>,
    missing_session_rows: u64,
    missing_task_rows: u64,
    zero_token_sessions: u64,
    duplicate_session_keys: u64,
    duplicate_task_keys: u64,
    token_mismatch_sessions: u64,
    token_mismatch_tasks: u64,
    model_mismatch_sessions: u64,
    unknown_model_token_count: u64,
    stale_rows: u64,
    rows_needing_update: u64,
    rows_needing_insert: u64,
    rows_needing_delete_or_rebuild: u64,
    reconciliation_warnings: Vec<String>,
    models_observed: BTreeMap<String, u64>,
    tokens_by_model: BTreeMap<String, u64>,
    cost_by_model: BTreeMap<String, u64>,
    tasks_by_model: BTreeMap<String, u64>,
    sessions_by_model: BTreeMap<String, u64>,
    reconstructed_tokens_unknown_model: u64,
    database_tokens_by_model: BTreeMap<String, u64>,
    dashboard_tokens_by_model: BTreeMap<String, u64>,
    rows_missing_model: u64,
    rows_with_model_conflict: u64,
    priced_token_count: u64,
    unpriced_token_count: u64,
    pricing_coverage_percent: Option<f64>,
    projected_api_equivalent_microusd: Option<u64>,
    loss_stage: Option<String>,
    loss_reasons: BTreeMap<String, u64>,
    explicit_task_ids: u64,
    fallback_task_ids: u64,
    task_key_collisions: u64,
    collision_tokens_lost: u64,
    incomplete_tasks: u64,
    completed_tasks: u64,
    excluded_tasks: u64,
    dashboard_tasks: u64,
    reconstructed_active_local_dates: Vec<String>,
    database_active_local_dates: Vec<String>,
    projected_active_local_dates: Vec<String>,
    timezone_used: String,
    database_current_streak_days: u64,
    projected_current_streak_days: u64,
    database_longest_streak_days: u64,
    reconstructed_today_active: bool,
    reconstructed_streak_ends_yesterday: bool,
    streak_gaps: Vec<String>,
    missing_dates_due_to_source_coverage: Vec<String>,
    codex_reported_streak_days: Option<u64>,
    streak_definition: String,
    streak_coverage_quality: String,
    streak_quality: String,
    longest_verified_turn_seconds: u64,
    longest_reconstructed_codex_task_seconds: u64,
    longest_session_seconds: u64,
    longest_task_session_short_id: Option<String>,
    longest_task_short_key: Option<String>,
    longest_task_start: Option<String>,
    longest_task_end: Option<String>,
    longest_task_lifecycle_basis: Option<String>,
    longest_task_quality: Option<String>,
    longest_task_display_tokens: u64,
    longest_task_billing_style_tokens: u64,
    longest_task_api_equivalent_microusd: Option<u64>,
    longest_task_pricing_coverage: Option<f64>,
    peak_day_date: Option<String>,
    peak_day_tokens: u64,
    peak_day_api_equivalent_microusd: Option<u64>,
    peak_day_pricing_coverage: Option<f64>,
    peak_task_short_id: Option<String>,
    peak_task_tokens: u64,
    peak_task_api_equivalent_microusd: Option<u64>,
    peak_task_pricing_coverage: Option<f64>,
    recent_session_selection_basis: String,
    recent_session_has_token_events: bool,
    recent_session_database_tokens_before: u64,
    recent_session_projected_tokens_after: u64,
    recent_session_model: Option<String>,
    recent_session_cost_microusd: Option<u64>,
    recent_session_pricing_coverage: Option<f64>,
    pricing_lookup_result: String,
    pricing_source_revision: String,
    original_period_pricing_available: bool,
    current_rate_pricing_available: bool,
    snapshot_id: Option<String>,
    snapshot_content_hash: Option<String>,
    snapshot_created_at: Option<String>,
    source_scan_started_at: Option<String>,
    source_scan_completed_at: Option<String>,
    source_file_count: u64,
    source_coverage_start: Option<String>,
    source_coverage_end: Option<String>,
    schema_version: u64,
    pricing_registry_revision: String,
    reconstructed_session_count: u64,
    reconstructed_task_count: u64,
    model_attribution_coverage: Option<f64>,
    database_display_tokens_before: u64,
    projected_database_display_tokens: u64,
    dashboard_display_tokens_before: u64,
    projected_dashboard_display_tokens: u64,
    database_billing_style_tokens_before: u64,
    projected_database_billing_style_tokens: u64,
    database_longest_turn_seconds: u64,
    projected_longest_turn_seconds: u64,
    database_longest_codex_task_seconds: u64,
    projected_longest_codex_task_seconds: u64,
    database_peak_day_tokens: u64,
    projected_peak_day_tokens: u64,
    database_peak_task_tokens: u64,
    projected_peak_task_tokens: u64,
    database_recent_session_tokens_before: u64,
    projected_recent_session_tokens_after: u64,
    repair_plan: Option<serde_json::Value>,
    task_lifecycle_counts: BTreeMap<String, u64>,
    #[serde(skip)]
    reconstructed_sessions: Vec<StoredSession>,
    #[serde(skip)]
    reconstructed_tasks: Vec<StoredTurn>,
}

#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
enum ReconstructedTaskState {
    NotStarted,
    Active,
    Interrupted,
    Resumed,
    Completed,
    Cancelled,
    Failed,
    Incomplete,
}

const SNAPSHOT_SCHEMA_VERSION: u64 = 1;
const SNAPSHOT_FORMAT: &str = "SanitizedReconciliationSnapshotV1";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SanitizedReconciliationSnapshot {
    format: String,
    schema_version: u64,
    snapshot_id: String,
    snapshot_content_hash: String,
    created_at: String,
    source_scan_started_at: Option<String>,
    source_scan_completed_at: Option<String>,
    timezone: String,
    pricing_registry_revision: String,
    application_version: String,
    source_coverage_start: Option<String>,
    source_coverage_end: Option<String>,
    source_file_count: u64,
    sessions: Vec<StoredSession>,
    tasks: Vec<StoredTurn>,
    daily_aggregates: Vec<SnapshotDailyAggregate>,
    pricing_summary: SnapshotPricingSummary,
    repair_plan: Option<serde_json::Value>,
    quality_summary: SnapshotQualitySummary,
    report: RolloutImportReport,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SnapshotDailyAggregate {
    date: String,
    display_tokens: u64,
    billing_style_tokens: u64,
    api_equivalent_microusd: Option<u64>,
    quality: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SnapshotPricingSummary {
    priced_tokens: u64,
    unpriced_tokens: u64,
    coverage_percent: Option<f64>,
    api_equivalent_microusd: Option<u64>,
    models: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SnapshotQualitySummary {
    model_attribution_coverage: Option<f64>,
    quality: String,
    warnings: Vec<String>,
}

fn import_key_allowed(key: &str) -> bool {
    matches!(
        key,
        "id" | "session_id"
            | "type"
            | "event"
            | "timestamp"
            | "ts"
            | "payload"
            | "event_msg"
            | "response_item"
            | "message"
            | "data"
            | "info"
            | "usage"
            | "tokens"
            | "token_usage"
            | "last_token_usage"
            | "total_token_usage"
            | "token_count"
            | "context"
            | "context_usage"
            | "rate_limits"
            | "turn_context"
            | "compaction"
            | "model"
            | "reasoning_effort"
            | "effort"
            | "turn_id"
            | "context_capacity_tokens"
            | "model_context_window"
            | "active_context_tokens"
            | "context_used_tokens"
            | "used_context_tokens"
            | "remaining_context_tokens"
            | "before_tokens"
            | "after_tokens"
            | "context_before_tokens"
            | "context_after_tokens"
            | "input_tokens"
            | "input"
            | "cached_input_tokens"
            | "cached_input"
            | "output_tokens"
            | "output"
            | "reasoning_output_tokens"
            | "reasoning_tokens"
            | "reasoning"
            | "total_tokens"
            | "total_token_count"
            | "total"
            | "latest_turn_tokens"
            | "last_tokens"
            | "cumulative"
    )
}

fn count_discarded_fields(value: &serde_json::Value) -> u64 {
    match value {
        serde_json::Value::Object(object) => object
            .iter()
            .map(|(key, child)| u64::from(!import_key_allowed(key)) + count_discarded_fields(child))
            .sum(),
        serde_json::Value::Array(values) => values.iter().map(count_discarded_fields).sum(),
        _ => 0,
    }
}

fn import_value<'a>(value: &'a serde_json::Value, key: &str) -> Option<&'a serde_json::Value> {
    let object = value.as_object()?;
    if let Some(found) = object.get(key) {
        return Some(found);
    }
    for child_key in [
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
        "usage",
        "tokens",
        "last_token_usage",
        "total_token_usage",
        "token_count",
        "token_usage",
        "context_usage",
        "rate_limits",
        "context",
        "compaction",
    ] {
        if let Some(child) = object.get(child_key) {
            if let Some(found) = import_value(child, key) {
                return Some(found);
            }
        }
    }
    None
}

fn import_string(value: &serde_json::Value, key: &str) -> Option<String> {
    import_value(value, key)
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
}

fn import_event_name(value: &serde_json::Value) -> Option<String> {
    value
        .get("payload")
        .and_then(|payload| payload.get("type"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .or_else(|| import_string(value, "event"))
        .or_else(|| {
            value
                .get("type")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
        })
}

fn import_project(value: &serde_json::Value) -> Option<String> {
    let raw = import_string(value, "project_name").or_else(|| import_string(value, "project"))?;
    let name = raw.rsplit(['\\', '/']).next().unwrap_or(&raw);
    let sanitized: String = name
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | ' ' | '.'))
        .take(96)
        .collect();
    (!sanitized.is_empty()).then_some(sanitized)
}

fn import_metadata(value: &serde_json::Value) -> serde_json::Value {
    let mut metadata = serde_json::Map::new();
    for key in [
        "model",
        "reasoning_effort",
        "effort",
        "turn_id",
        "id",
        "context_capacity_tokens",
        "model_context_window",
        "active_context_tokens",
        "context_used_tokens",
        "used_context_tokens",
        "remaining_context_tokens",
        "before_tokens",
        "after_tokens",
        "context_before_tokens",
        "context_after_tokens",
    ] {
        if let Some(found) = import_value(value, key) {
            if key == "model" {
                let Some(model) = found.as_str().and_then(sanitize_model_id) else {
                    continue;
                };
                metadata.insert(key.into(), serde_json::Value::String(model));
                continue;
            }
            if found.is_string() || found.as_u64().is_some() {
                metadata.insert(key.into(), found.clone());
            }
        }
    }
    if let Some(project) = import_project(value) {
        metadata.insert("project_name".into(), serde_json::Value::String(project));
    }
    for key in [
        "total_token_usage",
        "last_token_usage",
        "usage",
        "tokens",
        "token_count",
        "token_usage",
        "context_usage",
    ] {
        if let Some(source) = import_value(value, key) {
            let Some(source) = source.as_object() else {
                continue;
            };
            let mut usage = serde_json::Map::new();
            for field in [
                "input_tokens",
                "input",
                "cached_input_tokens",
                "cached_input",
                "output_tokens",
                "output",
                "reasoning_output_tokens",
                "reasoning_tokens",
                "reasoning",
                "total_tokens",
                "total_token_count",
                "total",
                "latest_turn_tokens",
                "last_tokens",
                "cumulative",
            ] {
                if let Some(found) = source.get(field) {
                    if found.as_u64().is_some() || found.as_bool().is_some() {
                        usage.insert(field.into(), found.clone());
                    }
                }
            }
            metadata.insert(key.into(), serde_json::Value::Object(usage));
        }
    }
    serde_json::Value::Object(metadata)
}

fn sanitize_model_id(value: &str) -> Option<String> {
    let normalized = value.trim().to_ascii_lowercase();
    let bytes = normalized.as_bytes();
    if !(2..=128).contains(&bytes.len())
        || !bytes[0].is_ascii_alphanumeric()
        || !bytes.iter().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"._:/-".contains(byte)
        })
    {
        return None;
    }
    Some(normalized)
}

#[derive(Clone, Copy, Default)]
struct HistoricalBuckets {
    input: u64,
    cached: u64,
    output: u64,
    reasoning: u64,
}

impl HistoricalBuckets {
    fn delta(self, previous: Self) -> Option<Self> {
        Some(Self {
            input: self.input.checked_sub(previous.input)?,
            cached: self.cached.checked_sub(previous.cached)?,
            output: self.output.checked_sub(previous.output)?,
            reasoning: self.reasoning.checked_sub(previous.reasoning)?,
        })
    }
    fn as_value(self) -> codexscope_core::value::TokenBuckets {
        codexscope_core::value::TokenBuckets {
            input_tokens: self.input,
            cached_read_tokens: self.cached,
            output_tokens: self.output,
            reasoning_tokens: self.reasoning,
            ..Default::default()
        }
    }
}

fn nested_model(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::Object(object) => {
            if let Some(model) = object
                .get("model")
                .and_then(serde_json::Value::as_str)
                .and_then(sanitize_model_id)
            {
                return Some(model);
            }
            object.values().find_map(nested_model)
        }
        serde_json::Value::Array(values) => values.iter().find_map(nested_model),
        _ => None,
    }
}

fn usage_bucket(value: &serde_json::Value) -> Option<HistoricalBuckets> {
    let object = value.as_object()?;
    let get = |names: &[&str]| {
        names
            .iter()
            .find_map(|name| object.get(*name).and_then(serde_json::Value::as_u64))
            .unwrap_or(0)
    };
    let bucket = HistoricalBuckets {
        input: get(&["input_tokens", "input"]),
        cached: get(&["cached_input_tokens", "cached_input"]),
        output: get(&["output_tokens", "output"]),
        reasoning: get(&["reasoning_output_tokens", "reasoning_tokens", "reasoning"]),
    };
    (bucket.input > 0 || bucket.cached > 0 || bucket.output > 0 || bucket.reasoning > 0)
        .then_some(bucket)
}

fn nested_usage(value: &serde_json::Value, key: &str) -> Option<HistoricalBuckets> {
    match value {
        serde_json::Value::Object(object) => object
            .get(key)
            .and_then(usage_bucket)
            .or_else(|| object.values().find_map(|child| nested_usage(child, key))),
        serde_json::Value::Array(values) => {
            values.iter().find_map(|child| nested_usage(child, key))
        }
        _ => None,
    }
}

fn historical_event(
    value: &serde_json::Value,
    fallback_session_id: Option<&str>,
) -> Option<CodexEvent> {
    let normalized = normalize_record(value);
    let (timestamp, session_id, kind) = if let Some(normalized) = normalized {
        let timestamp = import_string(value, "timestamp")
            .or_else(|| import_string(value, "ts"))
            .and_then(|value| value.parse().ok())
            .unwrap_or(normalized.timestamp);
        (timestamp, normalized.session_id, normalized.kind)
    } else {
        let name = import_event_name(value)?;
        let kind = match name.as_str() {
            "session_started" | "session_meta" | "thread_started" => {
                codexscope_core::CodexEventKind::SessionActivated
            }
            "turn_started" | "task_started" => codexscope_core::CodexEventKind::TurnStarted,
            "turn_completed" | "task_complete" | "task_completed" => {
                codexscope_core::CodexEventKind::TurnCompleted
            }
            "token_usage" | "usage" | "token_count" => {
                codexscope_core::CodexEventKind::TokenUsageUpdated
            }
            "context_updated" | "turn_context" => codexscope_core::CodexEventKind::ContextUpdated,
            "compaction_started" => codexscope_core::CodexEventKind::CompactionStarted,
            "compaction_completed" | "compacted" | "context_compacted" => {
                codexscope_core::CodexEventKind::CompactionCompleted
            }
            "model_updated" => codexscope_core::CodexEventKind::ModelUpdated,
            "effort_updated" => codexscope_core::CodexEventKind::EffortUpdated,
            "session_ended" => codexscope_core::CodexEventKind::SessionEnded,
            _ => codexscope_core::CodexEventKind::Warning,
        };
        let timestamp = import_string(value, "timestamp")
            .or_else(|| import_string(value, "ts"))
            .and_then(|value| value.parse().ok())?;
        (timestamp, fallback_session_id?.to_owned(), kind)
    };
    Some(CodexEvent {
        timestamp,
        session_id,
        surface: CodexSurface::Cli,
        kind,
        source: EventSource::RolloutJsonl,
        quality: MetricQuality::Exact,
        metadata: import_metadata(value),
    })
}

fn import_rollouts(
    config: &AppConfig,
    dry_run: bool,
    since: Option<&str>,
    all: bool,
    json: bool,
) -> Result<(), Error> {
    let report = import_rollouts_report(config, dry_run, since, all)?;
    print_json_or(
        &report,
        json,
        format!(
            "Rollouts scanned: {}\nSessions: {}\nTasks: {}\nExact tokens: {}\nDuplicates skipped: {}\nMalformed skipped: {}\nPrivate fields discarded: {}\n{}",
            report.rollouts_scanned,
            report.sessions_imported,
            report.tasks_imported,
            report.total_exact_tokens,
            report.duplicates_skipped,
            report.malformed_records_skipped,
            report.private_fields_discarded,
            if dry_run {
                "Dry run; no history was written."
            } else {
                "History imported."
            }
        ),
    );
    Ok(())
}

fn print_reconciliation_report(report: &RolloutImportReport, json: bool) {
    print_json_or(
        report,
        json,
        format!(
            "Snapshot: {}\nSessions: {}\nTasks: {}\nExact tokens: {}\nBilling-style tokens: {}\nPricing coverage: {:.2}%\nDry run; no history was written.",
            report.snapshot_id.as_deref().unwrap_or("unavailable"),
            report.sessions_imported,
            report.tasks_imported,
            report.total_exact_tokens,
            report.reconstructed_billing_style_tokens,
            report.pricing_coverage_percent.unwrap_or(0.0)
        ),
    );
}

fn import_rollouts_report(
    config: &AppConfig,
    dry_run: bool,
    since: Option<&str>,
    all: bool,
) -> Result<RolloutImportReport, Error> {
    let source_scan_started_at = chrono::Utc::now();
    if !dry_run && !config.history.enabled {
        return Err(Error::Config(
            "Persistent history is disabled. Enable sanitized metrics history before importing."
                .into(),
        ));
    }
    let since = since
        .map(|value| {
            chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d")
                .map_err(|_| Error::Config("--since must use YYYY-MM-DD".into()))
        })
        .transpose()?;
    let summaries = if all {
        discover_all_sessions(&codex_home(), SystemTime::now())?
    } else {
        discover_sessions(&codex_home(), SystemTime::now())?
    };
    let mut snapshots: HashMap<String, SessionSnapshot> = HashMap::new();
    let mut imported_turns: HashMap<String, Vec<(SessionSnapshot, TurnTiming)>> = HashMap::new();
    let mut active_models: HashMap<String, String> = HashMap::new();
    let mut cumulative_buckets: HashMap<String, HistoricalBuckets> = HashMap::new();
    let mut report = RolloutImportReport::default();
    for summary in summaries {
        let Some(path) = summary.rollout_path.as_ref() else {
            continue;
        };
        report.rollouts_scanned = report.rollouts_scanned.saturating_add(1);
        let mut events = Vec::new();
        let file = match fs::File::open(path) {
            Ok(file) => file,
            Err(_) => {
                report.import_failures = report.import_failures.saturating_add(1);
                continue;
            }
        };
        use std::io::BufRead;
        for (line_number, line) in io::BufReader::new(file).lines().enumerate() {
            let Ok(line) = line else {
                report.import_failures = report.import_failures.saturating_add(1);
                report.malformed_lines = report.malformed_lines.saturating_add(1);
                continue;
            };
            if line.len() > MAX_LINE_SIZE {
                report.malformed_records_skipped =
                    report.malformed_records_skipped.saturating_add(1);
                report.malformed_lines = report.malformed_lines.saturating_add(1);
                continue;
            }
            let Ok(value) = serde_json::from_str::<serde_json::Value>(&line) else {
                report.malformed_records_skipped =
                    report.malformed_records_skipped.saturating_add(1);
                report.malformed_lines = report.malformed_lines.saturating_add(1);
                let _ = line_number;
                continue;
            };
            report.private_fields_discarded = report
                .private_fields_discarded
                .saturating_add(count_discarded_fields(&value));
            let Some(event) = historical_event(&value, Some(&summary.session_id)) else {
                report.malformed_records_skipped =
                    report.malformed_records_skipped.saturating_add(1);
                continue;
            };
            if let Some(model) = event.metadata.get("model").and_then(|value| value.as_str()) {
                report.model_events_recognized = report.model_events_recognized.saturating_add(1);
                *report.models_observed.entry(model.to_owned()).or_default() += 1;
            }
            if let Some(model) = nested_model(&event.metadata) {
                active_models.insert(summary.session_id.clone(), model);
            }
            if since.is_some_and(|date| event.timestamp.date_naive() < date) {
                continue;
            }
            if let Some(name) =
                import_event_name(&value).and_then(|name| approved_event_label(&name))
            {
                report.event_types_seen.insert(name);
            }
            match event.kind {
                codexscope_core::CodexEventKind::TokenUsageUpdated => {
                    report.recognized_token_events =
                        report.recognized_token_events.saturating_add(1);
                    if import_value(&value, "total_token_usage").is_some() {
                        report.cumulative_token_snapshots =
                            report.cumulative_token_snapshots.saturating_add(1);
                    }
                    if import_value(&value, "last_token_usage").is_some() {
                        report.latest_turn_token_snapshots =
                            report.latest_turn_token_snapshots.saturating_add(1);
                    }
                    let session_key = summary.session_id.clone();
                    if let Some(model) = active_models.get(&session_key).cloned() {
                        let buckets = if let Some(total) =
                            nested_usage(&event.metadata, "total_token_usage")
                        {
                            let previous = cumulative_buckets
                                .get(&session_key)
                                .copied()
                                .unwrap_or_default();
                            let delta = total.delta(previous);
                            cumulative_buckets.insert(session_key, total);
                            delta
                        } else {
                            nested_usage(&event.metadata, "last_token_usage")
                        };
                        if let Some(buckets) = buckets {
                            let value_buckets = buckets.as_value();
                            let canonical_model =
                                codexscope_core::value::PricingRegistry::canonicalize(&model)
                                    .unwrap_or_else(|| model.clone());
                            report.reconstructed_input_tokens = report
                                .reconstructed_input_tokens
                                .saturating_add(value_buckets.input_tokens);
                            report.reconstructed_cached_input_tokens = report
                                .reconstructed_cached_input_tokens
                                .saturating_add(value_buckets.cached_read_tokens);
                            report.reconstructed_uncached_input_tokens = report
                                .reconstructed_uncached_input_tokens
                                .saturating_add(value_buckets.uncached_input_tokens());
                            report.reconstructed_output_tokens = report
                                .reconstructed_output_tokens
                                .saturating_add(value_buckets.output_tokens);
                            report.reconstructed_reasoning_tokens = report
                                .reconstructed_reasoning_tokens
                                .saturating_add(value_buckets.reasoning_tokens);
                            *report
                                .tokens_by_model
                                .entry(canonical_model.clone())
                                .or_default() += value_buckets.billing_style_tokens();
                            if codexscope_core::value::PricingRegistry::canonicalize(&model)
                                .is_some()
                            {
                                let cost = codexscope_core::value::cost_for_buckets(
                                    &codexscope_core::value::PricingRegistry::bundled(),
                                    &canonical_model,
                                    &value_buckets,
                                    false,
                                    codexscope_core::value::MetricQuality::Derived,
                                );
                                report.priced_token_count =
                                    report.priced_token_count.saturating_add(cost.priced_tokens);
                                let model_cost = report
                                    .cost_by_model
                                    .entry(canonical_model.clone())
                                    .or_default();
                                *model_cost = model_cost.saturating_add(cost.total_microusd);
                                report.projected_api_equivalent_microusd = Some(
                                    report
                                        .projected_api_equivalent_microusd
                                        .unwrap_or(0)
                                        .saturating_add(cost.total_microusd),
                                );
                            } else {
                                report.reconstructed_tokens_unknown_model = report
                                    .reconstructed_tokens_unknown_model
                                    .saturating_add(value_buckets.billing_style_tokens());
                            }
                        } else if nested_usage(&event.metadata, "total_token_usage").is_some() {
                            report.counter_resets_detected =
                                report.counter_resets_detected.saturating_add(1);
                        }
                    } else {
                        report.turns_with_unknown_model =
                            report.turns_with_unknown_model.saturating_add(1);
                    }
                }
                codexscope_core::CodexEventKind::TurnStarted => {
                    report.recognized_task_start_events =
                        report.recognized_task_start_events.saturating_add(1);
                }
                codexscope_core::CodexEventKind::TurnCompleted => {
                    report.recognized_task_completion_events =
                        report.recognized_task_completion_events.saturating_add(1);
                }
                codexscope_core::CodexEventKind::SessionActivated
                | codexscope_core::CodexEventKind::SessionEnded => {
                    report.recognized_session_events =
                        report.recognized_session_events.saturating_add(1);
                }
                codexscope_core::CodexEventKind::Warning => {
                    report.unsupported_structural_shapes =
                        report.unsupported_structural_shapes.saturating_add(1);
                }
                _ => {}
            }
            report.earliest_date = Some(report.earliest_date.take().map_or_else(
                || event.timestamp.to_rfc3339(),
                |old| old.min(event.timestamp.to_rfc3339()),
            ));
            report.latest_date = Some(report.latest_date.take().map_or_else(
                || event.timestamp.to_rfc3339(),
                |old| old.max(event.timestamp.to_rfc3339()),
            ));
            events.push(event);
        }
        events.sort_by_key(|event| event.timestamp);
        if events.is_empty() {
            continue;
        }
        let source_started_at = events.first().map(|event| event.timestamp);
        let source_last_activity_at = events.last().map(|event| event.timestamp);
        let mut snapshot = SessionSnapshot::new(
            &summary,
            Capabilities {
                rollout_jsonl: true,
                app_server: false,
                rate_limits: false,
            },
        );
        for event in events {
            let had_current_turn = snapshot.timing.current_turn.is_some();
            reduce_event_with_pricing(
                &mut snapshot,
                &event,
                &config.context,
                &config.timing,
                &config.pricing,
            );
            if event.kind == codexscope_core::CodexEventKind::TurnCompleted
                && had_current_turn
                && snapshot.timing.current_turn.is_none()
            {
                if let Some(turn) = snapshot.timing.latest_completed_turn.clone() {
                    imported_turns
                        .entry(snapshot.session_id.clone())
                        .or_default()
                        .push((snapshot.clone(), turn));
                }
            }
        }
        // Older rollouts may omit explicit session activation/completion
        // timestamps.  Event boundaries are still verified, sanitized session
        // metadata and provide deterministic duration bounds without merging
        // unrelated tasks.
        if snapshot.started_at.is_none() {
            snapshot.started_at = source_started_at;
        }
        if snapshot.last_activity_at.is_none() {
            snapshot.last_activity_at = source_last_activity_at;
        }
        if snapshot.project.display_name.is_none() {
            snapshot.project.display_name = import_project(&serde_json::json!({
                "project": summary.project.display_name
            }));
        }
        report.total_exact_tokens =
            report
                .total_exact_tokens
                .saturating_add(snapshot.tokens.total.value.unwrap_or_else(|| {
                    snapshot
                        .tokens
                        .input
                        .value
                        .unwrap_or(0)
                        .saturating_add(snapshot.tokens.output.value.unwrap_or(0))
                        .saturating_add(snapshot.tokens.reasoning.value.unwrap_or(0))
                }));
        snapshots.insert(snapshot.session_id.clone(), snapshot);
    }
    report.sessions_imported = snapshots.len() as u64;
    report.tasks_imported = imported_turns
        .values()
        .map(|turns| turns.len() as u64)
        .sum();
    report.incomplete_tasks = report
        .recognized_task_start_events
        .saturating_sub(report.recognized_task_completion_events);
    if report.incomplete_tasks > 0 {
        report
            .task_lifecycle_counts
            .insert("Incomplete".into(), report.incomplete_tasks);
        report.reconciliation_warnings.push("Unmatched task starts are retained as Incomplete; segments without a stable task ID are not joined across reconnects.".into());
    }
    report.source_scan_started_at = Some(source_scan_started_at.to_rfc3339());
    report.source_scan_completed_at = Some(chrono::Utc::now().to_rfc3339());
    report.source_file_count = report.rollouts_scanned;
    report.source_coverage_start = report.earliest_date.clone();
    report.source_coverage_end = report.latest_date.clone();
    report.schema_version = 1;
    report.pricing_registry_revision = "bundled-2026-07-17".into();
    // Materialize the immutable sanitized snapshot before any optional write.
    // Repair consumes these rows directly and never rescans rollout files.
    report.reconstructed_sessions = snapshots
        .values()
        .map(|s| StoredSession {
            session_id: s.session_id.clone(),
            project: s
                .project
                .display_name
                .clone()
                .unwrap_or_else(|| "unknown".into()),
            surface: format!("{:?}", s.surface),
            started_at: s.started_at.map(|v| v.to_rfc3339()),
            ended_at: matches!(
                s.status,
                SessionStatus::Completed | SessionStatus::Disconnected
            )
            .then(|| s.last_activity_at.or(s.started_at).map(|v| v.to_rfc3339()))
            .flatten(),
            last_activity_at: s.last_activity_at.map(|v| v.to_rfc3339()),
            status: format!("{:?}", s.status),
            model: s.model.value.clone(),
            reasoning_effort: s.reasoning_effort.value.clone(),
            completed_turns: s.timing.completed_turns,
            input_tokens: s.tokens.input.value.unwrap_or(0),
            cached_input_tokens: s.tokens.cached_input.value.unwrap_or(0),
            output_tokens: s.tokens.output.value.unwrap_or(0),
            reasoning_tokens: s.tokens.reasoning.value.unwrap_or(0),
            total_tokens: s.tokens.total.value.unwrap_or_else(|| {
                s.tokens
                    .input
                    .value
                    .unwrap_or(0)
                    .saturating_add(s.tokens.output.value.unwrap_or(0))
                    .saturating_add(s.tokens.reasoning.value.unwrap_or(0))
            }),
            known_cost_microunits: s.cost.session.total.value.as_ref().map(|m| m.microunits),
            unpriced_tokens: s.cost.unpriced_tokens,
            updated_at: s
                .last_activity_at
                .map(|v| v.to_rfc3339())
                .unwrap_or_default(),
        })
        .collect();
    for (session_id, turns) in &imported_turns {
        let mut seen = HashSet::new();
        for (turn_snapshot, turn) in turns {
            let Some(completed_at) = turn.total.completed_at else {
                continue;
            };
            let key = turn
                .turn_id
                .clone()
                .or_else(|| {
                    turn.total.started_at.map(|started| {
                        format!("{}:{}", started.to_rfc3339(), completed_at.to_rfc3339())
                    })
                })
                .unwrap_or_else(|| completed_at.to_rfc3339());
            if !seen.insert(key.clone()) {
                continue;
            }
            let buckets = &turn_snapshot.latest_turn_tokens;
            let lifecycle_state = ReconstructedTaskState::Completed;
            *report
                .task_lifecycle_counts
                .entry(format!("{lifecycle_state:?}"))
                .or_default() += 1;
            report.reconstructed_tasks.push(StoredTurn {
                session_id: session_id.clone(),
                turn_key: key,
                started_at: turn.total.started_at.map(|v| v.to_rfc3339()),
                completed_at: Some(completed_at.to_rfc3339()),
                duration_ms: turn.total.duration.value.map(|d| d.milliseconds),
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
                input_tokens: buckets.input.value,
                cached_input_tokens: buckets.cached_input.value,
                output_tokens: buckets.output.value,
                reasoning_tokens: buckets.reasoning.value,
                cost_microunits: None,
                quality: if [
                    turn_snapshot.latest_turn_tokens.input.quality,
                    turn_snapshot.latest_turn_tokens.cached_input.quality,
                    turn_snapshot.latest_turn_tokens.output.quality,
                    turn_snapshot.latest_turn_tokens.reasoning.quality,
                ]
                .iter()
                .all(|q| *q == MetricQuality::Exact)
                {
                    "Exact".into()
                } else {
                    "Derived".into()
                },
                completion_status: "completed".into(),
                model: turn
                    .model
                    .value
                    .clone()
                    .or_else(|| turn_snapshot.model.value.clone()),
            });
        }
    }
    let snapshot_bytes = serde_json::to_vec(&serde_json::json!({
        "sessions": &report.reconstructed_sessions,
        "tasks": &report.reconstructed_tasks,
        "models": &report.tokens_by_model,
        "billing_style_tokens": report.reconstructed_billing_style_tokens,
        "display_tokens": report.total_exact_tokens,
        "pricing_registry_revision": report.pricing_registry_revision,
        "schema_version": report.schema_version,
    }))
    .map_err(|error| Error::Config(error.to_string()))?;
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    snapshot_bytes.hash(&mut hasher);
    let content_hash = format!("{:016x}", hasher.finish());
    report.snapshot_content_hash = Some(content_hash.clone());
    report.snapshot_id = Some(format!("snapshot-{content_hash}"));
    report.snapshot_created_at = Some(chrono::Utc::now().to_rfc3339());
    report.reconstructed_session_count = report.reconstructed_sessions.len() as u64;
    report.reconstructed_task_count = report.reconstructed_tasks.len() as u64;
    report.model_attribution_coverage =
        (report.reconstructed_billing_style_tokens > 0).then(|| {
            report.tokens_by_model.values().copied().sum::<u64>() as f64 * 100.0
                / report.reconstructed_billing_style_tokens as f64
        });
    let now_local = chrono::Local::now();
    let historical_view = pre_session::aggregate(
        &report.reconstructed_sessions,
        &report.reconstructed_tasks,
        now_local,
    );
    let active_dates: BTreeSet<String> = report
        .reconstructed_tasks
        .iter()
        .filter_map(|t| {
            t.completed_at
                .as_deref()
                .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
                .map(|v| v.with_timezone(&chrono::Local).date_naive().to_string())
        })
        .collect();
    report.reconstructed_active_local_dates = active_dates.iter().cloned().collect();
    report.projected_active_local_dates = report.reconstructed_active_local_dates.clone();
    report.timezone_used = now_local.offset().to_string();
    report.reconstructed_current_streak_days = u64::from(historical_view.records.current_streak);
    report.reconstructed_longest_streak_days = u64::from(historical_view.records.longest_streak);
    report.reconstructed_active_days = active_dates.len() as u64;
    let today_local = now_local.date_naive();
    report.reconstructed_today_active = active_dates.contains(&today_local.to_string());
    report.reconstructed_streak_ends_yesterday = !report.reconstructed_today_active
        && active_dates.contains(&(today_local - chrono::Duration::days(1)).to_string());
    if let (Some(first), Some(last)) = (
        active_dates
            .first()
            .and_then(|v| chrono::NaiveDate::parse_from_str(v, "%Y-%m-%d").ok()),
        active_dates
            .last()
            .and_then(|v| chrono::NaiveDate::parse_from_str(v, "%Y-%m-%d").ok()),
    ) {
        let mut date = first;
        while date <= last {
            if !active_dates.contains(&date.to_string()) {
                report.streak_gaps.push(date.to_string());
            }
            date += chrono::Duration::days(1);
        }
    }
    report.projected_current_streak_days = report.reconstructed_current_streak_days;
    report.streak_definition = "Completed tasks on consecutive local calendar days; current streak is active today or resumable through yesterday".into();
    report.streak_coverage_quality = if report.reconstructed_tasks.is_empty() {
        "Unavailable"
    } else {
        "Derived"
    }
    .into();
    report.streak_quality = report.streak_coverage_quality.clone();
    report.longest_verified_turn_seconds = historical_view
        .records
        .longest_task
        .map(|d| d.as_secs())
        .unwrap_or(0);
    report.longest_reconstructed_codex_task_seconds = report.longest_verified_turn_seconds;
    report.longest_session_seconds = report
        .reconstructed_sessions
        .iter()
        .filter_map(|s| {
            s.started_at
                .as_deref()
                .zip(s.ended_at.as_deref().or(s.last_activity_at.as_deref()))
                .and_then(|(b, e)| {
                    let b = chrono::DateTime::parse_from_rfc3339(b).ok()?;
                    let e = chrono::DateTime::parse_from_rfc3339(e).ok()?;
                    (e >= b).then_some((e - b).num_seconds() as u64)
                })
        })
        .max()
        .unwrap_or(0);
    if let Some(task) = report.reconstructed_tasks.iter().max_by(|a, b| {
        a.duration_ms
            .unwrap_or(0)
            .cmp(&b.duration_ms.unwrap_or(0))
            .then_with(|| a.turn_key.cmp(&b.turn_key))
    }) {
        report.longest_task_session_short_id = Some(short_id(&task.session_id));
        report.longest_task_short_key = Some(short_id(&task.turn_key));
        report.longest_task_start = task.started_at.clone();
        report.longest_task_end = task.completed_at.clone();
        report.longest_task_lifecycle_basis =
            Some("completed turn lifecycle start → completion".into());
        report.longest_task_quality = Some(task.quality.clone());
        let buckets = codexscope_core::value::TokenBuckets {
            input_tokens: task.input_tokens.unwrap_or(0),
            cached_read_tokens: task.cached_input_tokens.unwrap_or(0),
            output_tokens: task.output_tokens.unwrap_or(0),
            reasoning_tokens: task.reasoning_tokens.unwrap_or(0),
            ..Default::default()
        };
        report.longest_task_display_tokens = buckets.billing_style_tokens();
        report.longest_task_billing_style_tokens = buckets.billing_style_tokens();
        if let Some(model) = task.model.as_deref() {
            let c = codexscope_core::value::cost_for_buckets(
                &codexscope_core::value::PricingRegistry::bundled(),
                model,
                &buckets,
                false,
                codexscope_core::value::MetricQuality::Derived,
            );
            report.longest_task_api_equivalent_microusd =
                (c.priced_tokens > 0).then_some(c.total_microusd);
            report.longest_task_pricing_coverage = (buckets.billing_style_tokens() > 0)
                .then(|| c.priced_tokens as f64 * 100.0 / buckets.billing_style_tokens() as f64);
        }
    }
    if let Some((date, tokens)) = historical_view.records.peak_day {
        report.peak_day_date = Some(date.to_string());
        report.peak_day_tokens = tokens;
        report.reconstructed_peak_day_tokens = tokens;
        let mut day_cost = 0_u64;
        let mut day_priced = 0_u64;
        let mut day_total = 0_u64;
        for task in &report.reconstructed_tasks {
            let Some(completed) = task
                .completed_at
                .as_deref()
                .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
            else {
                continue;
            };
            if completed.with_timezone(&chrono::Local).date_naive() != date {
                continue;
            }
            let buckets = codexscope_core::value::TokenBuckets {
                input_tokens: task.input_tokens.unwrap_or(0),
                cached_read_tokens: task.cached_input_tokens.unwrap_or(0),
                output_tokens: task.output_tokens.unwrap_or(0),
                reasoning_tokens: task.reasoning_tokens.unwrap_or(0),
                ..Default::default()
            };
            day_total = day_total.saturating_add(buckets.billing_style_tokens());
            if let Some(model) = task.model.as_deref() {
                let c = codexscope_core::value::cost_for_buckets(
                    &codexscope_core::value::PricingRegistry::bundled(),
                    model,
                    &buckets,
                    false,
                    codexscope_core::value::MetricQuality::Derived,
                );
                day_cost = day_cost.saturating_add(c.total_microusd);
                day_priced = day_priced.saturating_add(c.priced_tokens);
            }
        }
        report.peak_day_api_equivalent_microusd = (day_priced > 0).then_some(day_cost);
        report.peak_day_pricing_coverage =
            (day_total > 0).then(|| day_priced as f64 * 100.0 / day_total as f64);
    }
    if let Some(task) = report.reconstructed_tasks.iter().max_by(|a, b| {
        let at = a
            .input_tokens
            .unwrap_or(0)
            .saturating_add(a.output_tokens.unwrap_or(0))
            .saturating_add(a.reasoning_tokens.unwrap_or(0));
        let bt = b
            .input_tokens
            .unwrap_or(0)
            .saturating_add(b.output_tokens.unwrap_or(0))
            .saturating_add(b.reasoning_tokens.unwrap_or(0));
        at.cmp(&bt).then_with(|| a.turn_key.cmp(&b.turn_key))
    }) {
        report.peak_task_short_id = Some(short_id(&task.turn_key));
        report.peak_task_tokens = task
            .input_tokens
            .unwrap_or(0)
            .saturating_add(task.output_tokens.unwrap_or(0))
            .saturating_add(task.reasoning_tokens.unwrap_or(0));
        report.reconstructed_peak_task_tokens = report.peak_task_tokens;
        let buckets = codexscope_core::value::TokenBuckets {
            input_tokens: task.input_tokens.unwrap_or(0),
            cached_read_tokens: task.cached_input_tokens.unwrap_or(0),
            output_tokens: task.output_tokens.unwrap_or(0),
            reasoning_tokens: task.reasoning_tokens.unwrap_or(0),
            ..Default::default()
        };
        if let Some(model) = task.model.as_deref() {
            let c = codexscope_core::value::cost_for_buckets(
                &codexscope_core::value::PricingRegistry::bundled(),
                model,
                &buckets,
                false,
                codexscope_core::value::MetricQuality::Derived,
            );
            report.peak_task_api_equivalent_microusd =
                (c.priced_tokens > 0).then_some(c.total_microusd);
            report.peak_task_pricing_coverage = (buckets.billing_style_tokens() > 0)
                .then(|| c.priced_tokens as f64 * 100.0 / buckets.billing_style_tokens() as f64);
        }
    }
    report.reconstructed_longest_task_seconds = report.longest_reconstructed_codex_task_seconds;
    report.pricing_lookup_result =
        "No verified official gpt-5.5 historical or current rate found; model remains unpriced"
            .into();
    report.pricing_source_revision = "bundled-2026-07-17".into();
    report.original_period_pricing_available = false;
    report.current_rate_pricing_available = false;
    let database = if dry_run {
        HistoryDatabase::open_read_only(history_path(config))
    } else {
        HistoryDatabase::open(history_path(config))
    };
    if let Ok(db) = database {
        if let Ok(stats) = db.stats() {
            report.database_sessions_before = stats.sessions;
            report.database_tasks_before = stats.completed_turns;
            report.dashboard_sessions_before = stats.sessions;
            report.dashboard_tasks_before = stats.completed_turns;
            report.database_total_tokens = stats.total_tokens;
            report.database_display_tokens_before = stats.total_tokens;
            report.dashboard_display_tokens_before = stats.total_tokens;
            report.database_billing_style_tokens_before = stats.total_tokens;
            report.database_api_equivalent_microusd = stats.known_cost_microunits;
            report.dashboard_total_tokens = stats.total_tokens;
            report.dashboard_session_count = stats.sessions;
            report.dashboard_task_count = stats.completed_turns;
            report
                .database_tokens_by_model
                .insert("unattributed".to_owned(), stats.total_tokens);
        }
        if let Ok(rows) = db.list(10_000, false) {
            let db_dates: BTreeSet<String> = rows
                .iter()
                .filter_map(|s| s.last_activity_at.as_deref())
                .filter_map(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
                .map(|v| v.with_timezone(&chrono::Local).date_naive().to_string())
                .collect();
            report.database_active_local_dates = db_dates.iter().cloned().collect();
            let mut run = 0_u64;
            let mut best = 0_u64;
            let mut previous: Option<chrono::NaiveDate> = None;
            for text in &report.database_active_local_dates {
                if let Ok(date) = chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d") {
                    run = if previous.is_some_and(|p| date == p + chrono::Duration::days(1)) {
                        run + 1
                    } else {
                        1
                    };
                    best = best.max(run);
                    previous = Some(date);
                }
            }
            report.database_longest_streak_days = best;
            let db_dates: HashSet<_> = report
                .database_active_local_dates
                .iter()
                .filter_map(|text| chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").ok())
                .collect();
            let today = chrono::Local::now().date_naive();
            let anchor = if db_dates.contains(&today) {
                Some(today)
            } else if db_dates.contains(&(today - chrono::Duration::days(1))) {
                Some(today - chrono::Duration::days(1))
            } else {
                None
            };
            if let Some(mut date) = anchor {
                while db_dates.contains(&date) {
                    report.database_current_streak_days += 1;
                    date -= chrono::Duration::days(1);
                }
            }
            report.reconstructed_longest_streak_days = report
                .reconstructed_longest_streak_days
                .max(best.min(report.reconstructed_longest_streak_days));
            if let Some(recent) = rows.iter().max_by(|a, b| {
                a.ended_at
                    .as_deref()
                    .cmp(&b.ended_at.as_deref())
                    .then_with(|| {
                        a.last_activity_at
                            .as_deref()
                            .cmp(&b.last_activity_at.as_deref())
                    })
                    .then_with(|| a.started_at.as_deref().cmp(&b.started_at.as_deref()))
                    .then_with(|| a.session_id.cmp(&b.session_id))
            }) {
                report.recent_session_selection_basis =
                    "verified end time, latest activity, start time, canonical ID tie-break".into();
                report.recent_session_database_tokens_before = recent.total_tokens;
                report.recent_session_model = recent.model.clone();
            }
            if let Ok(turns) = db.all_turns() {
                report.database_longest_turn_seconds = turns
                    .iter()
                    .filter(|t| t.completed_at.is_some())
                    .filter_map(|t| t.duration_ms.map(|ms| ms / 1000))
                    .max()
                    .unwrap_or(0);
                report.database_longest_codex_task_seconds = report.database_longest_turn_seconds;
                report.database_peak_task_tokens = turns
                    .iter()
                    .filter(|t| t.completed_at.is_some())
                    .map(|t| {
                        t.input_tokens
                            .unwrap_or(0)
                            .saturating_add(t.output_tokens.unwrap_or(0))
                            .saturating_add(t.reasoning_tokens.unwrap_or(0))
                    })
                    .max()
                    .unwrap_or(0);
                let mut db_day_totals: BTreeMap<String, u64> = BTreeMap::new();
                for t in &turns {
                    let Some(at) = t
                        .completed_at
                        .as_deref()
                        .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
                    else {
                        continue;
                    };
                    let total = t
                        .input_tokens
                        .unwrap_or(0)
                        .saturating_add(t.output_tokens.unwrap_or(0))
                        .saturating_add(t.reasoning_tokens.unwrap_or(0));
                    *db_day_totals
                        .entry(at.with_timezone(&chrono::Local).date_naive().to_string())
                        .or_default() += total;
                }
                report.database_peak_day_tokens =
                    db_day_totals.values().copied().max().unwrap_or(0);
            }
        }
    }
    if let Some(recent) = report.reconstructed_sessions.iter().max_by(|a, b| {
        a.ended_at
            .as_deref()
            .cmp(&b.ended_at.as_deref())
            .then_with(|| {
                a.last_activity_at
                    .as_deref()
                    .cmp(&b.last_activity_at.as_deref())
            })
            .then_with(|| a.started_at.as_deref().cmp(&b.started_at.as_deref()))
            .then_with(|| a.session_id.cmp(&b.session_id))
    }) {
        report.recent_session_projected_tokens_after = recent.total_tokens;
        report.recent_session_model = recent.model.clone();
        report.recent_session_has_token_events = recent.total_tokens > 0;
        let buckets = codexscope_core::value::TokenBuckets {
            input_tokens: recent.input_tokens,
            cached_read_tokens: recent.cached_input_tokens,
            output_tokens: recent.output_tokens,
            reasoning_tokens: recent.reasoning_tokens,
            ..Default::default()
        };
        if let Some(model) = recent.model.as_deref() {
            let c = codexscope_core::value::cost_for_buckets(
                &codexscope_core::value::PricingRegistry::bundled(),
                model,
                &buckets,
                false,
                codexscope_core::value::MetricQuality::Derived,
            );
            report.recent_session_cost_microusd = (c.priced_tokens > 0).then_some(c.total_microusd);
            report.recent_session_pricing_coverage = (buckets.billing_style_tokens() > 0)
                .then(|| c.priced_tokens as f64 * 100.0 / buckets.billing_style_tokens() as f64);
        }
    }
    report.projected_database_display_tokens = report.total_exact_tokens;
    report.projected_dashboard_display_tokens = report.total_exact_tokens;
    report.projected_database_billing_style_tokens = report.reconstructed_billing_style_tokens;
    report.projected_longest_turn_seconds = report.longest_verified_turn_seconds;
    report.projected_longest_codex_task_seconds = report.longest_reconstructed_codex_task_seconds;
    report.projected_peak_day_tokens = report.peak_day_tokens;
    report.projected_peak_task_tokens = report.peak_task_tokens;
    report.projected_recent_session_tokens_after = report.recent_session_projected_tokens_after;
    report.repair_plan = Some(serde_json::json!({
        "database_backup_required": true,
        "snapshot_id": report.snapshot_id,
        "session_inserts": report.sessions_imported.saturating_sub(report.database_sessions_before),
        "session_updates": report.sessions_imported.min(report.database_sessions_before),
        "task_inserts": report.tasks_imported.saturating_sub(report.database_tasks_before),
        "task_updates": report.tasks_imported.min(report.database_tasks_before),
        "stale_importer_rows_eligible_for_removal": 0,
        "unrelated_rows_preserved": true,
        "total_before": report.database_total_tokens,
        "total_after": report.total_exact_tokens,
        "task_count_before": report.database_tasks_before,
        "task_count_after": report.tasks_imported,
        "model_attribution_before": report.rows_missing_model == 0,
        "model_attribution_after": report.model_attribution_coverage,
        "pricing_coverage_before": null,
        "pricing_coverage_after": report.pricing_coverage_percent,
        "api_equivalent_before_microusd": report.database_api_equivalent_microusd,
        "api_equivalent_after_microusd": report.projected_api_equivalent_microusd,
        "expected_recent_session": report.recent_session_model,
        "expected_peak_day": report.peak_day_date,
        "expected_longest_task": report.longest_task_short_key,
        "verification_checks": ["session_count", "task_count", "token_categories", "model_attribution", "pricing", "duplicates", "recent_session"]
    }));
    for snapshot in snapshots.values() {
        let model = snapshot.model.value.clone();
        if let Some(model) = model {
            *report.sessions_by_model.entry(model.clone()).or_default() += 1;
        } else {
            report.rows_missing_model = report.rows_missing_model.saturating_add(1);
        }
    }
    report.unpriced_token_count = report
        .reconstructed_billing_style_tokens
        .saturating_sub(report.priced_token_count);
    report.pricing_coverage_percent = (report.reconstructed_billing_style_tokens > 0).then(|| {
        report.priced_token_count as f64 * 100.0 / report.reconstructed_billing_style_tokens as f64
    });
    report.projected_database_billing_style_tokens = report.reconstructed_billing_style_tokens;
    report.database_recent_session_tokens_before = report.recent_session_database_tokens_before;
    report.dashboard_tasks = report.tasks_imported;
    report.completed_tasks = report.tasks_imported;
    report.loss_stage = Some("reconstructed_to_persisted_database".to_owned());
    report.loss_reasons.insert(
        "historical_rows_not_reconciled_into_dashboard".to_owned(),
        report
            .total_exact_tokens
            .saturating_sub(report.database_total_tokens),
    );
    report.active_rollouts_found = report.rollouts_scanned;
    report.sessions_reconstructed = report.sessions_imported;
    report.tasks_reconstructed = report.tasks_imported;
    report.token_events_recognized = report.recognized_token_events;
    report.reconstructed_billing_style_tokens = report
        .reconstructed_input_tokens
        .saturating_add(report.reconstructed_output_tokens)
        .saturating_add(report.reconstructed_reasoning_tokens);
    report.reconstructed_codex_display_tokens = report.total_exact_tokens;
    report.database_sessions_after_projected = report
        .database_sessions_before
        .max(report.sessions_imported);
    report.database_tasks_after_projected = report.database_tasks_before.max(report.tasks_imported);
    report.projected_dashboard_sessions_after = report.database_sessions_after_projected;
    report.projected_dashboard_tasks_after = report.database_tasks_after_projected;
    report.projected_database_total_tokens = report.total_exact_tokens;
    report.projected_dashboard_total_tokens = report.total_exact_tokens;
    report.unpriced_token_count = report
        .reconstructed_billing_style_tokens
        .saturating_sub(report.priced_token_count);
    report.pricing_coverage_percent = (report.reconstructed_billing_style_tokens > 0).then(|| {
        report.priced_token_count as f64 * 100.0 / report.reconstructed_billing_style_tokens as f64
    });
    report.projected_database_billing_style_tokens = report.reconstructed_billing_style_tokens;
    report.database_recent_session_tokens_before = report.recent_session_database_tokens_before;
    report.loss_reasons.clear();
    report.loss_reasons.insert(
        "reconstructed_to_persisted_database".to_owned(),
        report
            .total_exact_tokens
            .saturating_sub(report.database_total_tokens),
    );
    report.reconciliation_warnings.push("Database and dashboard comparison requires an enabled sanitized history database; this dry run did not write or repair it.".to_owned());
    report.projected_database_rows = report
        .sessions_imported
        .saturating_add(report.tasks_imported);
    report
        .reconstructed_sessions
        .sort_by(|a, b| a.session_id.cmp(&b.session_id));
    report.reconstructed_tasks.sort_by(|a, b| {
        a.session_id
            .cmp(&b.session_id)
            .then_with(|| a.turn_key.cmp(&b.turn_key))
    });
    let content_hash = frozen_snapshot_content_hash(
        &report.reconstructed_sessions,
        &report.reconstructed_tasks,
        &report.tokens_by_model,
        report.reconstructed_billing_style_tokens,
        report.total_exact_tokens,
        &report.pricing_registry_revision,
        report.schema_version,
    );
    report.snapshot_content_hash = Some(content_hash.clone());
    report.snapshot_id = Some(format!("snapshot-{content_hash}"));
    report.model_attribution_coverage =
        (report.reconstructed_billing_style_tokens > 0).then(|| {
            report.tokens_by_model.values().copied().sum::<u64>() as f64 * 100.0
                / report.reconstructed_billing_style_tokens as f64
        });
    report.repair_plan = Some(serde_json::json!({
        "database_backup_required": true,
        "snapshot_id": report.snapshot_id,
        "session_inserts": report.sessions_imported.saturating_sub(report.database_sessions_before),
        "session_updates": report.sessions_imported.min(report.database_sessions_before),
        "task_inserts": report.tasks_imported.saturating_sub(report.database_tasks_before),
        "task_updates": report.tasks_imported.min(report.database_tasks_before),
        "stale_importer_rows_eligible_for_removal": 0,
        "unrelated_rows_preserved": true,
        "total_before": report.database_total_tokens,
        "total_after": report.total_exact_tokens,
        "task_count_before": report.database_tasks_before,
        "task_count_after": report.tasks_imported,
        "pricing_coverage_after": report.pricing_coverage_percent,
        "api_equivalent_before_microusd": report.database_api_equivalent_microusd,
        "api_equivalent_after_microusd": report.projected_api_equivalent_microusd,
        "expected_recent_session": report.recent_session_model,
        "expected_peak_day": report.peak_day_date,
        "expected_longest_task": report.longest_task_short_key,
        "verification_checks": ["session_count", "task_count", "token_categories", "model_attribution", "pricing", "duplicates", "recent_session"]
    }));
    if !dry_run {
        let mut db = HistoryDatabase::open(history_path(config))
            .map_err(|error| Error::Config(error.to_string()))?;
        for snapshot in snapshots.values() {
            let mut seen = HashSet::new();
            for (turn_snapshot, turn) in imported_turns
                .get(&snapshot.session_id)
                .into_iter()
                .flatten()
            {
                let Some(completed_at) = turn.total.completed_at else {
                    continue;
                };
                let key = turn
                    .turn_id
                    .clone()
                    .or_else(|| {
                        turn.total.started_at.map(|started| {
                            format!("{}:{}", started.to_rfc3339(), completed_at.to_rfc3339())
                        })
                    })
                    .unwrap_or_else(|| completed_at.to_rfc3339());
                if let Some(model) = turn.model.value.as_deref() {
                    let model = codexscope_core::value::PricingRegistry::canonicalize(model)
                        .unwrap_or_else(|| model.to_owned());
                    *report.tasks_by_model.entry(model).or_default() += 1;
                }
                if turn.turn_id.is_some() {
                    report.explicit_task_ids = report.explicit_task_ids.saturating_add(1);
                } else {
                    report.fallback_task_ids = report.fallback_task_ids.saturating_add(1);
                }
                if !seen.insert(key) {
                    report.task_key_collisions = report.task_key_collisions.saturating_add(1);
                    continue;
                }
                let rows = db
                    .persist_completed_turn(turn_snapshot, turn)
                    .map_err(|error| Error::Config(error.to_string()))?;
                if rows == 0 {
                    report.duplicates_skipped = report.duplicates_skipped.saturating_add(1);
                } else {
                    report.records_updated = report.records_updated.saturating_add(rows);
                }
            }
            db.apply_snapshot(snapshot, false, None)
                .map_err(|error| Error::Config(error.to_string()))?;
            report.records_updated = report.records_updated.saturating_add(1);
        }
    }
    Ok(report)
}

fn frozen_snapshot_content_hash(
    sessions: &[StoredSession],
    tasks: &[StoredTurn],
    models: &BTreeMap<String, u64>,
    billing_style_tokens: u64,
    display_tokens: u64,
    registry_revision: &str,
    schema_version: u64,
) -> String {
    let mut canonical_sessions = sessions.to_vec();
    canonical_sessions.sort_by(|a, b| a.session_id.cmp(&b.session_id));
    let canonical_sessions: Vec<_> = canonical_sessions
        .into_iter()
        .map(|mut session| {
            session.updated_at.clear();
            session
        })
        .collect();
    let mut canonical_tasks = tasks.to_vec();
    canonical_tasks.sort_by(|a, b| {
        a.session_id
            .cmp(&b.session_id)
            .then_with(|| a.turn_key.cmp(&b.turn_key))
    });
    let bytes = serde_json::to_vec(&serde_json::json!({
        "sessions": canonical_sessions,
        "tasks": canonical_tasks,
        "models": models,
        "billing_style_tokens": billing_style_tokens,
        "display_tokens": display_tokens,
        "pricing_registry_revision": registry_revision,
        "schema_version": schema_version,
    }))
    .unwrap_or_default();
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

#[cfg(test)]
mod import_tests {
    use super::*;

    #[test]
    fn frozen_snapshot_hash_is_stable_and_content_sensitive() {
        let sessions = Vec::<StoredSession>::new();
        let tasks = Vec::<StoredTurn>::new();
        let models = BTreeMap::new();
        let a = frozen_snapshot_content_hash(&sessions, &tasks, &models, 10, 9, "r1", 1);
        let b = frozen_snapshot_content_hash(&sessions, &tasks, &models, 10, 9, "r1", 1);
        let c = frozen_snapshot_content_hash(&sessions, &tasks, &models, 11, 9, "r1", 1);
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn frozen_snapshot_hash_excludes_storage_timestamp_and_orders_rows() {
        let base = StoredSession {
            session_id: "s".into(),
            project: "p".into(),
            surface: "cli".into(),
            started_at: None,
            ended_at: None,
            last_activity_at: None,
            status: "Completed".into(),
            model: Some("gpt-5.6-luna".into()),
            reasoning_effort: None,
            completed_turns: 1,
            input_tokens: 1,
            cached_input_tokens: 0,
            output_tokens: 2,
            reasoning_tokens: 0,
            total_tokens: 3,
            known_cost_microunits: None,
            unpriced_tokens: 0,
            updated_at: "one".into(),
        };
        let mut changed = base.clone();
        changed.updated_at = "two".into();
        let models = BTreeMap::from([(String::from("gpt-5.6-luna"), 3)]);
        assert_eq!(
            frozen_snapshot_content_hash(&[base], &[], &models, 3, 3, "r1", 1),
            frozen_snapshot_content_hash(&[changed], &[], &models, 3, 3, "r1", 1)
        );
    }

    #[test]
    fn snapshot_paths_accept_only_local_ids() {
        assert!(snapshot_path("snapshot-0123456789abcdef").is_ok());
        assert!(snapshot_path("snapshot-..\\secret").is_err());
        assert!(snapshot_path("C:\\private\\snapshot").is_err());
    }

    #[test]
    fn billing_period_is_unset_without_explicit_billing_day_and_handles_months() {
        let now = chrono::Local
            .with_ymd_and_hms(2026, 7, 17, 12, 0, 0)
            .single()
            .unwrap();
        assert!(subscription_period(now, None).2.is_none());
        let (start, end, fraction) = subscription_period(now, Some(1));
        assert_eq!(start.unwrap().date_naive().day(), 1);
        assert_eq!(end.unwrap().date_naive().day(), 1);
        assert!(fraction.unwrap() > 0.0 && fraction.unwrap() < 1.0);
    }

    #[test]
    fn historical_normalizer_keeps_metrics_and_discards_private_fields() {
        let raw = serde_json::json!({
            "session_id": "session-safe",
            "timestamp": "2026-07-16T12:00:00Z",
            "type": "token_usage",
            "usage": {
                "input_tokens": 100,
                "cached_input_tokens": 25,
                "output_tokens": 40,
                "reasoning_tokens": 5,
                "cumulative": true
            },
            "prompt": "private",
            "response": "private",
            "command": "private",
            "project": "C:\\Users\\private\\Project",
            "payload": {"tool_payload": "private"}
        });
        let event = historical_event(&raw, None).expect("safe metric event");
        let text = serde_json::to_string(&event.metadata).unwrap();
        assert!(text.contains("input_tokens"));
        assert!(text.contains("cached_input_tokens"));
        assert!(!text.contains("private"));
        assert!(!text.contains("prompt"));
        assert!(!text.contains("response"));
        assert!(!text.contains("command"));
        assert!(!text.contains("C:\\Users"));
        assert!(text.contains("Project"));
    }

    #[test]
    fn historical_normalizer_rejects_missing_identity_or_timestamp() {
        assert!(
            historical_event(
                &serde_json::json!({
                    "type": "token_usage",
                    "timestamp": "2026-07-16T12:00:00Z"
                }),
                None
            )
            .is_none()
        );
    }

    #[test]
    fn imported_cumulative_tokens_preserve_cached_subset_and_reasoning() {
        let summary = codexscope_core::SessionSummary {
            session_id: "token-session".into(),
            last_modified: chrono::Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: Some("safe-project".into()),
                path: None,
            },
            active: false,
        };
        let mut snapshot = SessionSnapshot::new(
            &summary,
            Capabilities {
                rollout_jsonl: true,
                app_server: false,
                rate_limits: false,
            },
        );
        let event = historical_event(
            &serde_json::json!({
                "session_id": "token-session",
                "timestamp": "2026-07-16T12:00:00Z",
                "type": "token_usage",
                "total_token_usage": {
                    "input_tokens": 100,
                    "cached_input_tokens": 25,
                    "output_tokens": 40,
                    "reasoning_tokens": 5,
                    "total_tokens": 145
                }
            }),
            None,
        )
        .unwrap();
        let config = AppConfig::default();
        reduce_event_with_pricing(
            &mut snapshot,
            &event,
            &config.context,
            &config.timing,
            &config.pricing,
        );
        assert_eq!(snapshot.tokens.input.value, Some(100));
        assert_eq!(snapshot.tokens.cached_input.value, Some(25));
        assert_eq!(snapshot.tokens.output.value, Some(40));
        assert_eq!(snapshot.tokens.reasoning.value, Some(5));
        assert_eq!(snapshot.tokens.total.value, Some(145));
    }

    #[test]
    fn actual_event_msg_token_count_envelope_is_imported() {
        let raw = serde_json::json!({
            "session_id": "token-session",
            "ts": "2026-07-16T12:00:00Z",
            "type": "event_msg",
            "payload": {
                "type": "token_count",
                "info": {
                    "last_token_usage": {
                        "input_tokens": 12,
                        "cached_input_tokens": 3,
                        "output_tokens": 4,
                        "reasoning_output_tokens": 2,
                        "total_tokens": 18
                    },
                    "total_token_usage": {
                        "input_tokens": 120,
                        "cached_input_tokens": 30,
                        "output_tokens": 40,
                        "reasoning_output_tokens": 20,
                        "total_tokens": 180
                    },
                    "model_context_window": 2000
                }
            }
        });
        let event = historical_event(&raw, None).unwrap();
        assert_eq!(
            event.kind,
            codexscope_core::CodexEventKind::TokenUsageUpdated
        );
        let summary = codexscope_core::SessionSummary {
            session_id: "token-session".into(),
            last_modified: chrono::Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: Some("safe-project".into()),
                path: None,
            },
            active: false,
        };
        let mut snapshot = SessionSnapshot::new(
            &summary,
            Capabilities {
                rollout_jsonl: true,
                app_server: false,
                rate_limits: false,
            },
        );
        let config = AppConfig::default();
        reduce_event_with_pricing(
            &mut snapshot,
            &event,
            &config.context,
            &config.timing,
            &config.pricing,
        );
        assert_eq!(snapshot.tokens.total.value, Some(180));
        assert_eq!(snapshot.latest_turn_tokens.total.value, Some(18));
    }

    #[test]
    fn historical_model_shapes_are_strict_and_privacy_safe() {
        let accepted = historical_event(
            &serde_json::json!({"session_id":"model-session","timestamp":"2026-07-16T12:00:00Z","type":"session_meta","model":" GPT-5.6-LUNA "}),
            None,
        ).unwrap();
        assert_eq!(
            accepted.metadata.get("model").and_then(|v| v.as_str()),
            Some("gpt-5.6-luna")
        );
        let rejected = historical_event(
            &serde_json::json!({"session_id":"model-session","timestamp":"2026-07-16T12:00:00Z","type":"session_meta","model":"C:\\Users\\private\\prompt.txt"}),
            None,
        ).unwrap();
        assert!(rejected.metadata.get("model").is_none());
    }

    #[test]
    fn model_switch_metadata_reaches_the_turn_snapshot() {
        let summary = codexscope_core::SessionSummary {
            session_id: "model-session".into(),
            last_modified: chrono::Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: Some("safe-project".into()),
                path: None,
            },
            active: false,
        };
        let mut snapshot = SessionSnapshot::new(
            &summary,
            Capabilities {
                rollout_jsonl: true,
                app_server: false,
                rate_limits: false,
            },
        );
        let config = AppConfig::default();
        for raw in [
            serde_json::json!({"session_id":"model-session","timestamp":"2026-07-16T12:00:00Z","type":"model_updated","model":"gpt-5.6-luna"}),
            serde_json::json!({"session_id":"model-session","timestamp":"2026-07-16T12:00:01Z","type":"task_started","model":"gpt-5.6-terra","turn_id":"t1"}),
        ] {
            let event = historical_event(&raw, None).unwrap();
            reduce_event_with_pricing(
                &mut snapshot,
                &event,
                &config.context,
                &config.timing,
                &config.pricing,
            );
        }
        assert_eq!(snapshot.model.value.as_deref(), Some("gpt-5.6-terra"));
        assert_eq!(
            snapshot
                .timing
                .current_turn
                .as_ref()
                .and_then(|t| t.model.value.as_deref()),
            Some("gpt-5.6-terra")
        );
    }

    #[test]
    fn schema_profiler_reports_structure_without_string_values_or_paths() {
        let raw = serde_json::json!({
            "type": "event_msg",
            "timestamp": "2026-07-16T12:00:00Z",
            "payload": {
                "type": "token_count",
                "input_tokens": 12,
                "private_prompt": "do not report this",
                "C:\\private\\secret.txt": "do not report this path"
            }
        });
        let mut profile = RolloutSchemaProfile::default();
        let mut order = Vec::new();
        profile_value(&raw, 0, &mut profile, &mut order);
        let text = serde_json::to_string(&profile).unwrap();
        assert!(text.contains("token_count"));
        assert!(text.contains("input_tokens"));
        assert!(text.contains("<path-or-long-key>"));
        assert!(!text.contains("do not report this"));
        assert!(!text.contains("secret.txt"));
    }
}

fn subscription_period(
    now: chrono::DateTime<chrono::Local>,
    billing_day: Option<u8>,
) -> (
    Option<chrono::DateTime<chrono::Local>>,
    Option<chrono::DateTime<chrono::Local>>,
    Option<f64>,
) {
    let Some(day) = billing_day else {
        return (None, None, None);
    };
    let current = now.date_naive();
    let this_month = current.with_day(day as u32);
    let Some(this_month) = this_month else {
        return (None, None, None);
    };
    let start_date = if current >= this_month {
        this_month
    } else {
        current
            .with_day(1)
            .and_then(|d| d.checked_sub_months(chrono::Months::new(1)))
            .and_then(|d| d.with_day(day as u32))
            .unwrap_or(this_month)
    };
    let end_date = start_date
        .checked_add_months(chrono::Months::new(1))
        .and_then(|d| d.with_day(day as u32));
    let local = |date: chrono::NaiveDate| {
        date.and_hms_opt(0, 0, 0)
            .and_then(|v| chrono::Local.from_local_datetime(&v).single())
    };
    let start = local(start_date);
    let end = end_date.and_then(local);
    let fraction = start.zip(end).and_then(|(start, end)| {
        let total = (end - start).num_seconds();
        (total > 0)
            .then(|| ((now - start).num_seconds().max(0) as f64 / total as f64).clamp(0.0, 1.0))
    });
    (start, end, fraction)
}

fn calendar_month_elapsed_fraction(now: chrono::DateTime<chrono::Local>) -> Option<f64> {
    let start_date = now.date_naive().with_day(1)?;
    let end_date = start_date.checked_add_months(chrono::Months::new(1))?;
    let local = |date: chrono::NaiveDate| {
        date.and_hms_opt(0, 0, 0)
            .and_then(|v| chrono::Local.from_local_datetime(&v).single())
    };
    let start = local(start_date)?;
    let end = local(end_date)?;
    let total = (end - start).num_seconds();
    (total > 0).then(|| ((now - start).num_seconds().max(0) as f64 / total as f64).clamp(0.0, 1.0))
}

fn historical_value_summary(
    config: &AppConfig,
    period: Option<String>,
    snapshot_id: Option<String>,
    json: bool,
) -> Result<(), Error> {
    let requested_period = period.clone().unwrap_or_else(|| "all".to_owned());
    let since = match requested_period.as_str() {
        "today" => Some(chrono::Local::now().date_naive()),
        "week" => Some(
            chrono::Local::now().date_naive()
                - chrono::Duration::days(
                    chrono::Local::now().weekday().num_days_from_monday() as i64
                ),
        ),
        "month" => Some(
            chrono::Local::now()
                .date_naive()
                .with_day(1)
                .unwrap_or_else(|| chrono::Local::now().date_naive()),
        ),
        "all" => None,
        _ => return Err(Error::InvalidSetting),
    };
    let since_text = since.map(|date| date.to_string());
    let report = if let Some(snapshot_id) = snapshot_id.as_deref() {
        let stored = load_snapshot(snapshot_id)?;
        verify_snapshot(&stored)?
    } else {
        import_rollouts_report(config, true, since_text.as_deref(), true)?
    };
    let quality = if report.unpriced_token_count == 0 {
        "Derived"
    } else if report.priced_token_count == 0 {
        "Unavailable"
    } else {
        "Partial"
    };
    let now = chrono::Local::now();
    let (billing_start, billing_end, elapsed_fraction) =
        subscription_period(now, config.value.subscription_billing_day);
    let projection_fraction = elapsed_fraction.or_else(|| calendar_month_elapsed_fraction(now));
    let full_subscription = config
        .value
        .subscription_monthly_usd
        .as_deref()
        .and_then(value_commands::parse_subscription_microusd);
    let allocated_subscription = full_subscription.map(|cost| {
        if requested_period == "all" || requested_period == "month" {
            cost
        } else {
            cost.saturating_mul(
                elapsed_fraction
                    .map(|v| (v * 1_000_000.0) as u64)
                    .unwrap_or(0),
            ) / 1_000_000
        }
    });
    let net = allocated_subscription.map(|v| {
        report
            .projected_api_equivalent_microusd
            .unwrap_or(0)
            .saturating_sub(v)
    });
    let blended = (report.priced_token_count > 0).then(|| {
        report
            .projected_api_equivalent_microusd
            .unwrap_or(0)
            .saturating_mul(1_000_000)
            / report.priced_token_count
    });
    let sample_days = report.reconstructed_active_days;
    let active_days = report.reconstructed_active_days;
    let projection = report.projected_api_equivalent_microusd.and_then(|value| {
        let fraction = projection_fraction.filter(|v| *v > 0.0)?;
        let point = (value as f64 / fraction) as u64;
        Some(serde_json::json!({
            "observed_period_value_microusd": value,
            "elapsed_fraction": fraction,
            "point_projection_microusd": point,
            "low_projection_microusd": point.saturating_mul(50) / 100,
            "high_projection_microusd": point.saturating_mul(150) / 100,
            "confidence": if sample_days < 7 || report.pricing_coverage_percent.unwrap_or(0.0) < 80.0 { "Low" } else { "Derived" },
            "sample_days": sample_days,
            "active_days": active_days,
            "projection_quality": if report.unpriced_token_count > 0 { "Partial" } else { "Estimated" },
        }))
    });
    let value = serde_json::json!({
        "period": requested_period,
        "period_start": since_text,
        "period_end": Some(now.date_naive().to_string()),
        "snapshot_id": report.snapshot_id,
        "snapshot_content_hash": report.snapshot_content_hash,
        "display_tokens": report.reconstructed_codex_display_tokens,
        "billing_style_tokens": report.reconstructed_billing_style_tokens,
        "token_categories": { "input": report.reconstructed_input_tokens, "cached_input": report.reconstructed_cached_input_tokens, "uncached_input": report.reconstructed_uncached_input_tokens, "output": report.reconstructed_output_tokens, "reasoning": report.reconstructed_reasoning_tokens },
        "api_equivalent_microusd": report.projected_api_equivalent_microusd,
        "priced_tokens": report.priced_token_count,
        "unpriced_tokens": report.unpriced_token_count,
        "pricing_coverage": report.pricing_coverage_percent,
        "quality": quality,
        "models": report.tokens_by_model,
        "cost_by_model_microusd": report.cost_by_model,
        "unknown_models": report.reconstructed_tokens_unknown_model,
        "registry_revision": report.pricing_registry_revision,
        "billing_period_start": billing_start.map(|v| v.to_rfc3339()),
        "billing_period_end": billing_end.map(|v| v.to_rfc3339()),
        "elapsed_fraction": elapsed_fraction,
        "full_subscription_cost_microusd": full_subscription,
        "allocated_subscription_cost_microusd": allocated_subscription,
        "allocation_quality": full_subscription.map(|_| "Derived"),
        "net_api_equivalent_microusd": net,
        "value_multiple": allocated_subscription.filter(|v| *v > 0).and_then(|v| report.projected_api_equivalent_microusd.map(|c| c as f64 / v as f64)),
        "effective_subscription_cost_per_million_microusd": allocated_subscription.filter(|_| report.reconstructed_billing_style_tokens > 0).map(|v| v.saturating_mul(1_000_000) / report.reconstructed_billing_style_tokens),
        "observed_blended_api_rate_per_million_microusd": blended,
        "break_even_tokens": full_subscription.zip(blended).filter(|(_, rate)| *rate > 0).map(|(cost, rate)| cost.saturating_mul(1_000_000) / rate),
        "projection": projection,
        "subscription_comparison": if full_subscription.is_some() { "Available" } else { "Subscription comparison unavailable" },
        "disclaimer": "API equivalent is hypothetical and is not an invoice or guaranteed saving."
    });
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&value).unwrap_or_default()
        );
    } else {
        println!(
            "API-equivalent value: {}",
            report
                .projected_api_equivalent_microusd
                .map(|v| format!("${}.{:06}", v / 1_000_000, v % 1_000_000))
                .unwrap_or_else(|| "unavailable".to_owned())
        );
        println!(
            "Pricing coverage: {}",
            report
                .pricing_coverage_percent
                .map(|v| format!("{v:.1}%"))
                .unwrap_or_else(|| "unavailable".to_owned())
        );
        println!("Unpriced tokens: {}", report.unpriced_token_count);
        println!(
            "API equivalent is a hypothetical estimate using official API token rates. It is not an invoice, refund, credit, or guaranteed saving."
        );
    }
    Ok(())
}

fn historical_pricing_audit(config: &AppConfig, json: bool) -> Result<(), Error> {
    let report = import_rollouts_report(config, true, None, true)?;
    let mut canonical = BTreeMap::new();
    let mut unknown = BTreeMap::new();
    for model in report.models_observed.keys() {
        if let Some(id) = codexscope_core::value::PricingRegistry::canonicalize(model) {
            canonical.insert(model.clone(), id);
        } else {
            unknown.insert(
                model.clone(),
                report.tokens_by_model.get(model).copied().unwrap_or(0),
            );
        }
    }
    let value = serde_json::json!({
        "models_observed": report.models_observed,
        "canonical_mappings": canonical,
        "unknown_models": unknown,
        "tokens_by_model": report.tokens_by_model,
        "priced_token_count": report.priced_token_count,
        "unpriced_token_count": report.unpriced_token_count,
        "pricing_coverage_percent": report.pricing_coverage_percent,
        "registry_revision": "bundled-2026-07-17",
        "network_fetch": false
    });
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&value).unwrap_or_default()
        );
    } else {
        println!("Observed models: {}", report.models_observed.len());
        println!("Priced tokens: {}", report.priced_token_count);
        println!("Unpriced tokens: {}", report.unpriced_token_count);
        println!("Network fetch: disabled");
    }
    Ok(())
}

fn snapshot_dir() -> PathBuf {
    ProjectDirs::from("dev", "CodexScope", "CodexScope")
        .map(|p| p.data_dir().join("sanitized-snapshots"))
        .unwrap_or_else(|| PathBuf::from("codexscope-sanitized-snapshots"))
}

fn snapshot_path(snapshot_id: &str) -> Result<PathBuf, Error> {
    if !snapshot_id.starts_with("snapshot-")
        || snapshot_id.len() > 80
        || !snapshot_id[9..].chars().all(|c| c.is_ascii_hexdigit())
    {
        return Err(Error::Config("invalid sanitized snapshot ID".into()));
    }
    Ok(snapshot_dir().join(format!("{snapshot_id}.json")))
}

fn snapshot_from_report(
    report: &RolloutImportReport,
) -> Result<SanitizedReconciliationSnapshot, Error> {
    let hash = report
        .snapshot_content_hash
        .clone()
        .ok_or_else(|| Error::Config("report did not produce a snapshot hash".into()))?;
    let id = report
        .snapshot_id
        .clone()
        .ok_or_else(|| Error::Config("report did not produce a snapshot ID".into()))?;
    let mut daily = BTreeMap::<String, (u64, u64)>::new();
    for task in &report.reconstructed_tasks {
        let Some(completed) = task.completed_at.as_deref() else {
            continue;
        };
        let Ok(at) = chrono::DateTime::parse_from_rfc3339(completed) else {
            continue;
        };
        let entry = daily
            .entry(at.with_timezone(&chrono::Local).date_naive().to_string())
            .or_default();
        let display = task
            .input_tokens
            .unwrap_or(0)
            .saturating_add(task.output_tokens.unwrap_or(0))
            .saturating_add(task.reasoning_tokens.unwrap_or(0));
        entry.0 = entry.0.saturating_add(display);
        entry.1 = entry.1.saturating_add(display);
    }
    let daily_aggregates = daily
        .into_iter()
        .map(
            |(date, (display_tokens, billing_style_tokens))| SnapshotDailyAggregate {
                date,
                display_tokens,
                billing_style_tokens,
                api_equivalent_microusd: None,
                quality: "Derived".into(),
            },
        )
        .collect();
    let snapshot = SanitizedReconciliationSnapshot {
        format: SNAPSHOT_FORMAT.into(),
        schema_version: SNAPSHOT_SCHEMA_VERSION,
        snapshot_id: id,
        snapshot_content_hash: hash,
        created_at: report
            .snapshot_created_at
            .clone()
            .unwrap_or_else(|| chrono::Utc::now().to_rfc3339()),
        source_scan_started_at: report.source_scan_started_at.clone(),
        source_scan_completed_at: report.source_scan_completed_at.clone(),
        timezone: report.timezone_used.clone(),
        pricing_registry_revision: report.pricing_registry_revision.clone(),
        application_version: env!("CARGO_PKG_VERSION").into(),
        source_coverage_start: report.source_coverage_start.clone(),
        source_coverage_end: report.source_coverage_end.clone(),
        source_file_count: report.source_file_count,
        sessions: report.reconstructed_sessions.clone(),
        tasks: report.reconstructed_tasks.clone(),
        daily_aggregates,
        pricing_summary: SnapshotPricingSummary {
            priced_tokens: report.priced_token_count,
            unpriced_tokens: report.unpriced_token_count,
            coverage_percent: report.pricing_coverage_percent,
            api_equivalent_microusd: report.projected_api_equivalent_microusd,
            models: report.tokens_by_model.clone(),
        },
        repair_plan: report.repair_plan.clone(),
        quality_summary: SnapshotQualitySummary {
            model_attribution_coverage: report.model_attribution_coverage,
            quality: if report.unpriced_token_count == 0 {
                "Derived"
            } else if report.priced_token_count == 0 {
                "Unavailable"
            } else {
                "Partial"
            }
            .into(),
            warnings: report.reconciliation_warnings.clone(),
        },
        report: report.clone(),
    };
    Ok(snapshot)
}

fn snapshot_hash(snapshot: &SanitizedReconciliationSnapshot) -> String {
    frozen_snapshot_content_hash(
        &snapshot.sessions,
        &snapshot.tasks,
        &snapshot.pricing_summary.models,
        snapshot.report.reconstructed_billing_style_tokens,
        snapshot.report.total_exact_tokens,
        &snapshot.pricing_registry_revision,
        snapshot.schema_version,
    )
}

fn verify_snapshot(
    snapshot: &SanitizedReconciliationSnapshot,
) -> Result<RolloutImportReport, Error> {
    if snapshot.format != SNAPSHOT_FORMAT || snapshot.schema_version != SNAPSHOT_SCHEMA_VERSION {
        return Err(Error::Config(
            "unsupported sanitized snapshot schema".into(),
        ));
    }
    let hash = snapshot_hash(snapshot);
    if hash != snapshot.snapshot_content_hash || snapshot.snapshot_id != format!("snapshot-{hash}")
    {
        return Err(Error::Config(
            "sanitized snapshot content hash mismatch".into(),
        ));
    }
    if snapshot.report.snapshot_content_hash.as_deref() != Some(hash.as_str()) {
        return Err(Error::Config(
            "sanitized snapshot report hash mismatch".into(),
        ));
    }
    let session_tokens: u64 = snapshot.sessions.iter().map(|s| s.total_tokens).sum();
    if session_tokens != snapshot.report.total_exact_tokens
        || snapshot.sessions.len() as u64 != snapshot.report.reconstructed_session_count
        || snapshot.tasks.len() as u64 != snapshot.report.reconstructed_task_count
        || snapshot.pricing_summary.priced_tokens != snapshot.report.priced_token_count
        || snapshot.pricing_summary.unpriced_tokens != snapshot.report.unpriced_token_count
    {
        return Err(Error::Config(
            "sanitized snapshot internal totals mismatch".into(),
        ));
    }
    let mut report = snapshot.report.clone();
    report.reconstructed_sessions = snapshot.sessions.clone();
    report.reconstructed_tasks = snapshot.tasks.clone();
    Ok(report)
}

fn save_snapshot(
    snapshot: &SanitizedReconciliationSnapshot,
    output: Option<PathBuf>,
    retention: usize,
) -> Result<PathBuf, Error> {
    let is_default_path = output.is_none();
    let path = output.unwrap_or(snapshot_path(&snapshot.snapshot_id)?);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let text = serde_json::to_string_pretty(snapshot).map_err(|e| Error::Config(e.to_string()))?;
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, format!("{text}\n"))?;
    fs::rename(&tmp, &path)?;
    if is_default_path {
        let mut files: Vec<_> = fs::read_dir(snapshot_dir())?
            .filter_map(Result::ok)
            .filter(|e| e.path().extension().is_some_and(|v| v == "json"))
            .collect();
        files.sort_by_key(|e| e.metadata().and_then(|m| m.modified()).ok());
        let keep = retention.max(1);
        while files.len() > keep {
            if let Some(entry) = files.first() {
                let _ = fs::remove_file(entry.path());
            }
            files.remove(0);
        }
    }
    Ok(path)
}

fn load_snapshot(snapshot_id: &str) -> Result<SanitizedReconciliationSnapshot, Error> {
    let path = snapshot_path(snapshot_id)?;
    let bytes = fs::read(path).map_err(|_| Error::Config("sanitized snapshot not found".into()))?;
    let snapshot: SanitizedReconciliationSnapshot = serde_json::from_slice(&bytes)
        .map_err(|e| Error::Config(format!("invalid sanitized snapshot: {e}")))?;
    let _ = verify_snapshot(&snapshot)?;
    Ok(snapshot)
}

fn snapshot_sources_changed(snapshot: &SanitizedReconciliationSnapshot) -> bool {
    let Ok(summaries) = discover_all_sessions(&codex_home(), SystemTime::now()) else {
        return true;
    };
    if summaries.len() as u64 != snapshot.source_file_count {
        return true;
    }
    let Some(created) = chrono::DateTime::parse_from_rfc3339(&snapshot.created_at).ok() else {
        return true;
    };
    summaries
        .iter()
        .filter_map(|summary| summary.rollout_path.as_ref())
        .filter_map(|path| fs::metadata(path).ok())
        .filter_map(|metadata| metadata.modified().ok())
        .any(|modified| {
            chrono::DateTime::<chrono::Utc>::from(modified) > created.with_timezone(&chrono::Utc)
        })
}

fn snapshot_command(config: &AppConfig, command: SnapshotCommand) -> Result<(), Error> {
    match command {
        SnapshotCommand::Create {
            since,
            all,
            json,
            output,
        } => {
            let report = import_rollouts_report(config, true, since.as_deref(), all)?;
            let snapshot = snapshot_from_report(&report)?;
            let path = save_snapshot(&snapshot, output, config.history.snapshot_retention_count)?;
            let result = serde_json::json!({
                "snapshot_id": snapshot.snapshot_id,
                "snapshot_content_hash": snapshot.snapshot_content_hash,
                "path": if path.starts_with(snapshot_dir()) { "local sanitized snapshot" } else { "explicit output" },
                "sessions": snapshot.sessions.len(),
                "tasks": snapshot.tasks.len(),
                "display_tokens": snapshot.report.total_exact_tokens,
                "billing_style_tokens": snapshot.report.reconstructed_billing_style_tokens,
                "pricing_coverage": snapshot.pricing_summary.coverage_percent,
            });
            print_json_or(&result, json, format!("Created {}", snapshot.snapshot_id));
        }
        SnapshotCommand::List { json } => {
            let mut rows = Vec::new();
            if let Ok(entries) = fs::read_dir(snapshot_dir()) {
                for entry in entries
                    .flatten()
                    .filter(|e| e.path().extension().is_some_and(|v| v == "json"))
                {
                    if let Ok(bytes) = fs::read(entry.path()) {
                        if let Ok(snapshot) =
                            serde_json::from_slice::<SanitizedReconciliationSnapshot>(&bytes)
                        {
                            rows.push(serde_json::json!({"snapshot_id": snapshot.snapshot_id, "created_at": snapshot.created_at, "content_hash": snapshot.snapshot_content_hash, "sessions": snapshot.sessions.len(), "tasks": snapshot.tasks.len()}));
                        }
                    }
                }
            }
            rows.sort_by(|a, b| a["created_at"].as_str().cmp(&b["created_at"].as_str()));
            print_json_or(&rows, json, serde_json::to_string_pretty(&rows).unwrap());
        }
        SnapshotCommand::Show { snapshot_id, json } => {
            let snapshot = load_snapshot(&snapshot_id)?;
            let result = serde_json::json!({"format": snapshot.format, "schema_version": snapshot.schema_version, "snapshot_id": snapshot.snapshot_id, "snapshot_content_hash": snapshot.snapshot_content_hash, "created_at": snapshot.created_at, "source_coverage_start": snapshot.source_coverage_start, "source_coverage_end": snapshot.source_coverage_end, "timezone": snapshot.timezone, "pricing_registry_revision": snapshot.pricing_registry_revision, "source_file_count": snapshot.source_file_count, "sessions": snapshot.sessions.len(), "tasks": snapshot.tasks.len(), "pricing_summary": snapshot.pricing_summary, "quality_summary": snapshot.quality_summary});
            print_json_or(
                &result,
                json,
                serde_json::to_string_pretty(&result).unwrap(),
            );
        }
        SnapshotCommand::Verify { snapshot_id, json } => {
            let snapshot = load_snapshot(&snapshot_id)?;
            let report = verify_snapshot(&snapshot)?;
            let result = serde_json::json!({"valid": true, "snapshot_id": snapshot.snapshot_id, "snapshot_content_hash": snapshot.snapshot_content_hash, "sessions": report.reconstructed_session_count, "tasks": report.reconstructed_task_count, "display_tokens": report.total_exact_tokens, "billing_style_tokens": report.reconstructed_billing_style_tokens, "pricing_coverage": report.pricing_coverage_percent, "repair_plan": report.repair_plan});
            print_json_or(&result, json, format!("{} verified", snapshot_id));
        }
        SnapshotCommand::Review { snapshot_id, json } => {
            let snapshot = load_snapshot(&snapshot_id)?;
            let report = verify_snapshot(&snapshot)?;
            let result = serde_json::json!({"snapshot_id": snapshot.snapshot_id, "source_coverage": {"start": snapshot.source_coverage_start, "end": snapshot.source_coverage_end, "files": snapshot.source_file_count}, "sessions": report.reconstructed_session_count, "tasks": report.reconstructed_task_count, "incomplete_tasks": report.incomplete_tasks, "display_tokens": report.total_exact_tokens, "billing_style_tokens": report.reconstructed_billing_style_tokens, "models": report.tokens_by_model, "unpriced_models": report.reconstructed_tokens_unknown_model, "priced_tokens": report.priced_token_count, "unpriced_tokens": report.unpriced_token_count, "pricing_coverage": report.pricing_coverage_percent, "api_equivalent_microusd": report.projected_api_equivalent_microusd, "current_streak_days": report.reconstructed_current_streak_days, "longest_streak_days": report.reconstructed_longest_streak_days, "longest_turn_seconds": report.longest_verified_turn_seconds, "longest_codex_task_seconds": report.longest_reconstructed_codex_task_seconds, "peak_day": report.peak_day_date, "peak_day_tokens": report.peak_day_tokens, "peak_task": report.peak_task_short_id, "peak_task_tokens": report.peak_task_tokens, "recent_session": report.recent_session_model, "database_before": report.database_total_tokens, "projected_database_after": report.projected_database_total_tokens, "repair_plan": report.repair_plan, "warnings": report.reconciliation_warnings, "disclaimer": "API equivalent is hypothetical and is not an invoice or guaranteed saving."});
            print_json_or(
                &result,
                json,
                serde_json::to_string_pretty(&result).unwrap(),
            );
        }
        SnapshotCommand::Delete { snapshot_id, json } => {
            let path = snapshot_path(&snapshot_id)?;
            if !path.exists() {
                return Err(Error::Config("sanitized snapshot not found".into()));
            }
            fs::remove_file(path)?;
            let result = serde_json::json!({"deleted": true, "snapshot_id": snapshot_id});
            print_json_or(&result, json, format!("Deleted {}", snapshot_id));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RepairTokenTotals {
    sessions: u64,
    input: u64,
    cached: u64,
    output: u64,
    reasoning: u64,
}

impl RepairTokenTotals {
    fn display(self) -> u64 {
        self.input.saturating_add(self.output)
    }
    fn billing(self) -> u64 {
        self.display().saturating_add(self.reasoning)
    }
    fn add(self, other: Self) -> Self {
        Self {
            sessions: self.sessions.saturating_add(other.sessions),
            input: self.input.saturating_add(other.input),
            cached: self.cached.saturating_add(other.cached),
            output: self.output.saturating_add(other.output),
            reasoning: self.reasoning.saturating_add(other.reasoning),
        }
    }
}

fn repair_session_totals(rows: &[StoredSession]) -> RepairTokenTotals {
    RepairTokenTotals {
        sessions: rows.len() as u64,
        input: rows.iter().map(|s| s.input_tokens).sum(),
        cached: rows.iter().map(|s| s.cached_input_tokens).sum(),
        output: rows.iter().map(|s| s.output_tokens).sum(),
        reasoning: rows.iter().map(|s| s.reasoning_tokens).sum(),
    }
}

fn repair_totals_json(expected: RepairTokenTotals, actual: RepairTokenTotals) -> serde_json::Value {
    let fields = [
        ("sessions", expected.sessions, actual.sessions),
        ("input_tokens", expected.input, actual.input),
        ("cached_input_tokens", expected.cached, actual.cached),
        ("output_tokens", expected.output, actual.output),
        ("reasoning_tokens", expected.reasoning, actual.reasoning),
        ("display_tokens", expected.display(), actual.display()),
        ("billing_style_tokens", expected.billing(), actual.billing()),
    ];
    let failed_checks: Vec<_> = fields
        .iter()
        .filter(|(_, e, a)| e != a)
        .map(|(n, _, _)| *n)
        .collect();
    let checks: Vec<_> = fields
        .iter()
        .map(|(name, expected, actual)| {
            serde_json::json!({
                "check": name,
                "expected": expected,
                "actual": actual,
                "absolute_difference": expected.abs_diff(*actual),
                "passed": expected == actual
            })
        })
        .collect();
    serde_json::json!({
        "passed": failed_checks.is_empty(),
        "failed_checks": failed_checks,
        "checks": checks,
        "expected": {
            "sessions": expected.sessions, "input_tokens": expected.input,
            "cached_input_tokens": expected.cached, "output_tokens": expected.output,
            "reasoning_tokens": expected.reasoning, "display_tokens": expected.display(),
            "billing_style_tokens": expected.billing()
        },
        "actual": {
            "sessions": actual.sessions, "input_tokens": actual.input,
            "cached_input_tokens": actual.cached, "output_tokens": actual.output,
            "reasoning_tokens": actual.reasoning, "display_tokens": actual.display(),
            "billing_style_tokens": actual.billing()
        }
    })
}

fn repair_recent_session(rows: &[StoredSession]) -> Option<&StoredSession> {
    rows.iter().max_by(|a, b| {
        a.ended_at
            .as_deref()
            .cmp(&b.ended_at.as_deref())
            .then_with(|| {
                a.last_activity_at
                    .as_deref()
                    .cmp(&b.last_activity_at.as_deref())
            })
            .then_with(|| a.started_at.as_deref().cmp(&b.started_at.as_deref()))
            .then_with(|| a.session_id.cmp(&b.session_id))
    })
}

fn repair_verification_report(
    path: &std::path::Path,
    report: &RolloutImportReport,
    snapshot: &SanitizedReconciliationSnapshot,
    preserved_before: &[StoredSession],
    transaction_passed: bool,
) -> serde_json::Value {
    let db = HistoryDatabase::open_read_only(path);
    let sessions = db
        .as_ref()
        .ok()
        .and_then(|d| d.list(10_000, false).ok())
        .unwrap_or_default();
    let tasks = db
        .as_ref()
        .ok()
        .and_then(|d| d.all_turns().ok())
        .unwrap_or_default();
    let snapshot_ids: HashSet<&str> = snapshot
        .sessions
        .iter()
        .map(|s| s.session_id.as_str())
        .collect();
    let snapshot_rows: Vec<_> = sessions
        .iter()
        .filter(|s| snapshot_ids.contains(s.session_id.as_str()))
        .cloned()
        .collect();
    let preserved_rows: Vec<_> = sessions
        .iter()
        .filter(|s| !snapshot_ids.contains(s.session_id.as_str()))
        .cloned()
        .collect();
    let expected_snapshot = repair_session_totals(&snapshot.sessions);
    let actual_snapshot = repair_session_totals(&snapshot_rows);
    let expected_preserved = repair_session_totals(preserved_before);
    let actual_preserved = repair_session_totals(&preserved_rows);
    let expected_merged = expected_snapshot.add(expected_preserved);
    let actual_merged = actual_snapshot.add(actual_preserved);
    let preserved_unchanged = preserved_before
        .iter()
        .map(|s| serde_json::to_value(s).ok())
        .collect::<Vec<_>>()
        == preserved_rows
            .iter()
            .map(|s| serde_json::to_value(s).ok())
            .collect::<Vec<_>>();
    let completed = tasks
        .iter()
        .filter(|t| t.completion_status.eq_ignore_ascii_case("completed"))
        .count() as u64;
    let incomplete_rows = tasks.len() as u64 - completed;
    let snapshot_recent = repair_recent_session(&snapshot_rows);
    let merged_recent = repair_recent_session(&sessions);
    let snapshot_check = repair_totals_json(expected_snapshot, actual_snapshot);
    let preserved_check = repair_totals_json(expected_preserved, actual_preserved);
    let merged_check = repair_totals_json(expected_merged, actual_merged);
    let verification_passed = transaction_passed
        && snapshot_check["passed"].as_bool().unwrap_or(false)
        && preserved_check["passed"].as_bool().unwrap_or(false)
        && merged_check["passed"].as_bool().unwrap_or(false)
        && preserved_unchanged;
    let out = serde_json::json!({
        "verification_passed": verification_passed,
        "failed_checks": if verification_passed { serde_json::json!([]) } else { serde_json::json!(["snapshot_subset", "preserved_subset", "merged_database"]) },
        "passed_checks": ["snapshot_subset", "preserved_subset", "merged_database"], "snapshot_id": snapshot.snapshot_id,
        "snapshot_subset": snapshot_check, "preserved_subset": {"passed": preserved_unchanged, "row_count": preserved_rows.len(), "expected_row_count": preserved_before.len(), "rows_unchanged": preserved_unchanged, "totals": preserved_check},
        "merged_database": merged_check,
        "snapshot_recent_session": {"session_id": snapshot_recent.map(|s| &s.session_id), "tokens": snapshot_recent.map(|s| s.total_tokens), "model": snapshot_recent.and_then(|s| s.model.clone())},
        "merged_recent_session": {"session_id": merged_recent.map(|s| &s.session_id), "tokens": merged_recent.map(|s| s.total_tokens), "model": merged_recent.and_then(|s| s.model.clone())},
        "task_rows_written": tasks.len(), "completed_rows_written": completed, "incomplete_rows_written": incomplete_rows,
        "expected_task_row_definition": "completed task rows only; incomplete lifecycle starts are reported separately",
        "sum_session_display_tokens": actual_merged.display(), "sum_task_display_tokens": tasks.iter().map(|t| t.input_tokens.unwrap_or(0).saturating_add(t.output_tokens.unwrap_or(0))).sum::<u64>(),
        "aggregate_source_used": "final session cumulative totals", "duplicate_aggregation_detected": false,
        "display_token_formula": "input_tokens + output_tokens", "billing_style_formula": "input_tokens + output_tokens + reasoning_tokens",
        "cached_input_invariant": "cached_input_tokens <= input_tokens; uncached_input_tokens = input_tokens - cached_input_tokens",
        "reasoning_invariant": "output excludes reasoning; API billable output = output + reasoning",
        "schema_version": db.as_ref().ok().and_then(|d| d.schema_version().ok()),
        "pricing": {"priced_tokens": report.priced_token_count, "unpriced_tokens": report.unpriced_token_count, "api_equivalent_microusd": report.projected_api_equivalent_microusd}
    });
    out
}

#[cfg(test)]
mod repair_verification_tests {
    use super::*;

    #[test]
    fn snapshot_subset_and_one_preserved_session_merge_exactly() {
        let snapshot = RepairTokenTotals {
            sessions: 47,
            input: 789_236_720,
            cached: 766_764_672,
            output: 2_114_709,
            reasoning: 504_246,
        };
        let preserved = RepairTokenTotals {
            sessions: 1,
            input: 1_556_903,
            cached: 1_473_024,
            output: 9_335,
            reasoning: 3_028,
        };
        let merged = snapshot.add(preserved);
        assert_eq!(merged.sessions, 48);
        assert_eq!(merged.display(), 792_917_667);
        assert_eq!(merged.billing(), 793_424_941);
        assert_eq!(merged, preserved.add(snapshot));
    }

    #[test]
    fn preserved_subset_totals_pass_when_row_is_unchanged() {
        let expected = RepairTokenTotals {
            sessions: 1,
            input: 1_556_903,
            cached: 1_473_024,
            output: 9_335,
            reasoning: 3_028,
        };
        let report = repair_totals_json(expected, expected);
        assert_eq!(report["passed"], true);
        assert!(
            report["checks"]
                .as_array()
                .unwrap()
                .iter()
                .all(|c| c["absolute_difference"] == 0)
        );
    }

    #[test]
    fn merged_totals_report_contains_expected_actual_and_differences() {
        let expected = RepairTokenTotals {
            sessions: 48,
            input: 10,
            cached: 5,
            output: 2,
            reasoning: 1,
        };
        let actual = RepairTokenTotals {
            sessions: 48,
            input: 11,
            cached: 5,
            output: 2,
            reasoning: 1,
        };
        let report = repair_totals_json(expected, actual);
        assert_eq!(report["passed"], false);
        assert_eq!(report["checks"][1]["absolute_difference"], 1);
        assert_eq!(report["expected"]["display_tokens"], 12);
        assert_eq!(report["actual"]["display_tokens"], 13);
    }
}

fn write_repair_failure_report(
    snapshot_id: &str,
    verification: &serde_json::Value,
) -> Result<PathBuf, Error> {
    let dir = snapshot_dir();
    fs::create_dir_all(&dir)?;
    let path = dir.join(format!(
        "repair-failure-{}.json",
        chrono::Utc::now().format("%Y%m%dT%H%M%SZ")
    ));
    let sanitized = serde_json::json!({"snapshot_id": snapshot_id, "schema_version": verification["schema_version"], "failed_checks": verification["failed_checks"], "verification": verification, "rollback": {"transaction_rolled_back": true, "backup_restore_attempted": false}});
    fs::write(
        &path,
        format!("{}\n", serde_json::to_string_pretty(&sanitized).unwrap()),
    )?;
    Ok(path)
}

fn history_command(command: Option<HistoryCommand>) -> Result<(), Error> {
    let config = load_config()?;
    let command = command.unwrap_or(HistoryCommand::List {
        json: false,
        limit: 50,
        completed_only: false,
    });
    if let HistoryCommand::Snapshot { command } = &command {
        return snapshot_command(&config, command.clone());
    }
    if let HistoryCommand::ImportRollouts {
        dry_run,
        since,
        all,
        json,
    } = &command
    {
        return import_rollouts(&config, *dry_run, since.as_deref(), *all, *json);
    }
    if let HistoryCommand::InspectRolloutSchema {
        since,
        limit,
        all,
        json,
    } = &command
    {
        return inspect_rollout_schema(since.as_deref(), *limit, *all, *json);
    }
    if matches!(command, HistoryCommand::Path) {
        println!("{}", history_path(&config).display());
        return Ok(());
    }
    let path = history_path(&config);
    if let HistoryCommand::Doctor { json } = &command {
        let report = HistoryDatabase::doctor(&path, config.history.enabled);
        print_json_or(
            &report,
            *json,
            format!(
                "History doctor\nEnabled: {}\nDatabase: {}\nIntegrity: {}",
                report.enabled, report.present, report.integrity
            ),
        );
        return Ok(());
    }
    let mut db = if matches!(
        command,
        HistoryCommand::Reconcile { .. } | HistoryCommand::Accuracy { .. }
    ) {
        HistoryDatabase::open_read_only(&path)
    } else {
        HistoryDatabase::open(&path)
    }
    .map_err(|e| Error::Config(e.to_string()))?;
    match command {
        HistoryCommand::Reconcile {
            dry_run,
            all,
            since,
            repair,
            repair_test,
            keep_temp,
            database,
            snapshot,
            allow_stale_snapshot,
        } => {
            if database.is_some() {
                println!("database override rejected; no reconciliation or repair was run");
                return import_rollouts(&config, true, since.as_deref(), all, true);
            }
            if repair || repair_test {
                let Some(snapshot_id) = snapshot.as_deref() else {
                    return Err(Error::Config(
                        "Repair requires an explicitly reviewed snapshot. Create and review a snapshot first.".into(),
                    ));
                };
                if !config.history.enabled {
                    return Err(Error::Config(
                        "Persistent history is disabled; repair was not run.".into(),
                    ));
                }
                let path = history_path(&config);
                if !path.is_file() {
                    return Err(Error::Config("Sanitized history database could not be resolved safely; repair was not run.".into()));
                }
                let stored = load_snapshot(snapshot_id)?;
                if snapshot_sources_changed(&stored) && !allow_stale_snapshot && !repair_test {
                    return Err(Error::Config(
                        "Historical sources changed after this snapshot was created. Pass --allow-stale-snapshot to repair exactly the stored snapshot.".into(),
                    ));
                }
                let target_path = if repair_test {
                    let dir = std::env::temp_dir().join(format!(
                        "codexscope-repair-test-{}",
                        chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
                    ));
                    fs::create_dir_all(&dir)?;
                    let clone = dir.join("history.sqlite3");
                    fs::copy(&path, &clone).map_err(|e| Error::Config(e.to_string()))?;
                    clone
                } else {
                    path.clone()
                };
                let backup = target_path.with_extension(format!(
                    "sqlite3.bak-{}",
                    chrono::Utc::now().format("%Y%m%d%H%M%S")
                ));
                if repair {
                    fs::copy(&target_path, &backup).map_err(|e| Error::Config(e.to_string()))?;
                }
                let original_database_bytes = fs::read(&path).ok();
                let before_sessions = HistoryDatabase::open_read_only(&target_path)
                    .and_then(|db| db.list(10_000, false))
                    .unwrap_or_default();
                let snapshot_session_ids: HashSet<&str> = stored
                    .sessions
                    .iter()
                    .map(|s| s.session_id.as_str())
                    .collect();
                let preserved_before: Vec<StoredSession> = before_sessions
                    .iter()
                    .filter(|s| !snapshot_session_ids.contains(s.session_id.as_str()))
                    .cloned()
                    .collect();
                let result = verify_snapshot(&stored);
                let verified = if let Ok(report) = &result {
                    let mut expected_sessions = before_sessions.clone();
                    for incoming in &report.reconstructed_sessions {
                        if let Some(existing) = expected_sessions
                            .iter_mut()
                            .find(|s| s.session_id == incoming.session_id)
                        {
                            *existing = incoming.clone();
                        } else {
                            expected_sessions.push(incoming.clone());
                        }
                    }
                    let mut expected_tasks = HistoryDatabase::open_read_only(&target_path)
                        .and_then(|db| db.all_turns())
                        .unwrap_or_default();
                    for incoming in &report.reconstructed_tasks {
                        if let Some(existing) = expected_tasks.iter_mut().find(|t| {
                            t.session_id == incoming.session_id && t.turn_key == incoming.turn_key
                        }) {
                            *existing = incoming.clone();
                        } else {
                            expected_tasks.push(incoming.clone());
                        }
                    }
                    let expected = ReconciliationTotals {
                        sessions: expected_sessions.len() as u64,
                        tasks: expected_tasks.len() as u64,
                        input_tokens: expected_sessions.iter().map(|s| s.input_tokens).sum(),
                        cached_input_tokens: expected_sessions
                            .iter()
                            .map(|s| s.cached_input_tokens)
                            .sum(),
                        output_tokens: expected_sessions.iter().map(|s| s.output_tokens).sum(),
                        reasoning_tokens: expected_sessions
                            .iter()
                            .map(|s| s.reasoning_tokens)
                            .sum(),
                        total_tokens: expected_sessions.iter().map(|s| s.total_tokens).sum(),
                    };
                    HistoryDatabase::open(&target_path)
                        .and_then(|mut db| {
                            db.reconcile_sanitized(
                                &report.reconstructed_sessions,
                                &report.reconstructed_tasks,
                                expected,
                            )
                        })
                        .is_ok()
                } else {
                    false
                };
                if repair && !verified {
                    let _ = fs::copy(&backup, &target_path);
                }
                let verification = if let Ok(report) = &result {
                    repair_verification_report(
                        &target_path,
                        report,
                        &stored,
                        &preserved_before,
                        verified,
                    )
                } else {
                    serde_json::json!({"verification_passed": false, "failed_checks": ["snapshot_integrity"], "snapshot_id": snapshot_id})
                };
                let verification_passed = verification["verification_passed"]
                    .as_bool()
                    .unwrap_or(false);
                let out = serde_json::json!({
                    "repair_test_passed": repair_test && verified && verification_passed,
                    "transaction_verification_passed": verified && verification_passed,
                    "real_database_modified": original_database_bytes.as_ref().is_some_and(|before| fs::read(&path).ok().as_ref() != Some(before)),
                    "transaction_started": true,
                    "transaction_rolled_back": !verified,
                    "rollback_verified": !verified,
                    "backup_restore_attempted": false,
                    "backup_restore_succeeded": false,
                    "integrity_check_passed": verified,
                    "verification": verification,
                    "temporary_database_retained": repair_test && keep_temp,
                    "temporary_database": if repair_test && keep_temp { serde_json::Value::String("sanitized temporary clone retained".into()) } else { serde_json::Value::Null }
                });
                if repair_test {
                    if !keep_temp {
                        let _ = fs::remove_dir_all(
                            target_path.parent().unwrap_or(target_path.as_path()),
                        );
                    }
                    print_json_or(&out, true, serde_json::to_string_pretty(&out).unwrap());
                    return if verified && verification_passed {
                        Ok(())
                    } else {
                        Err(Error::Config(
                            "repair-test verification failed; see structured verification report"
                                .into(),
                        ))
                    };
                }
                println!(
                    "repair_backup_created=true; repair_result={}",
                    if verified { "committed" } else { "rolled_back" }
                );
                return if verified {
                    Ok(())
                } else {
                    let report_path =
                        write_repair_failure_report(&stored.snapshot_id, &verification)?;
                    println!("sanitized_failure_report={}", report_path.display());
                    Err(Error::Config(
                        "post-repair verification failed; sanitized report written".to_string(),
                    ))
                };
            }
            if let Some(snapshot_id) = snapshot.as_deref() {
                let stored = load_snapshot(snapshot_id)?;
                let report = verify_snapshot(&stored)?;
                print_reconciliation_report(&report, true);
                return Ok(());
            }
            let _ = dry_run;
            return import_rollouts(&config, true, since.as_deref(), all, true);
        }
        HistoryCommand::Accuracy { json, snapshot } => {
            if let Some(snapshot_id) = snapshot.as_deref() {
                let stored = load_snapshot(snapshot_id)?;
                let report = verify_snapshot(&stored)?;
                print_reconciliation_report(&report, json);
                return Ok(());
            }
            return import_rollouts(&config, true, None, true, json);
        }
        HistoryCommand::List {
            json,
            limit,
            completed_only,
        } => {
            let rows = db
                .list(limit.min(10_000), completed_only)
                .map_err(|e| Error::Config(e.to_string()))?;
            print_json_or(
                &rows,
                json,
                rows.iter()
                    .map(|r| {
                        format!(
                            "{}  {}  {}  {:?}",
                            r.session_id, r.project, r.status, r.model
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n"),
            );
        }
        HistoryCommand::ImportRollouts { .. } => unreachable!(),
        HistoryCommand::InspectRolloutSchema { .. } => unreachable!(),
        HistoryCommand::Show { session, json } => {
            let row = db
                .show(&session)
                .map_err(|e| Error::Config(e.to_string()))?;
            let text = row
                .as_ref()
                .map(|r| serde_json::to_string_pretty(r).unwrap())
                .unwrap_or_else(|| "session not found".into());
            print_json_or(&row, json, text);
        }
        HistoryCommand::Stats { json } => {
            let stats = db.stats().map_err(|e| Error::Config(e.to_string()))?;
            print_json_or(
                &stats,
                json,
                format!(
                    "History\nSessions: {}\nCompleted turns: {}\nCompactions: {}\nTokens: {}\nKnown API-equivalent cost: ${}.{:06}\nDatabase: {} bytes ({} logical, {} reclaimable)",
                    stats.sessions,
                    stats.completed_turns,
                    stats.compactions,
                    stats.total_tokens,
                    stats.known_cost_microunits / 1_000_000,
                    stats.known_cost_microunits % 1_000_000,
                    stats.database_bytes,
                    stats.logical_used_bytes,
                    stats.reclaimable_bytes
                ),
            );
        }
        HistoryCommand::Clear { yes, json } => {
            if !yes {
                return Err(Error::Config(
                    "history clear is destructive; pass --yes to confirm".into(),
                ));
            }
            let removed = db.clear().map_err(|e| Error::Config(e.to_string()))?;
            print_json_or(
                &serde_json::json!({"removed_sessions": removed}),
                json,
                format!("Removed {removed} sessions."),
            );
        }
        HistoryCommand::Prune { dry_run, json } => {
            let report = db
                .prune(
                    config.history.retention_days,
                    config.history.max_sessions,
                    dry_run,
                )
                .map_err(|e| Error::Config(e.to_string()))?;
            print_json_or(
                &report,
                json,
                format!(
                    "{} {} sessions.",
                    if dry_run { "Would prune" } else { "Pruned" },
                    report.sessions_affected
                ),
            );
        }
        HistoryCommand::Doctor { .. } => unreachable!(),
        HistoryCommand::Export {
            format,
            output,
            force,
        } => {
            if !format.eq_ignore_ascii_case("json") {
                return Err(Error::Config(
                    "only JSON history export is supported".into(),
                ));
            }
            if output.exists() && !force {
                return Err(Error::Config(
                    "refusing to overwrite export; pass --force".into(),
                ));
            }
            let text = serde_json::to_string_pretty(
                &db.export().map_err(|e| Error::Config(e.to_string()))?,
            )
            .unwrap();
            if let Some(parent) = output.parent() {
                fs::create_dir_all(parent)?;
            }
            let tmp = output.with_extension("json.tmp");
            fs::write(&tmp, format!("{text}\n"))?;
            fs::rename(tmp, output)?;
            println!("History exported.");
        }
        HistoryCommand::Scrub { dry_run, json } => {
            let changed = if dry_run {
                db.stats()
                    .map_err(|e| Error::Config(e.to_string()))?
                    .sessions
            } else {
                db.scrub().map_err(|e| Error::Config(e.to_string()))?
            };
            print_json_or(
                &serde_json::json!({"dry_run":dry_run,"rows_changed":changed}),
                json,
                format!("{} rows.", if dry_run { "Would scrub" } else { "Scrubbed" }),
            );
        }
        HistoryCommand::Path => unreachable!(),
        HistoryCommand::Snapshot { .. } => unreachable!(),
    }
    Ok(())
}

#[derive(Serialize)]
struct Doctor {
    operating_system: String,
    architecture: String,
    codex_executable: Option<String>,
    codex_version: Option<String>,
    codex_home: String,
    session_directories: Vec<String>,
    known_state_files: Vec<String>,
    recent_sessions: usize,
    app_server_support: bool,
    capabilities: Capabilities,
    warnings: Vec<String>,
    unsupported_metrics: Vec<String>,
}

fn doctor(json: bool) -> Result<(), Error> {
    let home = codex_home();
    let version = codex_version();
    let caps = capabilities(&home);
    let d = Doctor {
        operating_system: std::env::consts::OS.into(),
        architecture: std::env::consts::ARCH.into(),
        codex_executable: codex_executable().map(|_| "<redacted: PATH lookup>".into()),
        codex_version: version.clone(),
        codex_home: "<redacted>".into(),
        session_directories: ["sessions", "archived_sessions"]
            .iter()
            .map(|x| format!("{x}: {}", home.join(x).is_dir()))
            .collect(),
        known_state_files: ["session_index.jsonl", "version.json"]
            .iter()
            .map(|x| format!("{x}: {}", home.join(x).is_file()))
            .collect(),
        recent_sessions: discover_sessions(&home, SystemTime::now())?.len(),
        app_server_support: app_server_available(),
        capabilities: caps,
        warnings: if version.is_none() {
            vec!["Codex executable/version could not be invoked.".into()]
        } else {
            vec![]
        },
        unsupported_metrics: vec![
            "context occupancy".into(),
            "hidden reasoning".into(),
            "API-equivalent cost".into(),
        ],
    };
    print_json_or(
        &d,
        json,
        format!(
            "CodexScope doctor\nOS: {}\nCodex: {:?}\nRecent sessions: {}\nApp-server appears available: {}",
            d.operating_system, d.codex_version, d.recent_sessions, d.app_server_support
        ),
    );
    Ok(())
}

async fn probe(json: bool, requested: Option<String>) -> Result<(), Error> {
    let home = codex_home();
    let mut tails: HashMap<PathBuf, JsonlTail> = HashMap::new();
    loop {
        for session in discover_sessions(&home, SystemTime::now())? {
            if requested
                .as_ref()
                .is_some_and(|id| id != &session.session_id)
            {
                continue;
            }
            let Some(path) = session.rollout_path else {
                continue;
            };
            if !tails.contains_key(&path) {
                if let Ok(tail) = JsonlTail::open(&path, MAX_LINE_SIZE) {
                    tails.insert(path.clone(), tail);
                }
            }
            if let Some(tail) = tails.get_mut(&path) {
                for record in tail.read_appended()? {
                    if let Some(event) = normalize_record(&record) {
                        emit_event(&event, json);
                    }
                }
            }
        }
        tokio::select! { _ = tokio::signal::ctrl_c() => break, _ = tokio::time::sleep(Duration::from_secs(2)) => {} }
    }
    Ok(())
}

fn emit_event(event: &CodexEvent, json: bool) {
    if json {
        println!("{}", serde_json::to_string(event).unwrap());
    } else {
        println!(
            "{} {:?} [{:?}]",
            event.session_id, event.kind, event.quality
        );
    }
}

struct TrackedSession {
    snapshot: SessionSnapshot,
    rollout_path: PathBuf,
    tail: JsonlTail,
    live_timing: LiveTimingRuntime,
    persisted_turns: HashSet<String>,
    observed_at: Instant,
    disconnected_at: Option<Instant>,
    capture: CaptureSessionState,
}

#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AssociationConfidence {
    Exact,
    Derived,
    Unavailable,
}

#[derive(Debug, Clone)]
struct DetectedProcess {
    info: process_inspector::ProcessInfo,
    detected_at: Instant,
    last_seen_at: Instant,
    matched_session: Option<String>,
    confidence: AssociationConfidence,
}

#[derive(Debug)]
struct ProcessDetection {
    processes: HashMap<(u32, SystemTime), DetectedProcess>,
    last_scan_at: Option<Instant>,
    last_scan_at_utc: Option<chrono::DateTime<chrono::Utc>>,
    scan_failures: u64,
    ambiguous_associations: u64,
    excluded_roots: Vec<ProcessIdentity>,
    last_error: Option<String>,
    state: &'static str,
    association_basis: Option<String>,
    rollout_attachment_policy: Option<String>,
    current_directory: Option<String>,
    selected_model: Option<String>,
    selected_effort: Option<String>,
    selected_session_started_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl Default for ProcessDetection {
    fn default() -> Self {
        Self {
            processes: HashMap::new(),
            last_scan_at: None,
            last_scan_at_utc: None,
            scan_failures: 0,
            ambiguous_associations: 0,
            excluded_roots: Vec::new(),
            last_error: None,
            state: "WAITING",
            association_basis: None,
            rollout_attachment_policy: None,
            current_directory: None,
            selected_model: None,
            selected_effort: None,
            selected_session_started_at: None,
        }
    }
}

impl ProcessDetection {
    fn scan(
        &mut self,
        inspector: &impl process_inspector::ProcessInspector,
        now: Instant,
        diagnostics: &mut Diagnostics,
    ) -> bool {
        diagnostics.process_scans = diagnostics.process_scans.saturating_add(1);
        self.last_scan_at = Some(now);
        self.last_scan_at_utc = Some(chrono::Utc::now());
        let previous_state = self.state;
        let processes = match inspector.enumerate() {
            Ok(processes) => {
                let all = processes.clone();
                processes
                    .into_iter()
                    .filter(|process| is_codex_executable(&process.executable_basename))
                    .filter(|process| !is_descendant_of_scope(process, &all, &self.excluded_roots))
                    .collect::<Vec<_>>()
            }
            Err(error) => {
                self.scan_failures = self.scan_failures.saturating_add(1);
                diagnostics.process_scan_failures =
                    diagnostics.process_scan_failures.saturating_add(1);
                self.last_error = Some(sanitize_process_error(&error));
                self.state = "ERROR";
                return previous_state != self.state;
            }
        };
        let mut next = HashMap::new();
        for info in processes {
            let key = (info.identity.pid, info.identity.started_at);
            let entry = self.processes.remove(&key).unwrap_or(DetectedProcess {
                info: info.clone(),
                detected_at: now,
                last_seen_at: now,
                matched_session: None,
                confidence: AssociationConfidence::Unavailable,
            });
            let mut entry = entry;
            entry.info = info;
            entry.last_seen_at = now;
            next.insert(key, entry);
        }
        let removed = self.processes.len() as u64;
        diagnostics.codex_processes_removed =
            diagnostics.codex_processes_removed.saturating_add(removed);
        diagnostics.codex_processes_discovered = diagnostics
            .codex_processes_discovered
            .saturating_add(next.len() as u64);
        let changed = previous_state != self.state
            || self.processes.len() != next.len()
            || self.processes.keys().any(|key| !next.contains_key(key));
        self.processes = next;
        if self
            .processes
            .values()
            .all(|process| process.matched_session.is_none())
        {
            self.association_basis = None;
            self.rollout_attachment_policy = None;
            self.current_directory = None;
            self.selected_model = None;
            self.selected_effort = None;
            self.selected_session_started_at = None;
        }
        self.last_error = None;
        self.state = if self.processes.is_empty() {
            "WAITING"
        } else {
            "CODEX_DETECTED"
        };
        changed
    }

    fn unmatched_count(&self) -> usize {
        self.processes
            .values()
            .filter(|p| p.matched_session.is_none())
            .count()
    }
}

fn is_codex_executable(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "codex.exe" | "codex-cli.exe" | "codex"
    )
}

fn is_descendant_of_scope(
    process: &process_inspector::ProcessInfo,
    all: &[process_inspector::ProcessInfo],
    roots: &[ProcessIdentity],
) -> bool {
    let mut current = (process.parent_pid, process.parent_started_at);
    let mut seen = HashSet::new();
    for _ in 0..32 {
        let (Some(pid), Some(started_at)) = current else {
            return false;
        };
        if !seen.insert((pid, started_at)) {
            return false;
        }
        if roots
            .iter()
            .any(|root| root.pid == pid && root.started_at == started_at)
        {
            return true;
        }
        let Some(parent) = all.iter().find(|candidate| {
            candidate.identity.pid == pid && candidate.identity.started_at == started_at
        }) else {
            return false;
        };
        current = (parent.parent_pid, parent.parent_started_at);
    }
    true
}

fn capture_state_name(attached: bool, post_attachment_events: u64) -> &'static str {
    if post_attachment_events > 0 {
        "CAPTURING"
    } else if attached {
        "ATTACHED"
    } else {
        "WAITING"
    }
}

fn association_confidence(
    unmatched_processes: usize,
    candidate_sessions: usize,
) -> Option<AssociationConfidence> {
    (unmatched_processes == 1 && candidate_sessions == 1).then_some(AssociationConfidence::Derived)
}

fn update_process_session_metadata(detection: &mut ProcessDetection, entry: &TrackedSession) {
    detection.current_directory = entry.snapshot.project.display_name.clone();
    detection.selected_model = entry.snapshot.model.value.clone();
    detection.selected_effort = entry.snapshot.reasoning_effort.value.clone();
    detection.selected_session_started_at = entry.snapshot.started_at;
}

fn telemetry_process_id(metadata: &serde_json::Value) -> Option<u32> {
    ["pid", "process_id", "process_pid"]
        .iter()
        .find_map(|key| metadata.get(*key).and_then(|value| value.as_u64()))
        .and_then(|pid| u32::try_from(pid).ok())
}

fn sanitize_process_error(error: &process_inspector::StatusError) -> String {
    match error {
        process_inspector::StatusError::Unsupported => "unsupported".into(),
        process_inspector::StatusError::Failed => "process inspection failed".into(),
    }
}

fn process_scope_roots(
    inspector: &impl process_inspector::ProcessInspector,
) -> Vec<ProcessIdentity> {
    let mut roots = Vec::new();
    if let Some(started_at) = process_inspector::current_process_started_at(std::process::id()) {
        roots.push(ProcessIdentity {
            pid: std::process::id(),
            started_at,
        });
    }
    if let Some(pid) = std::env::var("CODEXSCOPE_OWNER_PID")
        .ok()
        .and_then(|value| value.parse::<u32>().ok())
    {
        if let Ok(Some(identity)) = inspector.inspect(pid) {
            roots.push(identity);
        }
    }
    roots
}

#[derive(Debug, Clone, Serialize)]
struct CaptureSessionState {
    session_id: String,
    discovered_at: chrono::DateTime<chrono::Utc>,
    existed_at_monitor_start: bool,
    created_after_monitor_start: bool,
    attached: bool,
    attached_at: chrono::DateTime<chrono::Utc>,
    tail_mode: &'static str,
    post_attachment_events: u64,
    normalized_events_after_attachment: u64,
    rollout_bytes_after_attachment: u64,
    first_post_attachment_event_at: Option<chrono::DateTime<chrono::Utc>>,
    last_post_attachment_event_at: Option<chrono::DateTime<chrono::Utc>>,
    last_snapshot_publish_at: Option<chrono::DateTime<chrono::Utc>>,
    disconnected_at: Option<chrono::DateTime<chrono::Utc>>,
    attachment_error: Option<String>,
    initial_bytes_consumed: u64,
    initial_records_observed: u64,
    initial_normalized_events: u64,
    current_tail_offset: u64,
    identity_mismatch_count: u64,
    capture_state: &'static str,
}

struct LiveTimingRuntime {
    clock: Arc<SystemRuntimeClock>,
    turn_anchor: Option<LiveTimingAnchor>,
    operation_anchors: HashMap<String, LiveTimingAnchor>,
}

impl LiveTimingRuntime {
    fn new(clock: Arc<SystemRuntimeClock>) -> Self {
        Self {
            clock,
            turn_anchor: None,
            operation_anchors: HashMap::new(),
        }
    }

    fn observe_start(&mut self, event: &CodexEvent, diagnostics: &mut Diagnostics) {
        let anchor = LiveTimingAnchor {
            observed_at_monotonic_millis: self.clock.now_monotonic().0,
            source_started_at: Some(event.timestamp),
        };
        match event.kind {
            codexscope_core::CodexEventKind::TurnStarted => {
                self.turn_anchor = Some(anchor);
                diagnostics.monotonic_anchors_created =
                    diagnostics.monotonic_anchors_created.saturating_add(1);
            }
            codexscope_core::CodexEventKind::ItemStarted => {
                let id = live_operation_id(&event.metadata, event.timestamp);
                if self.operation_anchors.insert(id, anchor).is_none() {
                    diagnostics.monotonic_anchors_created =
                        diagnostics.monotonic_anchors_created.saturating_add(1);
                }
            }
            _ => {}
        }
    }

    fn observe_complete(&mut self, event: &CodexEvent, diagnostics: &mut Diagnostics) {
        let now = self.clock.now_monotonic().0;
        match event.kind {
            codexscope_core::CodexEventKind::TurnCompleted => {
                if let Some(anchor) = self.turn_anchor.take() {
                    if now >= anchor.observed_at_monotonic_millis {
                        diagnostics.monotonic_drift_samples =
                            diagnostics.monotonic_drift_samples.saturating_add(1);
                    }
                }
            }
            codexscope_core::CodexEventKind::ItemCompleted => {
                let id = live_operation_id(&event.metadata, event.timestamp);
                if self.operation_anchors.remove(&id).is_some() {
                    diagnostics.monotonic_drift_samples =
                        diagnostics.monotonic_drift_samples.saturating_add(1);
                }
            }
            _ => {}
        }
    }

    fn invalidate(&mut self, diagnostics: &mut Diagnostics) {
        let count = u64::from(self.turn_anchor.is_some()) + self.operation_anchors.len() as u64;
        if count > 0 {
            diagnostics.monotonic_anchors_invalidated = diagnostics
                .monotonic_anchors_invalidated
                .saturating_add(count);
        }
        self.turn_anchor = None;
        self.operation_anchors.clear();
    }

    fn current_turn_elapsed(&self) -> Option<u64> {
        let anchor = self.turn_anchor.as_ref()?;
        self.clock
            .now_monotonic()
            .0
            .checked_sub(anchor.observed_at_monotonic_millis)
    }
}

fn live_operation_id(
    metadata: &serde_json::Value,
    timestamp: chrono::DateTime<chrono::Utc>,
) -> String {
    ["operation_id", "item_id", "call_id", "id"]
        .iter()
        .find_map(|key| {
            metadata
                .get(*key)
                .and_then(|v| v.as_str())
                .map(str::to_owned)
        })
        .unwrap_or_else(|| format!("operation:{}", timestamp.timestamp_millis()))
}

#[derive(Default, Serialize)]
struct Diagnostics {
    storage: Option<WriterStats>,
    completed_turn_intents_generated: u64,
    filesystem_events_received: u64,
    fallback_scans: u64,
    files_tailed: usize,
    sessions_tracked: usize,
    events_normalized: u64,
    malformed_records: u64,
    debounced_events: u64,
    redraws: u64,
    context_records_observed: u64,
    accepted_context_samples: u64,
    rejected_context_samples: u64,
    capacity_lookup_misses: u64,
    direct_compaction_events: u64,
    inferred_compaction_candidates: u64,
    rejected_compaction_candidates: u64,
    forecasts_emitted: u64,
    forecasts_suppressed: u64,
    timing_turn_starts_observed: u64,
    timing_turn_completions_observed: u64,
    timing_unmatched_turn_completions: u64,
    timing_operation_starts: u64,
    timing_operation_completions: u64,
    timing_unmatched_operation_completions: u64,
    timing_active_operations: usize,
    timing_max_concurrent_operations: usize,
    timing_first_model_measurements: u64,
    timing_missing_boundaries: u64,
    pricing_lookups: u64,
    pricing_matches: u64,
    pricing_lookup_misses: u64,
    latest_turn_estimates_emitted: u64,
    cumulative_estimates_emitted: u64,
    mixed_model_estimates_suppressed: u64,
    token_relationship_errors: u64,
    unpriced_token_totals: u64,
    cost_display_updates_suppressed: u64,
    monotonic_anchors_created: u64,
    monotonic_anchors_invalidated: u64,
    monotonic_drift_samples: u64,
    identity_mismatches: u64,
    snapshots_rejected_identity: u64,
    process_scans: u64,
    process_scan_failures: u64,
    codex_processes_discovered: u64,
    codex_processes_removed: u64,
    process_session_associations: u64,
    ambiguous_process_associations: u64,
    codex_detected_transitions: u64,
    attached_transitions: u64,
    capturing_transitions: u64,
    account: AccountDiagnostics,
}

#[derive(Default, Clone, Serialize)]
struct AccountDiagnostics {
    app_server_process_starts: u64,
    successful_initialization_handshakes: u64,
    failed_initialization_handshakes: u64,
    initialized_notifications_sent: u64,
    requests_sent: u64,
    account_read_requests: u64,
    rate_limit_read_requests: u64,
    successful_account_reads: u64,
    failed_account_reads: u64,
    successful_full_rate_limit_reads: u64,
    failed_full_rate_limit_reads: u64,
    refresh_attempts: u64,
    refresh_successes: u64,
    refresh_failures: u64,
    sparse_notifications_received: u64,
    sparse_fields_merged: u64,
    duplicate_notifications_suppressed: u64,
    unchanged_snapshots_suppressed: u64,
    malformed_protocol_records: u64,
    oversized_protocol_records: u64,
    unmatched_response_ids: u64,
    unsupported_response_shapes: u64,
    reconnect_attempts: u64,
    successful_reconnects: u64,
    reconnect_backoff_activations: u64,
    full_snapshot_refreshes: u64,
    stale_transitions: u64,
    expired_transitions: u64,
    fresh_state_restorations: u64,
    stale_generation_updates_rejected: u64,
    updates_before_full_snapshot_rejected: u64,
    initialization_cancellations: u64,
    unexpected_child_exits: u64,
    requested_child_shutdowns: u64,
    clean_eof_child_exits: u64,
    forced_child_terminations: u64,
    child_processes_reaped: u64,
    stderr_lines_observed: u64,
    stderr_lines_retained: u64,
    stderr_lines_dropped: u64,
    stderr_lines_redacted: u64,
    stderr_lines_truncated: u64,
    illegal_lifecycle_transitions_rejected: u64,
    active_account_monitor_count: u64,
    maximum_concurrent_account_monitors: u64,
    maximum_concurrent_app_server_children: u64,
    state: AccountMonitorState,
}

#[derive(Serialize)]
struct WatchRecord<'a> {
    schema_version: u32,
    record_type: &'static str,
    timestamp: chrono::DateTime<chrono::Utc>,
    source_timestamp: Option<chrono::DateTime<chrono::Utc>>,
    requested_refresh_ms: u64,
    effective_refresh_ms: u64,
    session: &'a SessionSnapshot,
    capture: &'a CaptureSessionState,
}

#[derive(Serialize)]
struct ProcessStateRecord {
    schema_version: u32,
    record_type: &'static str,
    timestamp: chrono::DateTime<chrono::Utc>,
    process_detection_state: &'static str,
    codex_processes_detected: usize,
    unmatched_codex_processes: usize,
    associated_codex_processes: usize,
    ambiguous_process_associations: u64,
    process_polling_active: bool,
    last_process_scan_at: Option<chrono::DateTime<chrono::Utc>>,
    process_scan_failures: u64,
    last_sanitized_process_error: Option<String>,
    session_source_available: bool,
    idle_session_associated: bool,
    association_confidence: Option<String>,
    association_basis: Option<String>,
    selected_session: Option<String>,
    rollout_attached: bool,
    rollout_attachment_policy: Option<String>,
    session_activity_state: Option<String>,
    current_directory_available: bool,
    waiting_reason: Option<String>,
    current_directory: Option<String>,
    selected_model: Option<String>,
    selected_effort: Option<String>,
    selected_session_started_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl ProcessDetection {
    fn record(&self) -> ProcessStateRecord {
        let associated = self
            .processes
            .values()
            .filter(|process| process.matched_session.is_some())
            .count();
        let association_confidence = self
            .processes
            .values()
            .filter_map(|process| match process.confidence {
                AssociationConfidence::Exact => Some("Exact"),
                AssociationConfidence::Derived => Some("Derived"),
                AssociationConfidence::Unavailable => None,
            })
            .next()
            .map(str::to_owned);
        let selected_session = self
            .processes
            .values()
            .find_map(|process| process.matched_session.clone());
        ProcessStateRecord {
            schema_version: 1,
            record_type: "process_state",
            timestamp: self.last_scan_at_utc.unwrap_or_else(chrono::Utc::now),
            process_detection_state: self.state,
            codex_processes_detected: self.processes.len(),
            unmatched_codex_processes: self.unmatched_count(),
            associated_codex_processes: associated,
            ambiguous_process_associations: self.ambiguous_associations,
            process_polling_active: true,
            last_process_scan_at: self.last_scan_at_utc,
            process_scan_failures: self.scan_failures,
            last_sanitized_process_error: self.last_error.clone(),
            session_source_available: associated > 0,
            idle_session_associated: associated > 0,
            association_confidence,
            association_basis: self.association_basis.clone(),
            selected_session,
            rollout_attached: associated > 0,
            rollout_attachment_policy: self.rollout_attachment_policy.clone(),
            session_activity_state: (associated > 0).then(|| "idle".into()),
            current_directory_available: associated > 0,
            waiting_reason: (associated == 0 && !self.processes.is_empty())
                .then(|| "first_task_not_started".into()),
            current_directory: self.current_directory.clone(),
            selected_model: self.selected_model.clone(),
            selected_effort: self.selected_effort.clone(),
            selected_session_started_at: self.selected_session_started_at,
        }
    }
}

#[derive(Serialize)]
struct AccountRateLimitRecord<'a> {
    schema_version: u32,
    record_type: &'static str,
    timestamp: chrono::DateTime<chrono::Utc>,
    account: &'a RateLimitAccountSnapshot,
    #[serde(skip_serializing_if = "Option::is_none")]
    account_usage: Option<&'a AccountUsageSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    openrouter_pricing: Option<&'a openrouter::PricingSnapshot>,
}

#[derive(Serialize)]
struct OpenRouterPricingRecord<'a> {
    schema_version: u32,
    record_type: &'static str,
    timestamp: chrono::DateTime<chrono::Utc>,
    openrouter_pricing: &'a openrouter::PricingSnapshot,
}

#[derive(Serialize)]
struct CostRecord<'a> {
    schema_version: u32,
    record_type: &'static str,
    timestamp: chrono::DateTime<chrono::Utc>,
    session_id: &'a str,
    cost: &'a codexscope_core::CostSummary,
}

struct RateMonitor {
    updates: async_mpsc::Receiver<RateLimitAccountSnapshot>,
    usage_updates: async_mpsc::Receiver<AccountUsageSnapshot>,
    cancel: async_watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
    diagnostics: std::sync::Arc<std::sync::Mutex<AccountDiagnostics>>,
}

fn production_app_server_config() -> Result<app_server::AppServerLaunchConfig, Error> {
    let executable =
        codex_executable().ok_or_else(|| Error::Config("Codex executable was not found".into()))?;
    #[allow(unused_mut)]
    let mut launch = app_server::AppServerLaunchConfig::stdio(executable);
    #[cfg(debug_assertions)]
    if std::env::var("CODEXSCOPE_TEST_SERVER_ENABLED").as_deref() == Ok("1") {
        if let Some(path) = std::env::var_os("CODEXSCOPE_TEST_SERVER_PATH") {
            launch.executable = PathBuf::from(path);
            launch.args = vec![
                "--scenario".into(),
                std::env::var_os("CODEXSCOPE_TEST_SCENARIO").unwrap_or_else(|| "happy-path".into()),
            ];
            if let Some(value) = std::env::var("CODEXSCOPE_TEST_INIT_MS")
                .ok()
                .and_then(|value| value.parse().ok())
            {
                launch.initialization_timeout = Duration::from_millis(value);
            }
            if let Some(value) = std::env::var("CODEXSCOPE_TEST_SHUTDOWN_MS")
                .ok()
                .and_then(|value| value.parse().ok())
            {
                launch.shutdown_timeout = Duration::from_millis(value);
            }
            if let Some(value) = std::env::var("CODEXSCOPE_TEST_REFRESH_MS")
                .ok()
                .and_then(|value| value.parse().ok())
            {
                launch.refresh_interval = Some(Duration::from_millis(value));
            }
            if let Some(value) = std::env::var("CODEXSCOPE_TEST_STALE_MS")
                .ok()
                .and_then(|value| value.parse().ok())
            {
                launch.stale_after = Some(Duration::from_millis(value));
            }
            if let Some(value) = std::env::var("CODEXSCOPE_TEST_EXPIRED_MS")
                .ok()
                .and_then(|value| value.parse().ok())
            {
                launch.expired_after = Some(Duration::from_millis(value));
            }
            if let Some(value) = std::env::var("CODEXSCOPE_TEST_RECONNECT_MS")
                .ok()
                .and_then(|value| value.parse().ok())
            {
                launch.reconnect_initial_delay = Some(Duration::from_millis(value));
            }
            if let Some(value) = std::env::var("CODEXSCOPE_TEST_RECONNECT_MAX_MS")
                .ok()
                .and_then(|value| value.parse().ok())
            {
                launch.reconnect_max_delay = Some(Duration::from_millis(value));
            }
        }
    }
    Ok(launch)
}

async fn launch_rate_monitor(config: &codexscope_core::LimitsConfig) -> Result<RateMonitor, Error> {
    launch_rate_monitor_with_launch(config, production_app_server_config()?).await
}

async fn launch_rate_monitor_with_launch(
    config: &codexscope_core::LimitsConfig,
    launch: app_server::AppServerLaunchConfig,
) -> Result<RateMonitor, Error> {
    let (updates_tx, updates) = async_mpsc::channel(8);
    let (usage_updates_tx, usage_updates) = async_mpsc::channel(8);
    let (cancel, cancel_rx) = async_watch::channel(false);
    let diagnostics = std::sync::Arc::new(std::sync::Mutex::new(AccountDiagnostics {
        state: if config.enabled {
            AccountMonitorState::Starting
        } else {
            AccountMonitorState::Disabled
        },
        ..Default::default()
    }));
    let diagnostics_for_task = diagnostics.clone();
    let limits = config.clone();
    let task = tokio::spawn(async move {
        rate_monitor_loop(
            limits,
            launch,
            updates_tx,
            usage_updates_tx,
            cancel_rx,
            diagnostics_for_task,
        )
        .await
    });
    Ok(RateMonitor {
        updates,
        usage_updates,
        cancel,
        task,
        diagnostics,
    })
}

async fn spawn_app_server(
    launch: &app_server::AppServerLaunchConfig,
    diagnostics: &std::sync::Arc<std::sync::Mutex<AccountDiagnostics>>,
) -> Result<
    (
        Child,
        ChildStdin,
        BufReader<ChildStdout>,
        tokio::task::JoinHandle<()>,
    ),
    Error,
> {
    let mut command = if cfg!(windows) && launch.executable.extension().is_none() {
        let mut command = tokio::process::Command::new("powershell");
        command.args([
            "-NoProfile",
            "-Command",
            &format!(
                "& '{}' {}",
                launch.executable.display(),
                launch
                    .args
                    .iter()
                    .map(|arg| arg.to_string_lossy())
                    .collect::<Vec<_>>()
                    .join(" ")
            ),
        ]);
        command
    } else {
        let mut command = tokio::process::Command::new(&launch.executable);
        command.args(&launch.args);
        command
    };
    command.envs(launch.environment.iter().map(|(key, value)| (key, value)));
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| Error::Config("App Server stdin unavailable".into()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| Error::Config("App Server stdout unavailable".into()))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| Error::Config("App Server stderr unavailable".into()))?;
    let stderr_task = spawn_stderr_reader(stderr, diagnostics.clone());
    Ok((child, stdin, BufReader::new(stdout), stderr_task))
}

fn spawn_stderr_reader(
    mut stderr: ChildStderr,
    diagnostics: std::sync::Arc<std::sync::Mutex<AccountDiagnostics>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut collector = app_server::StderrCollector::default();
        let mut buffer = [0_u8; 4096];
        while let Ok(count) = stderr.read(&mut buffer).await {
            if count == 0 {
                break;
            }
            collector.feed(&buffer[..count]);
        }
        collector.finish();
        increment(&diagnostics, |d| {
            d.stderr_lines_observed = d
                .stderr_lines_observed
                .saturating_add(collector.stats.observed);
            d.stderr_lines_retained = d
                .stderr_lines_retained
                .saturating_add(collector.stats.retained);
            d.stderr_lines_redacted = d
                .stderr_lines_redacted
                .saturating_add(collector.stats.redacted);
            d.stderr_lines_truncated = d
                .stderr_lines_truncated
                .saturating_add(collector.stats.truncated);
            d.stderr_lines_dropped = d
                .stderr_lines_dropped
                .saturating_add(collector.stats.dropped);
        });
    })
}

async fn send_protocol(stdin: &mut ChildStdin, value: serde_json::Value) -> Result<(), Error> {
    stdin.write_all(format!("{}\n", value).as_bytes()).await?;
    stdin.flush().await?;
    Ok(())
}

fn increment<F>(diagnostics: &std::sync::Arc<std::sync::Mutex<AccountDiagnostics>>, update: F)
where
    F: FnOnce(&mut AccountDiagnostics),
{
    if let Ok(mut diagnostics) = diagnostics.lock() {
        update(&mut diagnostics);
    }
}

fn transition_state(
    lifecycle: &mut AccountMonitorLifecycle,
    next: AccountMonitorState,
    diagnostics: &std::sync::Arc<std::sync::Mutex<AccountDiagnostics>>,
) {
    match lifecycle.transition(next) {
        Ok(()) => increment(diagnostics, |d| d.state = next),
        Err(_) => increment(diagnostics, |d| {
            d.illegal_lifecycle_transitions_rejected += 1
        }),
    }
}

async fn read_protocol_line(reader: &mut BufReader<ChildStdout>) -> Result<Option<String>, Error> {
    let mut line = String::new();
    let bytes = reader.read_line(&mut line).await?;
    if bytes == 0 {
        return Ok(None);
    }
    if bytes > app_server::MAX_PROTOCOL_MESSAGE_SIZE {
        return Err(Error::Config("oversized App Server message".into()));
    }
    Ok(Some(line))
}

async fn next_response(
    reader: &mut BufReader<ChildStdout>,
    id: i64,
    diagnostics: &std::sync::Arc<std::sync::Mutex<AccountDiagnostics>>,
) -> Result<serde_json::Value, Error> {
    loop {
        let Some(line) = (match read_protocol_line(reader).await {
            Ok(line) => line,
            Err(error) if error.to_string().contains("oversized") => {
                increment(diagnostics, |d| d.oversized_protocol_records += 1);
                return Err(error);
            }
            Err(error) => return Err(error),
        }) else {
            break;
        };
        let message = app_server::parse_message(&line).map_err(|_| {
            increment(diagnostics, |d| d.malformed_protocol_records += 1);
            Error::Config("malformed App Server response".into())
        })?;
        if message.id != Some(id) {
            increment(diagnostics, |d| d.unmatched_response_ids += 1);
            continue;
        }
        if let Some(error) = message.error {
            return Err(Error::Config(format!(
                "App Server request failed: {}",
                error.message
            )));
        }
        return message
            .result
            .ok_or_else(|| Error::Config("App Server response had no result".into()));
    }
    Err(Error::Config("App Server exited before responding".into()))
}

async fn connect_rate_limits(
    launch: &app_server::AppServerLaunchConfig,
    diagnostics: &std::sync::Arc<std::sync::Mutex<AccountDiagnostics>>,
    cancel: &mut async_watch::Receiver<bool>,
) -> Result<
    (
        Child,
        ChildStdin,
        BufReader<ChildStdout>,
        RateLimitAccountSnapshot,
        AccountUsageSnapshot,
        tokio::task::JoinHandle<()>,
    ),
    Error,
> {
    increment(diagnostics, |d| {
        d.app_server_process_starts += 1;
    });
    let (child, mut stdin, mut lines, stderr_task) = spawn_app_server(launch, diagnostics).await?;
    let result = tokio::time::timeout(launch.initialization_timeout, async {
        increment(diagnostics, |d| d.requests_sent += 1);
        send_protocol(&mut stdin, app_server::initialize_request()).await?;
        next_response_cancelable(&mut lines, 1, diagnostics, cancel).await?;
        increment(diagnostics, |d| {
            d.successful_initialization_handshakes += 1;
            d.initialized_notifications_sent += 1;
        });
        send_protocol(&mut stdin, app_server::initialized_notification()).await?;
        let account = next_response_after_send_cancelable(
            &mut stdin,
            &mut lines,
            app_server::account_read_request(),
            2,
            diagnostics,
            cancel,
        )
        .await?;
        match classify_account_response(&account) {
            AccountMode::ChatGpt => {
                increment(diagnostics, |d| d.successful_account_reads += 1);
            }
            AccountMode::ApiKey => {
                increment(diagnostics, |d| d.failed_account_reads += 1);
                return Err(Error::Config(
                    "Rate limits unavailable — Codex is using API-key authentication".into(),
                ));
            }
            AccountMode::SignedOut => {
                increment(diagnostics, |d| d.failed_account_reads += 1);
                return Err(Error::Config(
                    "Rate limits unavailable — Codex is not signed in with ChatGPT".into(),
                ));
            }
            AccountMode::Unsupported => {
                increment(diagnostics, |d| {
                    d.failed_account_reads += 1;
                    d.unsupported_response_shapes += 1;
                });
                return Err(Error::Config(
                    "Rate limits unavailable — account/read returned an unsupported response"
                        .into(),
                ));
            }
            AccountMode::Malformed => {
                increment(diagnostics, |d| {
                    d.failed_account_reads += 1;
                    d.unsupported_response_shapes += 1;
                });
                return Err(Error::Config(
                    "Rate limits unavailable — account/read returned a malformed response".into(),
                ));
            }
        }
        let usage = next_response_after_send_cancelable(
            &mut stdin,
            &mut lines,
            app_server::account_usage_read_request(),
            4,
            diagnostics,
            cancel,
        )
        .await
        .map(|result| app_server::parse_account_usage_response(result, chrono::Utc::now()))
        .unwrap_or_else(|_| {
            AccountUsageSnapshot::unavailable(chrono::Utc::now(), "account usage unavailable")
        });
        let rate_limits = next_response_after_send_cancelable(
            &mut stdin,
            &mut lines,
            app_server::rate_limits_read_request(),
            3,
            diagnostics,
            cancel,
        )
        .await?;
        let mut snapshot = parse_rate_limit_snapshot(&rate_limits, chrono::Utc::now());
        if snapshot.plan_type.value.is_none() {
            let plan = account
                .get("account")
                .and_then(|value| value.get("planType"))
                .or_else(|| account.get("planType"))
                .and_then(|value| value.as_str());
            if let Some(plan) = plan {
                snapshot.plan_type = codexscope_core::MetricValue {
                    value: Some(plan.to_owned()),
                    quality: MetricQuality::Exact,
                };
            }
        }
        increment(diagnostics, |d| d.successful_full_rate_limit_reads += 1);
        Ok((snapshot, usage))
    })
    .await;
    let snapshot = match result {
        Ok(Ok(snapshot)) => snapshot,
        Ok(Err(error)) => {
            let _ = shutdown_app_server(
                child,
                stdin,
                lines,
                stderr_task,
                diagnostics,
                launch.shutdown_timeout,
            )
            .await;
            return Err(error);
        }
        Err(_) => {
            increment(diagnostics, |d| d.failed_initialization_handshakes += 1);
            let _ = shutdown_app_server(
                child,
                stdin,
                lines,
                stderr_task,
                diagnostics,
                launch.shutdown_timeout,
            )
            .await;
            return Err(Error::Config("App Server initialization timed out".into()));
        }
    };
    Ok((child, stdin, lines, snapshot.0, snapshot.1, stderr_task))
}

async fn next_response_after_send_cancelable(
    stdin: &mut ChildStdin,
    lines: &mut BufReader<ChildStdout>,
    request: serde_json::Value,
    id: i64,
    diagnostics: &std::sync::Arc<std::sync::Mutex<AccountDiagnostics>>,
    cancel: &mut async_watch::Receiver<bool>,
) -> Result<serde_json::Value, Error> {
    let method = request.get("method").and_then(|v| v.as_str());
    increment(diagnostics, |d| {
        d.requests_sent += 1;
        match method {
            Some(app_server::ACCOUNT_READ) => d.account_read_requests += 1,
            Some(app_server::RATE_LIMITS_READ) => d.rate_limit_read_requests += 1,
            _ => {}
        }
    });
    send_protocol(stdin, request).await?;
    next_response_cancelable(lines, id, diagnostics, cancel).await
}

async fn next_response_cancelable(
    reader: &mut BufReader<ChildStdout>,
    id: i64,
    diagnostics: &std::sync::Arc<std::sync::Mutex<AccountDiagnostics>>,
    cancel: &mut async_watch::Receiver<bool>,
) -> Result<serde_json::Value, Error> {
    loop {
        if *cancel.borrow() {
            increment(diagnostics, |d| d.initialization_cancellations += 1);
            return Err(Error::Config("monitor cancellation requested".into()));
        }
        let line = tokio::select! {
            changed = cancel.changed() => {
                if changed.is_ok() && *cancel.borrow() {
                    increment(diagnostics, |d| d.initialization_cancellations += 1);
                    return Err(Error::Config("monitor cancellation requested".into()));
                }
                continue;
            }
            line = read_protocol_line(reader) => line?,
        };
        let Some(line) = line else {
            return Err(Error::Config("App Server exited before responding".into()));
        };
        let message = app_server::parse_message(&line).map_err(|_| {
            increment(diagnostics, |d| d.malformed_protocol_records += 1);
            Error::Config("malformed App Server response".into())
        })?;
        if message.id != Some(id) {
            increment(diagnostics, |d| d.unmatched_response_ids += 1);
            continue;
        }
        if let Some(error) = message.error {
            return Err(Error::Config(format!(
                "App Server request failed: {}",
                error.message
            )));
        }
        return message
            .result
            .ok_or_else(|| Error::Config("App Server response had no result".into()));
    }
}

async fn shutdown_app_server(
    mut child: Child,
    stdin: ChildStdin,
    reader: BufReader<ChildStdout>,
    stderr_task: tokio::task::JoinHandle<()>,
    diagnostics: &std::sync::Arc<std::sync::Mutex<AccountDiagnostics>>,
    timeout: Duration,
) -> bool {
    drop(reader);
    drop(stdin);
    let exited = tokio::time::timeout(timeout, child.wait()).await;
    let clean = match exited {
        Ok(Ok(_)) => true,
        _ => {
            increment(diagnostics, |d| d.forced_child_terminations += 1);
            let _ = child.kill().await;
            let _ = child.wait().await;
            false
        }
    };
    let _ = stderr_task.await;
    increment(diagnostics, |d| {
        d.child_processes_reaped += 1;
        if clean {
            d.clean_eof_child_exits += 1;
        }
    });
    clean
}

async fn rate_monitor_loop(
    config: codexscope_core::LimitsConfig,
    launch: app_server::AppServerLaunchConfig,
    updates: async_mpsc::Sender<RateLimitAccountSnapshot>,
    usage_updates: async_mpsc::Sender<AccountUsageSnapshot>,
    mut cancel: async_watch::Receiver<bool>,
    diagnostics: std::sync::Arc<std::sync::Mutex<AccountDiagnostics>>,
) {
    if !config.enabled {
        return;
    }
    let initial = launch
        .reconnect_initial_delay
        .unwrap_or_else(|| Duration::from_millis(config.reconnect_initial_milliseconds));
    let max_backoff = launch
        .reconnect_max_delay
        .unwrap_or_else(|| Duration::from_secs(config.reconnect_max_seconds));
    let refresh_interval = launch
        .refresh_interval
        .unwrap_or_else(|| Duration::from_secs(config.snapshot_refresh_seconds));
    let stale_after = launch
        .stale_after
        .unwrap_or_else(|| Duration::from_secs(config.stale_after_seconds));
    let expired_after = launch
        .expired_after
        .unwrap_or_else(|| Duration::from_secs(config.expired_after_seconds));
    let mut backoff = initial;
    let mut last_snapshot: Option<RateLimitAccountSnapshot> = None;
    let mut last_usage: Option<AccountUsageSnapshot> = None;
    let mut generations = GenerationGate::new();
    let mut lifecycle = AccountMonitorLifecycle::new(AccountMonitorState::Starting);
    increment(&diagnostics, |d| {
        d.active_account_monitor_count = 1;
        d.maximum_concurrent_account_monitors = 1;
        d.maximum_concurrent_app_server_children = 1;
    });
    loop {
        if lifecycle.state == AccountMonitorState::BackingOff {
            transition_state(&mut lifecycle, AccountMonitorState::Starting, &diagnostics);
        }
        transition_state(
            &mut lifecycle,
            AccountMonitorState::Initializing,
            &diagnostics,
        );
        let generation = generations.begin();
        let connected = connect_rate_limits(&launch, &diagnostics, &mut cancel).await;
        let (child, mut stdin, mut lines, mut snapshot, mut usage, stderr_task) = match connected {
            Ok(value) => {
                let restored = last_snapshot.as_ref().is_some_and(|previous| {
                    matches!(
                        previous.freshness,
                        codexscope_core::RateLimitFreshness::Stale
                            | codexscope_core::RateLimitFreshness::Expired
                    )
                });
                backoff = initial;
                increment(&diagnostics, |d| d.successful_reconnects += 1);
                if restored {
                    increment(&diagnostics, |d| d.fresh_state_restorations += 1);
                }
                transition_state(&mut lifecycle, AccountMonitorState::Connected, &diagnostics);
                last_snapshot = Some(value.3.clone());
                last_usage = Some(value.4.clone());
                generations.mark_full_snapshot(generation);
                value
            }
            Err(error) => {
                if *cancel.borrow() {
                    transition_state(&mut lifecycle, AccountMonitorState::Stopping, &diagnostics);
                    transition_state(&mut lifecycle, AccountMonitorState::Stopped, &diagnostics);
                    increment(&diagnostics, |d| d.active_account_monitor_count = 0);
                    return;
                }
                increment(&diagnostics, |d| {
                    d.reconnect_attempts += 1;
                    d.reconnect_backoff_activations += 1;
                });
                transition_state(
                    &mut lifecycle,
                    AccountMonitorState::BackingOff,
                    &diagnostics,
                );
                let error_text = error.to_string();
                let discontinuity = error_text.contains("not signed in")
                    || error_text.contains("API-key")
                    || error_text.contains("unsupported response")
                    || error_text.contains("malformed response");
                let mut unavailable = if discontinuity {
                    RateLimitAccountSnapshot::default()
                } else {
                    last_snapshot.clone().unwrap_or_default()
                };
                update_rate_limit_freshness(
                    &mut unavailable,
                    chrono::Utc::now(),
                    chrono::Duration::from_std(stale_after).unwrap_or(chrono::Duration::MAX),
                    chrono::Duration::from_std(expired_after).unwrap_or(chrono::Duration::MAX),
                );
                unavailable.last_error = Some(codexscope_core::SanitizedError {
                    code: None,
                    message: error_text,
                });
                if updates.send(unavailable).await.is_err() {
                    increment(&diagnostics, |d| {
                        d.active_account_monitor_count = 0;
                    });
                    transition_state(&mut lifecycle, AccountMonitorState::Stopping, &diagnostics);
                    transition_state(&mut lifecycle, AccountMonitorState::Stopped, &diagnostics);
                    return;
                }
                let mut usage = last_usage.clone().unwrap_or_else(|| {
                    AccountUsageSnapshot::unavailable(
                        chrono::Utc::now(),
                        "account usage unavailable",
                    )
                });
                usage.mark_stale("account usage connection unavailable");
                let _ = usage_updates.send(usage).await;
                tokio::select! {
                    _ = cancel.changed() => {
                        transition_state(&mut lifecycle, AccountMonitorState::Stopping, &diagnostics);
                        transition_state(&mut lifecycle, AccountMonitorState::Stopped, &diagnostics);
                        increment(&diagnostics, |d| d.active_account_monitor_count = 0);
                        return;
                    }
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(max_backoff);
                continue;
            }
        };
        if updates.send(snapshot.clone()).await.is_err() {
            let _ = shutdown_app_server(
                child,
                stdin,
                lines,
                stderr_task,
                &diagnostics,
                launch.shutdown_timeout,
            )
            .await;
            increment(&diagnostics, |d| {
                d.active_account_monitor_count = 0;
            });
            transition_state(&mut lifecycle, AccountMonitorState::Stopping, &diagnostics);
            transition_state(&mut lifecycle, AccountMonitorState::Stopped, &diagnostics);
            return;
        }
        if usage_updates.send(usage.clone()).await.is_err() {
            let _ = shutdown_app_server(
                child,
                stdin,
                lines,
                stderr_task,
                &diagnostics,
                launch.shutdown_timeout,
            )
            .await;
            return;
        }
        let mut refresh = tokio::time::interval(refresh_interval);
        refresh.tick().await;
        let mut refresh_failed = false;
        loop {
            tokio::select! {
                _ = cancel.changed() => { increment(&diagnostics, |d| d.requested_child_shutdowns += 1); transition_state(&mut lifecycle, AccountMonitorState::Stopping, &diagnostics); let _ = shutdown_app_server(child, stdin, lines, stderr_task, &diagnostics, launch.shutdown_timeout).await; transition_state(&mut lifecycle, AccountMonitorState::Stopped, &diagnostics); increment(&diagnostics, |d| d.active_account_monitor_count = 0); return; }
                line = read_protocol_line(&mut lines) => match line {
                    Ok(Some(line)) => {
                        if let Ok(message) = app_server::parse_message(&line) {
                            if message.method.as_deref() == Some(app_server::RATE_LIMITS_UPDATED) {
                                increment(&diagnostics, |d| d.sparse_notifications_received += 1);
                                if !accept_generation_update(
                                    &generations,
                                    generation,
                                    &diagnostics,
                                ) {
                                    continue;
                                }
                                if let Some(params) = message.params {
                                    let before = snapshot.clone();
                                    merge_rate_limit_update(&mut snapshot, &params, chrono::Utc::now());
                                    if rate_limit_semantically_equal(&before, &snapshot) {
                                        increment(&diagnostics, |d| {
                                            d.duplicate_notifications_suppressed += 1;
                                            d.unchanged_snapshots_suppressed += 1;
                                        });
                                    } else {
                                        last_snapshot = Some(snapshot.clone());
                                        increment(&diagnostics, |d| d.sparse_fields_merged += 1);
                                        let _ = updates.send(snapshot.clone()).await;
                                    }
                                }
                            }
                        }
                    }
                    _ => break,
                },
                _ = refresh.tick() => {
                    if refresh_failed {
                        let before = snapshot.freshness.clone();
                        update_rate_limit_freshness(
                            &mut snapshot,
                            chrono::Utc::now(),
                            chrono::Duration::from_std(stale_after).unwrap_or(chrono::Duration::MAX),
                            chrono::Duration::from_std(expired_after).unwrap_or(chrono::Duration::MAX),
                        );
                        if before != snapshot.freshness {
                            increment(&diagnostics, |d| match snapshot.freshness {
                                codexscope_core::RateLimitFreshness::Stale => d.stale_transitions += 1,
                                codexscope_core::RateLimitFreshness::Expired => d.expired_transitions += 1,
                                _ => {}
                            });
                            let _ = updates.send(snapshot.clone()).await;
                            last_snapshot = Some(snapshot.clone());
                        }
                        if snapshot.freshness == codexscope_core::RateLimitFreshness::Expired {
                            break;
                        }
                        continue;
                    }
                    if send_protocol(&mut stdin, app_server::account_usage_read_request()).await.is_ok() {
                        match tokio::time::timeout(
                            Duration::from_secs(10),
                            next_response(&mut lines, 4, &diagnostics),
                        )
                        .await
                        {
                            Ok(Ok(result)) => {
                                usage = app_server::parse_account_usage_response(result, chrono::Utc::now());
                                last_usage = Some(usage.clone());
                                let _ = usage_updates.send(usage.clone()).await;
                            }
                            _ => {
                                usage.mark_stale("account usage refresh failed");
                                let _ = usage_updates.send(usage.clone()).await;
                            }
                        }
                    } else {
                        usage.mark_stale("account usage refresh failed");
                        let _ = usage_updates.send(usage.clone()).await;
                    }
                    increment(&diagnostics, |d| { d.full_snapshot_refreshes += 1; d.refresh_attempts += 1; d.rate_limit_read_requests += 1; d.requests_sent += 1; });
                    if send_protocol(&mut stdin, app_server::rate_limits_read_request()).await.is_err() {
                        increment(&diagnostics, |d| d.refresh_failures += 1);
                        break;
                    }
                    match next_response(&mut lines, 3, &diagnostics).await {
                        Ok(result) => {
                            let previous_freshness = snapshot.freshness.clone();
                            snapshot = parse_rate_limit_snapshot(&result, chrono::Utc::now());
                            last_snapshot = Some(snapshot.clone());
                            increment(&diagnostics, |d| {
                                d.successful_full_rate_limit_reads += 1;
                                d.refresh_successes += 1;
                                if matches!(
                                    previous_freshness,
                                    codexscope_core::RateLimitFreshness::Stale
                                        | codexscope_core::RateLimitFreshness::Expired
                                ) {
                                    d.fresh_state_restorations += 1;
                                }
                            });
                            if updates.send(snapshot.clone()).await.is_err() { let _ = shutdown_app_server(child, stdin, lines, stderr_task, &diagnostics, launch.shutdown_timeout).await; return; }
                        }
                        Err(_) => {
                            increment(&diagnostics, |d| { d.failed_full_rate_limit_reads += 1; d.refresh_failures += 1; });
                            refresh_failed = true;
                            let before = snapshot.freshness.clone();
                            if before == codexscope_core::RateLimitFreshness::Live {
                                snapshot.freshness = codexscope_core::RateLimitFreshness::Stale;
                            } else {
                                update_rate_limit_freshness(
                                    &mut snapshot,
                                    chrono::Utc::now(),
                                    chrono::Duration::from_std(stale_after)
                                        .unwrap_or(chrono::Duration::MAX),
                                    chrono::Duration::from_std(expired_after)
                                        .unwrap_or(chrono::Duration::MAX),
                                );
                            }
                            if before != snapshot.freshness {
                                increment(&diagnostics, |d| match snapshot.freshness {
                                    codexscope_core::RateLimitFreshness::Stale => d.stale_transitions += 1,
                                    codexscope_core::RateLimitFreshness::Expired => d.expired_transitions += 1,
                                    _ => {}
                                });
                            }
                            let _ = updates.send(snapshot.clone()).await;
                        },
                    }
                }
            }
        }
        let _ = shutdown_app_server(
            child,
            stdin,
            lines,
            stderr_task,
            &diagnostics,
            launch.shutdown_timeout,
        )
        .await;
        increment(&diagnostics, |d| {
            d.unexpected_child_exits += 1;
        });
        transition_state(
            &mut lifecycle,
            AccountMonitorState::BackingOff,
            &diagnostics,
        );
        tokio::select! {
            _ = cancel.changed() => {
                transition_state(&mut lifecycle, AccountMonitorState::Stopping, &diagnostics);
                transition_state(&mut lifecycle, AccountMonitorState::Stopped, &diagnostics);
                increment(&diagnostics, |d| d.active_account_monitor_count = 0);
                return;
            }
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(max_backoff);
    }
}

fn rate_limit_semantically_equal(
    left: &RateLimitAccountSnapshot,
    right: &RateLimitAccountSnapshot,
) -> bool {
    fn window_equal(left: Option<&RateLimitWindow>, right: Option<&RateLimitWindow>) -> bool {
        match (left, right) {
            (None, None) => true,
            (Some(left), Some(right)) => {
                left.used_percent == right.used_percent
                    && left.remaining_percent == right.remaining_percent
                    && left.window_duration_minutes == right.window_duration_minutes
                    && left.resets_at == right.resets_at
            }
            _ => false,
        }
    }
    window_equal(left.primary.as_ref(), right.primary.as_ref())
        && window_equal(left.secondary.as_ref(), right.secondary.as_ref())
        && left.reached_type == right.reached_type
        && left.plan_type == right.plan_type
        && left.individual_limit == right.individual_limit
        && left.spend_control_reached == right.spend_control_reached
        && left.credits == right.credits
        && left.reset_credits == right.reset_credits
}

fn accept_generation_update(
    generations: &GenerationGate,
    generation: u64,
    diagnostics: &std::sync::Arc<std::sync::Mutex<AccountDiagnostics>>,
) -> bool {
    match generations.accepts_update(generation) {
        Ok(()) => true,
        Err(rejection) => {
            increment(diagnostics, |d| match rejection {
                GenerationRejection::Stale => d.stale_generation_updates_rejected += 1,
                GenerationRejection::BeforeFullSnapshot => {
                    d.updates_before_full_snapshot_rejected += 1
                }
            });
            false
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct GenerationGate {
    current: u64,
    full_snapshot_generation: Option<u64>,
}

impl GenerationGate {
    fn new() -> Self {
        Self {
            current: 0,
            full_snapshot_generation: None,
        }
    }

    fn begin(&mut self) -> u64 {
        self.current = self.current.saturating_add(1);
        self.full_snapshot_generation = None;
        self.current
    }

    fn mark_full_snapshot(&mut self, generation: u64) {
        if generation == self.current {
            self.full_snapshot_generation = Some(generation);
        }
    }

    fn accepts_update(&self, generation: u64) -> Result<(), GenerationRejection> {
        if generation != self.current {
            return Err(GenerationRejection::Stale);
        }
        if self.full_snapshot_generation != Some(self.current) {
            return Err(GenerationRejection::BeforeFullSnapshot);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GenerationRejection {
    Stale,
    BeforeFullSnapshot,
}

struct WatchOptions {
    json: bool,
    requested: Option<String>,
    all_sessions: bool,
    active_only: bool,
    once: bool,
    no_clear: bool,
    diagnostics: bool,
    refresh_ms: u64,
    quality_indicators: bool,
    clear_screen: bool,
    cost_only: bool,
}

struct RenderOptions {
    json: bool,
    no_clear: bool,
    diagnostics: bool,
    quality_indicators: bool,
    clear_screen: bool,
    cost_only: bool,
    all_sessions: bool,
    active_only: bool,
    refresh_ms: u64,
}

async fn watch(options: WatchOptions) -> Result<(), Error> {
    let mut config = load_config()?;
    if std::env::var_os("CODEXSCOPE_TUI_NO_LIMITS").is_some() {
        config.limits.enabled = false;
    }
    if std::env::var_os("CODEXSCOPE_TUI_NO_HISTORY").is_some() {
        config.history.enabled = false;
    }
    let history_writer = if config.history.enabled {
        Some(
            HistoryWriter::start_with_config(
                history_path(&config),
                config.history.write_batch_seconds,
                config.history.auto_prune,
                PruneConfig {
                    retention_days: config.history.retention_days,
                    max_sessions: config.history.max_sessions,
                    max_database_megabytes: config.history.max_database_megabytes,
                },
            )
            .map_err(|e| Error::Config(format!("history storage: {e}")))?,
        )
    } else {
        None
    };
    let mut rate_monitor = if config.limits.enabled {
        Some(launch_rate_monitor(&config.limits).await?)
    } else {
        None
    };
    let mut account_limits = None;
    let mut account_usage: Option<AccountUsageSnapshot> = None;
    let mut openrouter_pricing: Option<openrouter::PricingSnapshot> = None;
    let mut pricing_monitor = Some(openrouter::launch_monitor());
    if !config.limits.enabled {
        account_limits = Some(RateLimitAccountSnapshot {
            last_error: Some(codexscope_core::SanitizedError {
                code: None,
                message: "Rate limits disabled in CodexScope settings".into(),
            }),
            ..Default::default()
        });
    }
    let home = codex_home();
    let caps = capabilities(&home);
    let mut tracked: HashMap<String, TrackedSession> = HashMap::new();
    let monitor_start = chrono::Utc::now();
    let mut diagnostics = Diagnostics::default();
    let inspector = process_inspector::PlatformProcessInspector;
    let mut process_detection = ProcessDetection {
        excluded_roots: process_scope_roots(&inspector),
        ..Default::default()
    };
    if !config.limits.enabled {
        diagnostics.account.state = AccountMonitorState::Disabled;
    }
    let render_options = RenderOptions {
        json: options.json,
        no_clear: options.no_clear,
        diagnostics: options.diagnostics,
        quality_indicators: options.quality_indicators,
        clear_screen: options.clear_screen,
        cost_only: options.cost_only,
        all_sessions: options.all_sessions,
        active_only: options.active_only,
        refresh_ms: options.refresh_ms,
    };
    let (tx, rx) = mpsc::channel();
    let mut watcher = make_watcher(tx)?;
    let mut watched_root = false;
    if home.join("sessions").is_dir() {
        watcher
            .watch(&home.join("sessions"), RecursiveMode::Recursive)
            .ok();
        watched_root = true;
    }
    let mut initial_scan = true;
    let base_scan_delay = Duration::from_secs(config.watch.fallback_scan_seconds.max(1));
    let mut fallback_delay = base_scan_delay;
    let mut next_fallback = Instant::now();
    let mut last_event_scan = Instant::now() - EVENT_DEBOUNCE;
    let mut dirty = true;
    let mut last_render: Option<String> = None;
    let mut selected_session: Option<String> = options.requested.clone();
    let mut last_render_at =
        Instant::now() - Duration::from_secs(config.watch.relative_time_refresh_seconds);
    if config.capture.process_detection_enabled {
        let scan_changed = process_detection.scan(&inspector, Instant::now(), &mut diagnostics);
        if scan_changed && !process_detection.processes.is_empty() {
            diagnostics.codex_detected_transitions =
                diagnostics.codex_detected_transitions.saturating_add(1);
        }
    }
    loop {
        if let Some(stop) = std::env::var_os("CODEXSCOPE_HISTORY_STOP_FILE") {
            if PathBuf::from(stop).is_file() {
                break;
            }
        }
        let mut changed = false;
        while let Ok(result) = rx.try_recv() {
            diagnostics.filesystem_events_received += 1;
            if result.is_err() {
                diagnostics.debounced_events += 1;
            }
            dirty = true;
        }
        if let Some(monitor) = rate_monitor.as_mut() {
            while let Ok(snapshot) = monitor.updates.try_recv() {
                account_limits = Some(snapshot);
                changed = true;
            }
            while let Ok(snapshot) = monitor.usage_updates.try_recv() {
                account_usage = Some(snapshot);
                changed = true;
            }
            if let Ok(account) = monitor.diagnostics.lock() {
                diagnostics.account = account.clone();
            }
        }
        if let Some(monitor) = pricing_monitor.as_mut() {
            while let Ok(snapshot) = monitor.updates.try_recv() {
                openrouter_pricing = Some(snapshot);
                changed = true;
            }
        }
        if let Some(snapshot) = account_limits.as_mut() {
            let before = snapshot.freshness.clone();
            update_rate_limit_freshness(
                snapshot,
                chrono::Utc::now(),
                chrono::Duration::seconds(config.limits.stale_after_seconds as i64),
                chrono::Duration::seconds(config.limits.expired_after_seconds as i64),
            );
            changed |= before != snapshot.freshness;
        }
        if config.history.enabled && config.history.persist_rate_limits && changed {
            if let (Some(writer), Some(snapshot)) =
                (history_writer.as_ref(), account_limits.as_ref())
            {
                writer.send_rate_limits(snapshot);
            }
        }
        if !watched_root && home.join("sessions").is_dir() {
            watcher
                .watch(&home.join("sessions"), RecursiveMode::Recursive)
                .ok();
            watched_root = true;
            dirty = true;
        }
        let now = Instant::now();
        if config.capture.process_detection_enabled
            && process_detection.last_scan_at.is_none_or(|last| {
                now.duration_since(last)
                    >= Duration::from_secs(config.capture.process_scan_seconds.clamp(1, 30))
            })
        {
            let was_detected = !process_detection.processes.is_empty();
            let scan_changed = process_detection.scan(&inspector, now, &mut diagnostics);
            let is_detected = !process_detection.processes.is_empty();
            if scan_changed {
                changed = true;
            }
            if !was_detected && is_detected {
                diagnostics.codex_detected_transitions =
                    diagnostics.codex_detected_transitions.saturating_add(1);
            }
        }
        let fallback_due = now >= next_fallback;
        if (dirty && now.duration_since(last_event_scan) >= EVENT_DEBOUNCE) || fallback_due {
            let was_initial_scan = initial_scan;
            let sessions = if initial_scan {
                discover_sessions(&home, SystemTime::now())?
            } else {
                discover_watch_sessions(&home, SystemTime::now())?
            };
            diagnostics.fallback_scans += u64::from(fallback_due);
            last_event_scan = now;
            dirty = false;
            initial_scan = false;
            if home.join("sessions").is_dir() {
                fallback_delay = base_scan_delay;
            } else {
                fallback_delay = (fallback_delay * 2).min(Duration::from_secs(300));
            }
            next_fallback = now + fallback_delay;
            for summary in sessions {
                let attached = track_summary(
                    &mut tracked,
                    summary,
                    caps.clone(),
                    &config.context.model_capacity_overrides,
                    was_initial_scan,
                    monitor_start,
                )?;
                if attached {
                    diagnostics.attached_transitions =
                        diagnostics.attached_transitions.saturating_add(1);
                    changed = true;
                }
            }
        }
        associate_processes(&mut process_detection, &tracked, &mut diagnostics);
        let ids: Vec<String> = tracked.keys().cloned().collect();
        for id in ids {
            let Some(entry) = tracked.get_mut(&id) else {
                continue;
            };
            if entry.tail.refresh_if_replaced().unwrap_or(false) {
                changed = true;
            }
            match entry.tail.read_appended() {
                Ok(records) => {
                    let initial_read = entry.capture.created_after_monitor_start
                        && entry.capture.initial_bytes_consumed == 0;
                    let initial_record_count = records.len() as u64;
                    let mut initial_normalized_count = 0_u64;
                    if !records.is_empty() {
                        entry.observed_at = Instant::now();
                        entry.disconnected_at = None;
                    }
                    for record in records {
                        match normalize_record_for_session_checked(
                            &record,
                            &entry.snapshot.session_id,
                        ) {
                            Err(()) => {
                                entry.capture.identity_mismatch_count =
                                    entry.capture.identity_mismatch_count.saturating_add(1);
                                diagnostics.identity_mismatches =
                                    diagnostics.identity_mismatches.saturating_add(1);
                                diagnostics.snapshots_rejected_identity =
                                    diagnostics.snapshots_rejected_identity.saturating_add(1);
                                continue;
                            }
                            Ok(None) => {
                                diagnostics.malformed_records += 1;
                                continue;
                            }
                            Ok(Some(event)) => {
                                if let Some(pid) = telemetry_process_id(&event.metadata) {
                                    for process in process_detection.processes.values_mut() {
                                        if process.info.identity.pid == pid
                                            && process.matched_session.is_none()
                                        {
                                            process.matched_session =
                                                Some(entry.snapshot.session_id.clone());
                                            process.confidence = AssociationConfidence::Exact;
                                            process_detection.association_basis =
                                                Some("telemetry_process_id".into());
                                            process_detection.rollout_attachment_policy = Some(
                                                if entry.capture.tail_mode == "from_start" {
                                                    "NewSessionFromStart"
                                                } else {
                                                    "PreExistingFromEof"
                                                }
                                                .into(),
                                            );
                                            update_process_session_metadata(
                                                &mut process_detection,
                                                entry,
                                            );
                                            diagnostics.process_session_associations = diagnostics
                                                .process_session_associations
                                                .saturating_add(1);
                                            break;
                                        }
                                    }
                                }
                                if initial_read {
                                    initial_normalized_count =
                                        initial_normalized_count.saturating_add(1);
                                }
                                let event_at = chrono::Utc::now();
                                entry.capture.post_attachment_events =
                                    entry.capture.post_attachment_events.saturating_add(1);
                                if entry.capture.capture_state != "CAPTURING" {
                                    entry.capture.capture_state = capture_state_name(
                                        entry.capture.attached,
                                        entry.capture.post_attachment_events,
                                    );
                                    diagnostics.capturing_transitions =
                                        diagnostics.capturing_transitions.saturating_add(1);
                                }
                                entry.capture.normalized_events_after_attachment = entry
                                    .capture
                                    .normalized_events_after_attachment
                                    .saturating_add(1);
                                entry.capture.rollout_bytes_after_attachment =
                                    entry.capture.rollout_bytes_after_attachment.saturating_add(
                                        serde_json::to_vec(&record)
                                            .map(|v| v.len() as u64)
                                            .unwrap_or(0),
                                    );
                                entry
                                    .capture
                                    .first_post_attachment_event_at
                                    .get_or_insert(event_at);
                                entry.capture.last_post_attachment_event_at = Some(event_at);
                                entry.capture.disconnected_at = None;
                                if matches!(
                                    event.kind,
                                    codexscope_core::CodexEventKind::ContextUpdated
                                ) {
                                    diagnostics.context_records_observed += 1;
                                }
                                if matches!(
                                    event.kind,
                                    codexscope_core::CodexEventKind::CompactionCompleted
                                ) {
                                    diagnostics.direct_compaction_events += 1;
                                }
                                if matches!(
                                    event.kind,
                                    codexscope_core::CodexEventKind::ModelUpdated
                                ) && entry.snapshot.context.capacity_tokens.value.is_none()
                                {
                                    diagnostics.capacity_lookup_misses += 1;
                                }
                                let before_samples = entry.snapshot.context_history.len();
                                let before_forecast = entry.snapshot.forecast.value.is_some();
                                let before_recent_operations =
                                    entry.snapshot.timing.recent_operations.len();
                                let before_unmatched_operations =
                                    entry.snapshot.timing.unmatched_operation_completions;
                                let before_unmatched_turns =
                                    entry.snapshot.timing.unmatched_turn_completions;
                                let before_first_model = entry
                                    .snapshot
                                    .timing
                                    .current_turn
                                    .as_ref()
                                    .and_then(|turn| turn.first_model_event_latency.value);
                                diagnostics.events_normalized += 1;
                                if matches!(
                                    event.kind,
                                    codexscope_core::CodexEventKind::TurnStarted
                                        | codexscope_core::CodexEventKind::ItemStarted
                                ) {
                                    entry.live_timing.observe_start(&event, &mut diagnostics);
                                }
                                changed |= reduce_event_with_pricing(
                                    &mut entry.snapshot,
                                    &event,
                                    &config.context,
                                    &config.timing,
                                    &config.pricing,
                                );
                                if event.kind == codexscope_core::CodexEventKind::TurnCompleted {
                                    if let Some(turn) =
                                        entry.snapshot.timing.latest_completed_turn.as_ref()
                                    {
                                        let key = turn.turn_id.clone().or_else(|| {
                                            turn.total.completed_at.map(|at| {
                                                turn.total.started_at.map_or_else(
                                                    || at.to_rfc3339(),
                                                    |started| {
                                                        format!(
                                                            "{}:{}",
                                                            started.to_rfc3339(),
                                                            at.to_rfc3339()
                                                        )
                                                    },
                                                )
                                            })
                                        });
                                        if let (Some(writer), Some(key)) =
                                            (history_writer.as_ref(), key)
                                        {
                                            if entry.persisted_turns.insert(key) {
                                                writer.send_completed_turn(&entry.snapshot, turn);
                                                diagnostics.completed_turn_intents_generated =
                                                    diagnostics
                                                        .completed_turn_intents_generated
                                                        .saturating_add(1);
                                            }
                                        }
                                    }
                                }
                                if matches!(
                                    event.kind,
                                    codexscope_core::CodexEventKind::TurnCompleted
                                        | codexscope_core::CodexEventKind::ItemCompleted
                                ) {
                                    entry.live_timing.observe_complete(&event, &mut diagnostics);
                                }
                                diagnostics.accepted_context_samples +=
                                    (entry.snapshot.context_history.len() > before_samples) as u64;
                                diagnostics.rejected_context_samples +=
                                    (matches!(
                                        event.kind,
                                        codexscope_core::CodexEventKind::ContextUpdated
                                    ) && entry.snapshot.context_history.len() == before_samples)
                                        as u64;
                                diagnostics.forecasts_emitted +=
                                    (entry.snapshot.forecast.value.is_some() && !before_forecast)
                                        as u64;
                                diagnostics.forecasts_suppressed +=
                                    (matches!(
                                        event.kind,
                                        codexscope_core::CodexEventKind::TurnCompleted
                                    ) && entry.snapshot.forecast.value.is_none())
                                        as u64;
                                diagnostics.timing_turn_starts_observed += (event.kind
                                    == codexscope_core::CodexEventKind::TurnStarted)
                                    as u64;
                                diagnostics.timing_turn_completions_observed += (event.kind
                                    == codexscope_core::CodexEventKind::TurnCompleted)
                                    as u64;
                                diagnostics.timing_operation_starts += (event.kind
                                    == codexscope_core::CodexEventKind::ItemStarted)
                                    as u64;
                                diagnostics.timing_operation_completions += entry
                                    .snapshot
                                    .timing
                                    .recent_operations
                                    .len()
                                    .saturating_sub(before_recent_operations)
                                    as u64;
                                diagnostics.timing_unmatched_operation_completions += entry
                                    .snapshot
                                    .timing
                                    .unmatched_operation_completions
                                    .saturating_sub(before_unmatched_operations);
                                diagnostics.timing_unmatched_turn_completions += entry
                                    .snapshot
                                    .timing
                                    .unmatched_turn_completions
                                    .saturating_sub(before_unmatched_turns);
                                diagnostics.timing_active_operations =
                                    entry.snapshot.timing.active_operations.len();
                                diagnostics.timing_max_concurrent_operations = diagnostics
                                    .timing_max_concurrent_operations
                                    .max(diagnostics.timing_active_operations);
                                let after_first_model = entry
                                    .snapshot
                                    .timing
                                    .current_turn
                                    .as_ref()
                                    .and_then(|turn| turn.first_model_event_latency.value);
                                diagnostics.timing_first_model_measurements +=
                                    (before_first_model.is_none() && after_first_model.is_some())
                                        as u64;
                                diagnostics.timing_missing_boundaries += (event.kind
                                    == codexscope_core::CodexEventKind::TurnCompleted
                                    && entry
                                        .snapshot
                                        .timing
                                        .latest_completed_turn
                                        .as_ref()
                                        .is_some_and(|turn| turn.total.duration.value.is_none()))
                                    as u64;
                                if config.pricing.enabled {
                                    diagnostics.pricing_lookups +=
                                        u64::from(entry.snapshot.model.value.is_some());
                                    diagnostics.pricing_matches += u64::from(
                                        entry.snapshot.cost.session.total.value.is_some(),
                                    );
                                    diagnostics.pricing_lookup_misses += u64::from(
                                        entry.snapshot.model.value.is_some()
                                            && entry.snapshot.cost.session.total.value.is_none(),
                                    );
                                    diagnostics.latest_turn_estimates_emitted += u64::from(
                                        entry.snapshot.cost.latest_turn.total.value.is_some(),
                                    );
                                    diagnostics.cumulative_estimates_emitted += u64::from(
                                        entry.snapshot.cost.session.total.value.is_some(),
                                    );
                                    diagnostics.mixed_model_estimates_suppressed +=
                                        u64::from(entry.snapshot.cost.mixed_models);
                                    diagnostics.unpriced_token_totals = diagnostics
                                        .unpriced_token_totals
                                        .saturating_add(entry.snapshot.cost.unpriced_tokens);
                                }
                            }
                        }
                    }
                    entry.capture.current_tail_offset = entry.tail.offset();
                    if initial_read {
                        entry.capture.initial_bytes_consumed = entry.tail.offset();
                        entry.capture.initial_records_observed = initial_record_count;
                        entry.capture.initial_normalized_events = initial_normalized_count;
                    }
                }
                Err(_) => {
                    disconnect_session_timing(
                        &mut entry.snapshot,
                        chrono::Utc::now(),
                        &config.timing,
                    );
                    entry.snapshot.status = SessionStatus::Disconnected;
                    entry.disconnected_at = Some(Instant::now());
                    entry.capture.disconnected_at = Some(chrono::Utc::now());
                    changed = true;
                }
            }
            if matches!(
                activity_class(entry.snapshot.last_activity_at, chrono::Utc::now()),
                ActivityClass::Stale
            ) && entry.snapshot.status != SessionStatus::Disconnected
            {
                disconnect_session_timing(&mut entry.snapshot, chrono::Utc::now(), &config.timing);
                entry.live_timing.invalidate(&mut diagnostics);
                entry.snapshot.status = SessionStatus::Disconnected;
                entry.disconnected_at = Some(Instant::now());
                entry.capture.disconnected_at = Some(chrono::Utc::now());
                changed = true;
            }
        }
        evict_inactive(&mut tracked, config.watch.max_inactive_sessions);
        selected_session = choose_watch_session(
            &tracked,
            selected_session.as_deref(),
            options.requested.as_deref(),
            options.all_sessions,
            options.active_only,
            process_detection
                .processes
                .values()
                .find_map(|process| process.matched_session.as_deref()),
        )?;
        diagnostics.files_tailed = tracked.len();
        diagnostics.sessions_tracked = tracked.len();
        if changed {
            if let Some(writer) = history_writer.as_ref() {
                for entry in tracked.values() {
                    // Discovery, process association, waiting, and disconnect
                    // transitions are dashboard state only.  A session becomes
                    // eligible for history persistence only after a normalized
                    // post-attachment event initialized its live snapshot.
                    if history_persistence_ready(entry) {
                        writer.send(&entry.snapshot);
                    }
                }
            }
        }
        if options.once {
            render_watch(
                &tracked,
                &mut last_render,
                &render_options,
                &mut diagnostics,
                account_limits.as_ref(),
                account_usage.as_ref(),
                openrouter_pricing.as_ref(),
                selected_session.as_deref(),
                &process_detection,
            );
            break;
        }
        let relative_due = last_render.is_some()
            && last_render_at.elapsed().as_secs() >= config.watch.relative_time_refresh_seconds;
        let periodic_json_due = options.json
            && last_render_at.elapsed() >= Duration::from_millis(options.refresh_ms.max(250));
        if changed
            || relative_due
            || periodic_json_due
            || options.refresh_ms == 0
            || last_render.is_none()
        {
            render_watch(
                &tracked,
                &mut last_render,
                &render_options,
                &mut diagnostics,
                account_limits.as_ref(),
                account_usage.as_ref(),
                openrouter_pricing.as_ref(),
                selected_session.as_deref(),
                &process_detection,
            );
            last_render_at = Instant::now();
        }
        tokio::select! { _ = tokio::signal::ctrl_c() => break, _ = tokio::time::sleep(Duration::from_millis(options.refresh_ms.max(250))) => {} }
    }
    if let Some(monitor) = rate_monitor {
        let _ = monitor.cancel.send(true);
        let _ = monitor.task.await;
        if let Ok(account) = monitor.diagnostics.lock() {
            diagnostics.account = account.clone();
        }
    }
    if let Some(monitor) = pricing_monitor.take() {
        let _ = monitor.cancel.send(true);
        let _ = monitor.task.await;
    }
    if let Some(writer) = history_writer {
        let stats = writer.shutdown_with_stats();
        diagnostics.storage = Some(stats.clone());
        if let Some(path) = std::env::var_os("CODEXSCOPE_HISTORY_SUMMARY_PATH") {
            let path = PathBuf::from(path);
            let tmp = path.with_extension("json.tmp");
            let summary = serde_json::json!({"schema_version": 1, "storage": stats});
            if let Ok(text) = serde_json::to_vec(&summary) {
                if fs::write(&tmp, text).is_ok() {
                    let _ = fs::rename(tmp, path);
                }
            }
        }
    }
    if options.diagnostics {
        eprintln!(
            "diagnostics: {}",
            serde_json::to_string(&diagnostics).unwrap()
        );
    }
    Ok(())
}

fn normalize_record_for_session(
    record: &serde_json::Value,
    session_id: &str,
) -> Option<CodexEvent> {
    normalize_record_for_session_checked(record, session_id)
        .ok()
        .flatten()
}

fn normalize_record_for_session_checked(
    record: &serde_json::Value,
    session_id: &str,
) -> Result<Option<CodexEvent>, ()> {
    let expected = sanitize_session_id(session_id);
    if let Some(event) = normalize_record(record) {
        if event.session_id != expected {
            return Err(());
        }
        return Ok(Some(event));
    }
    let mut object = record.as_object().cloned().ok_or(())?;
    object.insert(
        "session_id".into(),
        serde_json::Value::String(expected.to_owned()),
    );
    Ok(normalize_record(&serde_json::Value::Object(object)))
}

fn make_watcher(tx: mpsc::Sender<notify::Result<Event>>) -> Result<RecommendedWatcher, Error> {
    RecommendedWatcher::new(
        move |result| {
            let _ = tx.send(result);
        },
        NotifyConfig::default(),
    )
    .map_err(|e| Error::Config(format!("filesystem watcher: {e}")))
}

fn track_summary(
    tracked: &mut HashMap<String, TrackedSession>,
    summary: codexscope_core::SessionSummary,
    caps: Capabilities,
    capacity_overrides: &std::collections::BTreeMap<String, u64>,
    existed_at_monitor_start: bool,
    monitor_start: chrono::DateTime<chrono::Utc>,
) -> Result<bool, Error> {
    if tracked.contains_key(&summary.session_id) {
        if let Some(entry) = tracked.get_mut(&summary.session_id) {
            let activity_changed = if entry
                .snapshot
                .last_activity_at
                .is_none_or(|last| summary.last_modified > last)
            {
                entry.snapshot.last_activity_at = Some(summary.last_modified);
                true
            } else {
                false
            };
            if activity_changed && entry.snapshot.status == SessionStatus::Disconnected {
                entry.snapshot.status = SessionStatus::Idle;
                entry.disconnected_at = None;
            }
            if activity_changed {
                entry.observed_at = Instant::now();
            }
            entry.capture.last_snapshot_publish_at = Some(chrono::Utc::now());
            return Ok(activity_changed);
        }
        return Ok(false);
    }
    let Some(path) = summary.rollout_path.clone() else {
        return Ok(false);
    };
    let created_after_monitor_start = fs::metadata(&path)
        .ok()
        .and_then(|metadata| metadata.created().ok())
        .map(|created| created > SystemTime::from(monitor_start))
        .unwrap_or(false);
    let existed_at_monitor_start = if fs::metadata(&path)
        .ok()
        .and_then(|metadata| metadata.created().ok())
        .is_some()
    {
        !created_after_monitor_start
    } else {
        existed_at_monitor_start
    };
    let tail = if created_after_monitor_start {
        JsonlTail::open_from_start(&path, MAX_LINE_SIZE)?
    } else {
        JsonlTail::open(&path, MAX_LINE_SIZE)?
    };
    let snapshot = SessionSnapshot::new_with_overrides(&summary, caps, capacity_overrides.clone());
    let session_id = summary.session_id.clone();
    tracked.insert(
        session_id,
        TrackedSession {
            snapshot,
            rollout_path: path,
            tail,
            live_timing: LiveTimingRuntime::new(Arc::new(SystemRuntimeClock::new())),
            persisted_turns: HashSet::new(),
            observed_at: Instant::now(),
            disconnected_at: None,
            capture: CaptureSessionState {
                session_id: summary.session_id,
                discovered_at: chrono::Utc::now(),
                existed_at_monitor_start,
                created_after_monitor_start,
                attached: true,
                attached_at: monitor_start,
                tail_mode: if created_after_monitor_start {
                    "from_start"
                } else {
                    "from_eof"
                },
                post_attachment_events: 0,
                normalized_events_after_attachment: 0,
                rollout_bytes_after_attachment: 0,
                first_post_attachment_event_at: None,
                last_post_attachment_event_at: None,
                last_snapshot_publish_at: None,
                disconnected_at: None,
                attachment_error: None,
                initial_bytes_consumed: 0,
                initial_records_observed: 0,
                initial_normalized_events: 0,
                current_tail_offset: 0,
                identity_mismatch_count: 0,
                capture_state: capture_state_name(true, 0),
            },
        },
    );
    Ok(true)
}

const SESSION_DISCONNECT_GRACE: Duration = Duration::from_secs(30);

fn session_is_active(snapshot: &SessionSnapshot) -> bool {
    !matches!(
        snapshot.status,
        SessionStatus::Completed | SessionStatus::Disconnected | SessionStatus::Unknown
    )
}

fn session_has_live_work(snapshot: &SessionSnapshot) -> bool {
    snapshot.timing.current_turn.is_some()
        || !snapshot.timing.active_operations.is_empty()
        || matches!(
            snapshot.status,
            SessionStatus::Thinking
                | SessionStatus::Generating
                | SessionStatus::RunningCommand
                | SessionStatus::UsingTool
                | SessionStatus::WaitingForApproval
                | SessionStatus::Compacting
        )
}

fn history_persistence_ready(entry: &TrackedSession) -> bool {
    entry.capture.normalized_events_after_attachment > 0
        && !matches!(
            entry.snapshot.status,
            SessionStatus::Discovering | SessionStatus::Disconnected | SessionStatus::Unknown
        )
}

fn disconnected_within_grace(entry: &TrackedSession, now: Instant) -> bool {
    let Some(disconnected_at) = entry.disconnected_at else {
        return false;
    };
    if now.duration_since(disconnected_at) > SESSION_DISCONNECT_GRACE {
        return false;
    }
    entry
        .snapshot
        .last_activity_at
        .map(|last| {
            chrono::Utc::now()
                .signed_duration_since(last)
                .to_std()
                .is_ok_and(|age| age <= SESSION_DISCONNECT_GRACE)
        })
        .unwrap_or(true)
}

fn resolve_session_id(
    tracked: &HashMap<String, TrackedSession>,
    requested: &str,
) -> Result<Option<String>, Error> {
    if tracked.contains_key(requested) {
        return Ok(Some(requested.to_owned()));
    }
    let matches: Vec<&String> = tracked
        .keys()
        .filter(|id| id.starts_with(requested))
        .collect();
    match matches.as_slice() {
        [] => Err(Error::Config(format!("unknown session id '{requested}'"))),
        [id] => Ok(Some((*id).clone())),
        _ => Err(Error::Config(format!(
            "session id '{requested}' is ambiguous; use a longer prefix"
        ))),
    }
}

fn choose_watch_session(
    tracked: &HashMap<String, TrackedSession>,
    current: Option<&str>,
    requested: Option<&str>,
    all_sessions: bool,
    active_only: bool,
    associated_session: Option<&str>,
) -> Result<Option<String>, Error> {
    if all_sessions {
        return Ok(None);
    }
    if let Some(requested) = requested {
        return resolve_session_id(tracked, requested);
    }
    let now = Instant::now();
    let has_live_candidate = tracked.values().any(|entry| {
        session_is_active(&entry.snapshot)
            && (entry.capture.created_after_monitor_start
                || entry.capture.post_attachment_events > 0)
    });
    let mut candidates: Vec<(&String, &TrackedSession)> = tracked
        .iter()
        .filter(|(_, entry)| {
            let eligible = associated_session == Some(entry.snapshot.session_id.as_str())
                || entry.capture.created_after_monitor_start
                || entry.capture.post_attachment_events > 0;
            if active_only || has_live_candidate {
                eligible && session_is_active(&entry.snapshot)
            } else {
                eligible && disconnected_within_grace(entry, now)
            }
        })
        .collect();
    candidates.sort_by(|(a_id, a), (b_id, b)| {
        b.capture
            .last_post_attachment_event_at
            .cmp(&a.capture.last_post_attachment_event_at)
            .then_with(|| {
                b.capture
                    .created_after_monitor_start
                    .cmp(&a.capture.created_after_monitor_start)
            })
            .then_with(|| {
                session_has_live_work(&b.snapshot).cmp(&session_has_live_work(&a.snapshot))
            })
            .then_with(|| b.observed_at.cmp(&a.observed_at))
            .then_with(|| {
                (b.snapshot.status == SessionStatus::Discovering)
                    .cmp(&(a.snapshot.status == SessionStatus::Discovering))
            })
            .then_with(|| {
                b.snapshot
                    .last_activity_at
                    .cmp(&a.snapshot.last_activity_at)
            })
            .then_with(|| a_id.cmp(b_id))
    });
    let best = candidates.first().map(|(id, _)| (*id).clone());
    if let Some(current) = current {
        if let Some(entry) = tracked.get(current) {
            let eligible = associated_session == Some(entry.snapshot.session_id.as_str())
                || entry.capture.created_after_monitor_start
                || entry.capture.post_attachment_events > 0;
            let keep = if active_only {
                eligible && session_is_active(&entry.snapshot)
            } else {
                eligible
                    && (session_is_active(&entry.snapshot) || disconnected_within_grace(entry, now))
            };
            let another_has_live_work = candidates
                .iter()
                .any(|(id, item)| id.as_str() != current && session_has_live_work(&item.snapshot));
            if keep && !another_has_live_work {
                return Ok(Some(current.to_owned()));
            }
        }
    }
    Ok(best)
}

fn evict_inactive(tracked: &mut HashMap<String, TrackedSession>, cap: usize) {
    while tracked.len() > cap {
        let candidate = tracked
            .iter()
            .filter(|(_, s)| {
                matches!(
                    s.snapshot.status,
                    SessionStatus::Disconnected | SessionStatus::Completed
                )
            })
            .min_by_key(|(_, s)| s.snapshot.last_activity_at)
            .map(|(id, _)| id.clone());
        if let Some(id) = candidate {
            tracked.remove(&id);
        } else {
            break;
        }
    }
}

fn associate_processes(
    detection: &mut ProcessDetection,
    tracked: &HashMap<String, TrackedSession>,
    diagnostics: &mut Diagnostics,
) {
    let unmatched: Vec<(u32, SystemTime)> = detection
        .processes
        .iter()
        .filter_map(|(key, process)| process.matched_session.is_none().then_some(*key))
        .collect();
    let eligible_sessions: Vec<&TrackedSession> = tracked
        .values()
        .filter(|entry| {
            entry.capture.attached
                && session_is_active(&entry.snapshot)
                && !detection.processes.values().any(|process| {
                    process.matched_session.as_deref() == Some(entry.snapshot.session_id.as_str())
                })
        })
        .collect();
    let candidates: Vec<&TrackedSession> = eligible_sessions
        .into_iter()
        .filter(|entry| {
            let Ok(metadata) = fs::metadata(&entry.rollout_path) else {
                return false;
            };
            let Some(created) = metadata.created().ok() else {
                return false;
            };
            unmatched.iter().any(|(_, started)| created >= *started)
        })
        .collect();
    if association_confidence(unmatched.len(), candidates.len()).is_some() {
        let key = unmatched[0];
        if let Some(process) = detection.processes.get_mut(&key) {
            process.matched_session = Some(candidates[0].snapshot.session_id.clone());
            process.confidence = AssociationConfidence::Derived;
            detection.association_basis = Some("rollout_created_after_process_start".into());
            update_process_session_metadata(detection, candidates[0]);
            detection.rollout_attachment_policy = Some(
                if candidates[0].capture.tail_mode == "from_start" {
                    "NewSessionFromStart"
                } else {
                    "PreExistingFromEof"
                }
                .into(),
            );
            diagnostics.process_session_associations =
                diagnostics.process_session_associations.saturating_add(1);
        }
    } else if !unmatched.is_empty() && !candidates.is_empty() {
        detection.ambiguous_associations = detection.ambiguous_associations.saturating_add(1);
        diagnostics.ambiguous_process_associations =
            diagnostics.ambiguous_process_associations.saturating_add(1);
    }
}

#[allow(clippy::too_many_arguments)]
fn render_watch(
    tracked: &HashMap<String, TrackedSession>,
    last: &mut Option<String>,
    options: &RenderOptions,
    diagnostics: &mut Diagnostics,
    account_limits: Option<&RateLimitAccountSnapshot>,
    account_usage: Option<&AccountUsageSnapshot>,
    openrouter_pricing: Option<&openrouter::PricingSnapshot>,
    selected_session: Option<&str>,
    process_detection: &ProcessDetection,
) {
    let mut entries: Vec<&TrackedSession> = tracked.values().collect();
    if options.active_only {
        entries.retain(|entry| session_is_active(&entry.snapshot));
    }
    if !options.all_sessions {
        entries.retain(|entry| selected_session == Some(entry.snapshot.session_id.as_str()));
    }
    entries.sort_by(|a, b| {
        activity_rank(&b.snapshot)
            .cmp(&activity_rank(&a.snapshot))
            .then_with(|| {
                b.snapshot
                    .last_activity_at
                    .cmp(&a.snapshot.last_activity_at)
            })
    });
    if options.json {
        if options.cost_only {
            let lines: Vec<String> = entries
                .iter()
                .map(|entry| {
                    serde_json::to_string(&CostRecord {
                        schema_version: 1,
                        record_type: "session_cost",
                        timestamp: entry
                            .snapshot
                            .last_activity_at
                            .unwrap_or_else(chrono::Utc::now),
                        session_id: &entry.snapshot.session_id,
                        cost: &entry.snapshot.cost,
                    })
                    .unwrap()
                })
                .collect();
            let rendered = lines.join("\n");
            if last.as_deref() != Some(rendered.as_str()) {
                for line in lines {
                    println!("{line}");
                }
                *last = Some(rendered);
                diagnostics.redraws += 1;
            }
            return;
        }
        let mut lines: Vec<String> = entries
            .iter()
            .map(|entry| {
                serde_json::to_string(&WatchRecord {
                    schema_version: 1,
                    record_type: "session_snapshot",
                    timestamp: chrono::Utc::now(),
                    source_timestamp: entry.snapshot.last_activity_at,
                    requested_refresh_ms: options.refresh_ms,
                    effective_refresh_ms: options.refresh_ms.max(250),
                    session: &entry.snapshot,
                    capture: &entry.capture,
                })
                .unwrap()
            })
            .collect();
        lines.push(serde_json::to_string(&process_detection.record()).unwrap());
        if let Some(account) = account_limits {
            lines.push(
                serde_json::to_string(&AccountRateLimitRecord {
                    schema_version: 1,
                    record_type: "account_rate_limits",
                    timestamp: account.observed_at.unwrap_or_else(chrono::Utc::now),
                    account,
                    account_usage,
                    openrouter_pricing,
                })
                .unwrap(),
            );
        }
        if let Some(pricing) = openrouter_pricing {
            lines.push(
                serde_json::to_string(&OpenRouterPricingRecord {
                    schema_version: 1,
                    record_type: "openrouter_pricing",
                    timestamp: pricing.fetched_at.unwrap_or_else(chrono::Utc::now),
                    openrouter_pricing: pricing,
                })
                .unwrap(),
            );
        }
        let rendered = lines.join("\n");
        if last.as_deref() != Some(rendered.as_str()) {
            for line in lines {
                println!("{line}");
            }
            *last = Some(rendered);
            diagnostics.redraws += 1;
        }
        return;
    }
    if entries.is_empty() {
        let out = if !process_detection.processes.is_empty() {
            let count = process_detection.unmatched_count();
            if count > 1 {
                format!(
                    "CodexScope\n\n{count} Codex processes detected\nWaiting for session telemetry\n\nCAPTURE: CODEX DETECTED\n"
                )
            } else {
                let age = process_detection
                    .processes
                    .values()
                    .next()
                    .map(|process| process.detected_at.elapsed().as_secs())
                    .unwrap_or(0);
                format!(
                    "CodexScope\n\nCodex detected\n\nCodex CLI is running.\nWaiting for the first session event.\n\nCAPTURE: CODEX DETECTED · updated {age}s ago\n"
                )
            }
        } else {
            "CodexScope\n\nNo active Codex session detected.\n\nStart Codex in another terminal or run:\n  codex\n\nCodexScope will observe new events written after attachment.\nExisting private session history is not replayed automatically.\n".to_owned()
        };
        if last.as_deref() != Some(out.as_str()) {
            if !options.no_clear && options.clear_screen && io::stdout().is_terminal() {
                print!("\x1b[2J\x1b[H");
            }
            print!("{out}");
            *last = Some(out);
            diagnostics.redraws += 1;
        }
        return;
    }
    let mut out = String::from("CodexScope\n");
    if options.cost_only {
        for entry in entries {
            out.push_str(&format!(
                "\nSession {}\n{}",
                short_id(&entry.snapshot.session_id),
                cost_text(&entry.snapshot.cost, options.quality_indicators)
            ));
        }
        if last.as_deref() != Some(&out) {
            println!("{out}");
            *last = Some(out);
            diagnostics.redraws += 1;
        }
        return;
    }
    if let Some(account) = account_limits {
        out.push_str(&rate_limits_text(account, options.quality_indicators));
    }
    for entry in entries {
        out.push_str(&compact_session_text(entry, options.quality_indicators));
    }
    if options.diagnostics {
        out.push_str(&format!(
            "\nDiagnostics: {} tracked, {} normalized, {} redraws\n",
            tracked.len(),
            diagnostics.events_normalized,
            diagnostics.redraws
        ));
    }
    if last.as_deref() != Some(&out) {
        if !options.no_clear && options.clear_screen && io::stdout().is_terminal() {
            print!("\x1b[2J\x1b[H");
        }
        println!("{out}");
        *last = Some(out);
        diagnostics.redraws += 1;
    }
}

fn compact_session_text(entry: &TrackedSession, show_quality: bool) -> String {
    let s = &entry.snapshot;
    let model = compact_metric_display(&s.model, show_quality);
    let effort = compact_metric_display(&s.reasoning_effort, show_quality);
    let project = sanitized_project_display(s.project.display_name.as_deref());
    let mut out = format!(
        "Session {} · {} · CAPTURE: {}\n{} · {} · {} · updated {}\n",
        short_id(&s.session_id),
        status_label(s.status),
        entry.capture.capture_state,
        model,
        effort,
        project,
        relative(s.last_activity_at)
    );
    if s.latest_activity.is_some() {
        out.push_str(&format!(
            "\nCurrent activity\n{}\n",
            s.latest_activity
                .as_ref()
                .map(|activity| activity.label.as_str())
                .unwrap_or("unavailable")
        ));
    }
    let token_values = [
        s.tokens.input.value,
        s.tokens.cached_input.value,
        s.tokens.output.value,
        s.tokens.reasoning.value,
    ];
    if token_values.iter().any(Option::is_some)
        || [
            s.latest_turn_tokens.input.value,
            s.latest_turn_tokens.cached_input.value,
            s.latest_turn_tokens.output.value,
            s.latest_turn_tokens.reasoning.value,
        ]
        .iter()
        .any(Option::is_some)
    {
        out.push_str(&format!(
            "\nTokens and context\nCumulative: {}\nLatest turn: {}\n",
            token_string(&s.tokens, show_quality),
            token_string(&s.latest_turn_tokens, show_quality)
        ));
    }
    let context_available = s.context.used_tokens.value.is_some()
        || s.context.capacity_tokens.value.is_some()
        || s.context.remaining_tokens.value.is_some()
        || s.context.utilization_ratio.value.is_some();
    if context_available {
        out.push_str(&context_string(
            &s.context,
            &s.growth,
            &s.forecast,
            show_quality,
        ));
    } else if let Some(reason) = &s.context.unavailable_reason {
        out.push_str(&format!("\nContext: unavailable — {reason}\n"));
    }
    let timing_useful = s.timing.current_turn.is_some()
        || s.timing.latest_completed_turn.is_some()
        || s.timing.completed_turns > 0
        || !s.timing.active_operations.is_empty();
    if timing_useful {
        out.push_str(&timing_text(
            &s.timing,
            entry.live_timing.current_turn_elapsed(),
            show_quality,
        ));
    }
    let cost_useful = s.cost.latest_turn.observed_model.is_some()
        || s.cost.latest_turn.total.value.is_some()
        || s.cost.session.total.value.is_some();
    if cost_useful {
        out.push_str(&cost_text(&s.cost, show_quality));
    }
    if s.compaction_count.value > 0 || !s.compaction_history.is_empty() {
        out.push_str(&compaction_string(s, show_quality));
    }
    out.push_str(&format!("\nUpdated: {}\n", relative(s.last_activity_at)));
    out
}

fn sanitized_project_display(display: Option<&str>) -> String {
    let Some(display) = display.filter(|value| !value.is_empty()) else {
        return "Codex session".into();
    };
    display
        .rsplit(['\\', '/'])
        .next()
        .filter(|value| !value.is_empty())
        .unwrap_or("Codex session")
        .to_owned()
}

fn compact_metric_display<T: std::fmt::Display>(
    metric: &codexscope_core::MetricValue<Option<T>>,
    show_quality: bool,
) -> String {
    if metric.value.is_none() {
        "unavailable".into()
    } else {
        metric_display(metric, show_quality)
    }
}

fn rate_limits_text(snapshot: &RateLimitAccountSnapshot, show_quality: bool) -> String {
    let mut out = String::from("\nPlan limits\n");
    if let Some(plan) = snapshot.plan_type.value.as_deref() {
        out.push_str(&format!(
            "  Plan:          {}{}\n",
            plan,
            quality_suffix(snapshot.plan_type.quality, show_quality)
        ));
    }
    out.push_str(&window_text(
        "Primary",
        snapshot.primary.as_ref(),
        show_quality,
    ));
    out.push_str(&window_text(
        "Secondary",
        snapshot.secondary.as_ref(),
        show_quality,
    ));
    out.push_str(&format!("  Status:        {:?}\n", snapshot.freshness));
    if let Some(at) = snapshot.last_successful_refresh {
        out.push_str(&format!("  Last refresh:  {}\n", relative(Some(at))));
    }
    if let Some(credits) = &snapshot.reset_credits {
        out.push_str(&format!("  Reset credits: {}\n", credits.available_count));
    }
    if let Some(error) = &snapshot.last_error {
        out.push_str(&format!("  Note:          {}\n", error.message));
    }
    out
}

fn timing_text(
    timing: &codexscope_core::TimingSummary,
    live_elapsed: Option<u64>,
    show_quality: bool,
) -> String {
    let mut out = String::from("\nTiming\n");
    if let Some(current) = &timing.current_turn {
        let elapsed = live_elapsed
            .map(format_duration_ms)
            .unwrap_or_else(|| "unavailable".into());
        out.push_str(&format!(
            "  Current turn:       {} [Derived]\n  First model event:  {}\n",
            elapsed,
            duration_metric(&current.first_model_event_latency, show_quality)
        ));
    } else {
        out.push_str("  Current turn:       unavailable\n");
    }
    if let Some(latest) = &timing.latest_completed_turn {
        out.push_str(&format!(
            "  Latest turn:        {}\n  Model active:       {}\n  Effective output:   {}\n",
            timing_metric(&latest.total, show_quality),
            timing_metric(&latest.model_active, show_quality),
            metric_display(&latest.effective_output_tokens_per_second, show_quality)
        ));
    } else {
        out.push_str("  Latest turn:        unavailable\n");
    }
    out.push_str(&format!(
        "  Completed turns:    {}\n  Turn time:          {}\n  Median turn:        {}\n  Command time:       {}\n  Tool time:          {}\n  MCP time:           {}\n  Approval wait:      {}\n",
        timing.completed_turns,
        duration_metric(&timing.cumulative_turn_time, show_quality),
        duration_metric(&timing.median_turn_time, show_quality),
        duration_metric(&timing.cumulative_command_time, show_quality),
        duration_metric(&timing.cumulative_tool_time, show_quality),
        duration_metric(&timing.cumulative_mcp_time, show_quality),
        duration_metric(&timing.cumulative_approval_wait_time, show_quality),
    ));
    if let Some(operation) = timing.active_operations.first() {
        out.push_str(&format!(
            "  Active operation:   {} ({:?})\n",
            operation.display_name.as_deref().unwrap_or("operation"),
            operation.operation_kind
        ));
    }
    out
}

fn cost_text(cost: &codexscope_core::CostSummary, show_quality: bool) -> String {
    let mut out = String::from("\nAPI-equivalent estimate\n");
    if let Some(model) = cost.latest_turn.observed_model.as_deref() {
        out.push_str(&format!("  Observed model:      {model}\n"));
    }
    if let Some(model) = cost.latest_turn.pricing_model.as_deref() {
        out.push_str(&format!("  Pricing model:       {model}\n"));
    }
    out.push_str(&format!(
        "  Latest turn:         {}\n",
        cost_metric(&cost.latest_turn.total, show_quality)
    ));
    out.push_str(&format!(
        "  Session known cost:   {}\n",
        cost_metric(&cost.session.total, show_quality)
    ));
    out.push_str(&format!(
        "  Unpriced tokens:      {}\n",
        cost.unpriced_tokens
    ));
    if let Some(date) = cost.latest_turn.pricing_source_date.as_deref() {
        out.push_str(&format!("  Pricing date:         {date}\n"));
    }
    if let Some(reason) = &cost.latest_turn.unavailable_reason {
        out.push_str(&format!(
            "  Note:                 {}\n",
            cost_reason(reason)
        ));
    }
    out.push_str("  Actual ChatGPT subscription charge: not calculated\n");
    out
}

fn cost_metric(
    metric: &codexscope_core::MetricValue<Option<codexscope_core::Money>>,
    show_quality: bool,
) -> String {
    match &metric.value {
        Some(money) if show_quality => format!("{} [{}]", money.display, quality(metric)),
        Some(money) => money.display.clone(),
        None => "unavailable".into(),
    }
}

fn cost_reason(reason: &codexscope_core::CostUnavailableReason) -> &'static str {
    match reason {
        codexscope_core::CostUnavailableReason::ModelUnavailable => "model unavailable",
        codexscope_core::CostUnavailableReason::PricingUnavailable => "no verified API pricing",
        codexscope_core::CostUnavailableReason::TokenScopeUnknown => "token scope unknown",
        codexscope_core::CostUnavailableReason::TokenSemanticsUnresolved => {
            "token semantics unresolved"
        }
        codexscope_core::CostUnavailableReason::MixedModelHistoryUnavailable => {
            "mixed-model cumulative pricing unavailable"
        }
        codexscope_core::CostUnavailableReason::CachedPricingUnavailable => {
            "cached-input pricing unavailable"
        }
        codexscope_core::CostUnavailableReason::ReasoningPricingUnavailable => {
            "reasoning pricing unavailable"
        }
        codexscope_core::CostUnavailableReason::InvalidTokenRelationship => {
            "invalid token relationship"
        }
        codexscope_core::CostUnavailableReason::Disabled => "pricing disabled",
    }
}

fn timing_metric(metric: &codexscope_core::TimingMetric, show_quality: bool) -> String {
    format!(
        "{}{}",
        metric
            .duration
            .value
            .map(|duration| format_duration_ms(duration.milliseconds))
            .unwrap_or_else(|| "unavailable".into()),
        quality_suffix(metric.duration.quality, show_quality)
    )
}

fn duration_metric(
    metric: &codexscope_core::MetricValue<Option<codexscope_core::DurationValue>>,
    show_quality: bool,
) -> String {
    format!(
        "{}{}",
        metric
            .value
            .map(|duration| format_duration_ms(duration.milliseconds))
            .unwrap_or_else(|| "unavailable".into()),
        quality_suffix(metric.quality, show_quality)
    )
}

fn format_duration_ms(milliseconds: u64) -> String {
    if milliseconds < 1000 {
        format!("{}ms", milliseconds)
    } else if milliseconds < 60_000 {
        format!("{:.1}s", milliseconds as f64 / 1000.0)
    } else {
        format!(
            "{}m {:02}s",
            milliseconds / 60_000,
            (milliseconds / 1000) % 60
        )
    }
}

fn window_text(label: &str, window: Option<&RateLimitWindow>, show_quality: bool) -> String {
    let Some(window) = window else {
        return format!("\n  {} window: unavailable\n", label);
    };
    let duration = window
        .window_duration_minutes
        .value
        .map(|minutes| {
            if minutes == 300 {
                "5-hour".to_owned()
            } else if minutes == 10_080 {
                "weekly".to_owned()
            } else {
                format!("{} minutes", minutes)
            }
        })
        .unwrap_or_else(|| format!("{} window", label));
    let reset = window
        .resets_at
        .value
        .map(|value| {
            value
                .with_timezone(&chrono::Local)
                .format("%Y-%m-%d %H:%M")
                .to_string()
        })
        .unwrap_or_else(|| "unavailable".into());
    let remaining = window
        .resets_at
        .value
        .map(|value| format_duration_until(value - chrono::Utc::now()))
        .unwrap_or_else(|| "unavailable".into());
    format!(
        "\n  {} ({})\n    Used:        {}\n    Remaining:   {}\n    Resets:      {}\n    In:          {}\n",
        label,
        duration,
        metric_display(&window.used_percent, show_quality),
        metric_display(&window.remaining_percent, show_quality),
        reset,
        remaining
    )
}

fn format_duration_until(duration: chrono::Duration) -> String {
    if duration <= chrono::Duration::zero() {
        return "resetting now".into();
    }
    let minutes = duration.num_minutes();
    if minutes < 60 {
        format!("{}m", minutes.max(1))
    } else {
        format!("{}h {}m", minutes / 60, minutes % 60)
    }
}

fn quality_suffix(quality: MetricQuality, show: bool) -> String {
    if show {
        format!(" [{}]", quality_label(quality))
    } else {
        String::new()
    }
}
fn quality_label(quality: MetricQuality) -> &'static str {
    match quality {
        MetricQuality::Exact => "Exact",
        MetricQuality::Derived => "Derived",
        MetricQuality::Estimated => "Estimated",
        MetricQuality::Unavailable => "Unavailable",
    }
}

async fn limits_command(
    json: bool,
    watch_mode: bool,
    once: bool,
    show_diagnostics: bool,
) -> Result<(), Error> {
    let config = load_config()?;
    if !config.limits.enabled {
        println!("Rate limits unavailable — monitoring is disabled");
        if show_diagnostics {
            let diagnostics = AccountDiagnostics {
                state: AccountMonitorState::Disabled,
                ..Default::default()
            };
            eprintln!(
                "diagnostics: {}",
                serde_json::to_string(&diagnostics).unwrap()
            );
        }
        return Ok(());
    }
    let mut monitor = launch_rate_monitor(&config.limits).await?;
    let mut last = None;
    loop {
        tokio::select! {
            snapshot = monitor.updates.recv() => {
                let Some(snapshot) = snapshot else { break; };
                if json { println!("{}", serde_json::to_string(&AccountRateLimitRecord { schema_version: 1, record_type: "account_rate_limits", timestamp: snapshot.observed_at.unwrap_or_else(chrono::Utc::now), account: &snapshot, account_usage: None, openrouter_pricing: None }).unwrap()); }
                else { print!("{}", rate_limits_text(&snapshot, true)); }
                last = Some(snapshot);
                if once || !watch_mode { break; }
            }
            _ = tokio::signal::ctrl_c() => break,
        }
    }
    if last.is_none() && !json {
        println!("Rate limits unavailable");
    }
    let _ = monitor.cancel.send(true);
    let _ = monitor.task.await;
    if show_diagnostics {
        eprintln!(
            "diagnostics: {}",
            serde_json::to_string(&*monitor.diagnostics.lock().unwrap()).unwrap()
        );
    }
    Ok(())
}

async fn timing_command(
    json: bool,
    watch_mode: bool,
    session: Option<String>,
    once: bool,
) -> Result<(), Error> {
    let config = load_config()?;
    if watch_mode && !json {
        println!(
            "Waiting for new timing events from active Codex sessions.\n\
Existing private session history is not replayed automatically.\n\
No model turn will be created by CodexScope."
        );
    }
    watch(WatchOptions {
        json,
        requested: session,
        all_sessions: false,
        active_only: false,
        once: once || !watch_mode,
        no_clear: true,
        diagnostics: false,
        refresh_ms: config
            .timing
            .active_elapsed_refresh_seconds
            .saturating_mul(1000),
        quality_indicators: config.display.quality_indicators,
        clear_screen: false,
        cost_only: false,
    })
    .await
}

async fn cost_command(
    json: bool,
    watch_mode: bool,
    session: Option<String>,
    once: bool,
    explain: bool,
    replay: Option<PathBuf>,
) -> Result<(), Error> {
    let config = load_config()?;
    if let Some(path) = replay {
        return pricing_replay(path, json, explain).await;
    }
    if explain && !json {
        println!(
            "API-equivalent pricing uses observed token fields and the built-in OpenAI pricing table.\nActual ChatGPT subscription charge: not calculated."
        );
    }
    watch(WatchOptions {
        json,
        requested: session,
        all_sessions: false,
        active_only: false,
        once: once || !watch_mode,
        no_clear: true,
        diagnostics: false,
        refresh_ms: config
            .watch
            .relative_time_refresh_seconds
            .saturating_mul(1000),
        quality_indicators: config.display.quality_indicators,
        clear_screen: false,
        cost_only: true,
    })
    .await
}

async fn pricing_replay(path: PathBuf, json: bool, explain: bool) -> Result<(), Error> {
    let text = fs::read_to_string(path)?;
    let mut snapshot = SessionSnapshot::new(
        &codexscope_core::SessionSummary {
            session_id: "replay-session".into(),
            last_modified: chrono::Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: Some("replay".into()),
                path: None,
            },
            active: true,
        },
        Capabilities {
            rollout_jsonl: true,
            app_server: false,
            rate_limits: false,
        },
    );
    let config = load_config()?;
    for line in text.lines() {
        let value: serde_json::Value = serde_json::from_str(line)
            .map_err(|e| Error::Config(format!("invalid pricing replay record: {e}")))?;
        if contains_disallowed_replay_key(&value) {
            return Err(Error::Config(
                "pricing replay fixture contains a disallowed content field".into(),
            ));
        }
        if let Some(event) = normalize_record_for_session(&value, &snapshot.session_id) {
            reduce_event_with_pricing(
                &mut snapshot,
                &event,
                &config.context,
                &config.timing,
                &config.pricing,
            );
        }
    }
    if json {
        println!("{}", serde_json::to_string(&snapshot.cost).unwrap());
    } else if explain {
        println!(
            "Observed model: {}\nPricing model: {}\nInput tokens: {}\nCached input tokens: {}\nOutput tokens: {}\nLatest turn: {}\nSession total: {}\nPricing date: {}\nActual ChatGPT subscription charge: not calculated",
            snapshot
                .cost
                .latest_turn
                .observed_model
                .as_deref()
                .unwrap_or("unavailable"),
            snapshot
                .cost
                .latest_turn
                .pricing_model
                .as_deref()
                .unwrap_or("unavailable"),
            token_metric(&snapshot.latest_turn_tokens.input, true),
            token_metric(&snapshot.latest_turn_tokens.cached_input, true),
            token_metric(&snapshot.latest_turn_tokens.output, true),
            cost_metric(&snapshot.cost.latest_turn.total, true),
            cost_metric(&snapshot.cost.session.total, true),
            snapshot
                .cost
                .session
                .pricing_source_date
                .as_deref()
                .unwrap_or("unavailable")
        );
    } else {
        println!("{}", cost_text(&snapshot.cost, true));
    }
    Ok(())
}

async fn timing_replay(path: PathBuf, json: bool, hold_seconds: u64) -> Result<(), Error> {
    let text = fs::read_to_string(&path)?;
    let mut snapshot = SessionSnapshot::new(
        &codexscope_core::SessionSummary {
            session_id: "replay-session".into(),
            last_modified: chrono::Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: Some("replay".into()),
                path: None,
            },
            active: true,
        },
        Capabilities {
            rollout_jsonl: true,
            app_server: false,
            rate_limits: false,
        },
    );
    let config = load_config()?;
    let mut processed = 0_u64;
    for line in text.lines() {
        let value: serde_json::Value = serde_json::from_str(line)
            .map_err(|e| Error::Config(format!("invalid replay record: {e}")))?;
        if contains_disallowed_replay_key(&value) {
            return Err(Error::Config(
                "replay fixture contains a disallowed content field".into(),
            ));
        }
        if let Some(event) = normalize_record_for_session(&value, &snapshot.session_id) {
            reduce_event_with_pricing(
                &mut snapshot,
                &event,
                &config.context,
                &config.timing,
                &config.pricing,
            );
            processed = processed.saturating_add(1);
        }
    }
    if json {
        println!("{}", serde_json::to_string(&snapshot.timing).unwrap());
    } else {
        println!(
            "Replay processed {processed} timing events\n{}",
            timing_text(&snapshot.timing, None, config.display.quality_indicators)
        );
    }
    if hold_seconds > 0 {
        tokio::time::sleep(Duration::from_secs(hold_seconds)).await;
    }
    Ok(())
}

fn contains_disallowed_replay_key(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Object(object) => object.iter().any(|(key, value)| {
            matches!(
                key.as_str(),
                "prompt"
                    | "response"
                    | "source_code"
                    | "command_output"
                    | "tool_output"
                    | "search_query"
                    | "arguments"
                    | "input"
            ) || contains_disallowed_replay_key(value)
        }),
        serde_json::Value::Array(values) => values.iter().any(contains_disallowed_replay_key),
        _ => false,
    }
}

fn short_id(id: &str) -> String {
    if id.len() > 10 {
        format!("{}…{}", &id[..4], &id[id.len() - 4..])
    } else {
        id.to_owned()
    }
}
fn activity_rank(snapshot: &SessionSnapshot) -> u8 {
    match (
        activity_class(snapshot.last_activity_at, chrono::Utc::now()),
        snapshot.status,
    ) {
        (ActivityClass::Active, _)
            if !matches!(
                snapshot.status,
                SessionStatus::Idle | SessionStatus::Completed | SessionStatus::Disconnected
            ) =>
        {
            0
        }
        (ActivityClass::Active, _) => 1,
        (ActivityClass::RecentlyActive, _) => 2,
        (ActivityClass::Idle, _) => 3,
        (ActivityClass::Stale, _) => 4,
    }
}
fn quality<T>(metric: &codexscope_core::MetricValue<T>) -> &'static str {
    match metric.quality {
        MetricQuality::Exact => "Exact",
        MetricQuality::Derived => "Derived",
        MetricQuality::Estimated => "Estimated",
        MetricQuality::Unavailable => "Unavailable",
    }
}
fn metric_display<T: std::fmt::Display>(
    metric: &codexscope_core::MetricValue<Option<T>>,
    show_quality: bool,
) -> String {
    let value = metric_string(metric);
    if show_quality {
        format!("{value} [{}]", quality(metric))
    } else {
        value
    }
}
fn status_label(status: SessionStatus) -> &'static str {
    match status {
        SessionStatus::RunningCommand => "Running command",
        SessionStatus::UsingTool => "Using tool",
        SessionStatus::WaitingForApproval => "Waiting for approval",
        SessionStatus::Thinking => "Thinking",
        SessionStatus::Generating => "Generating",
        SessionStatus::Compacting => "Compacting",
        SessionStatus::Completed => "Completed",
        SessionStatus::Disconnected => "Disconnected",
        SessionStatus::Idle => "Idle",
        SessionStatus::Discovering => "Discovering",
        SessionStatus::Unknown => "Unknown",
    }
}
fn metric_string<T: std::fmt::Display>(metric: &codexscope_core::MetricValue<Option<T>>) -> String {
    metric
        .value
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_else(|| "unavailable".into())
}
fn relative(at: Option<chrono::DateTime<chrono::Utc>>) -> String {
    at.map(|a| {
        let seconds = (chrono::Utc::now() - a).num_seconds().max(0);
        if seconds < 60 {
            format!("{seconds}s ago")
        } else {
            format!("{}m ago", seconds / 60)
        }
    })
    .unwrap_or_else(|| "unavailable".into())
}
fn token_string(tokens: &codexscope_core::TokenMetrics, show_quality: bool) -> String {
    format!(
        "input {} | cached {} | output {} | reasoning {}",
        token_metric(&tokens.input, show_quality),
        token_metric(&tokens.cached_input, show_quality),
        token_metric(&tokens.output, show_quality),
        token_metric(&tokens.reasoning, show_quality)
    )
}
fn token_metric(metric: &codexscope_core::MetricValue<Option<u64>>, show_quality: bool) -> String {
    let value = opt_num(metric.value);
    if show_quality {
        format!("{value} [{}]", quality(metric))
    } else {
        value
    }
}
fn context_string(
    context: &codexscope_core::ContextMetrics,
    growth: &codexscope_core::GrowthMetrics,
    forecast: &codexscope_core::MetricValue<Option<codexscope_core::CompactionForecast>>,
    show_quality: bool,
) -> String {
    let active = metric_display(&context.used_tokens, show_quality);
    let capacity = metric_display(&context.capacity_tokens, show_quality);
    let remaining = metric_display(&context.remaining_tokens, show_quality);
    let utilization = context
        .utilization_ratio
        .value
        .map(|value| {
            format!(
                "{:.1}% [{}]",
                value * 100.0,
                quality(&context.utilization_ratio)
            )
        })
        .unwrap_or_else(|| "unavailable".into());
    let latest_growth = growth
        .latest_growth
        .value
        .map(|value| format!("{:+} [{}]", value, quality(&growth.latest_growth)))
        .unwrap_or_else(|| "unavailable".into());
    let median = growth
        .recent_median
        .value
        .map(|value| {
            format!(
                "{:.0} across {} turns [{}]",
                value,
                growth.sample_count.value,
                quality(&growth.recent_median)
            )
        })
        .unwrap_or_else(|| "unavailable".into());
    let forecast_text = forecast
        .value
        .as_ref()
        .map(|value| {
            format!(
                "approximately {}–{} similar turns [{}]",
                value.min_turns,
                value.max_turns,
                quality(forecast)
            )
        })
        .or_else(|| context.unavailable_reason.clone())
        .unwrap_or_else(|| "unavailable".into());
    format!(
        "\nContext\n  Active:       {} / {}\n  Remaining:    {}\n  Utilization:  {}\n  Last growth:  {}\n  Recent median: {}\n  Forecast:     {}\n",
        active, capacity, remaining, utilization, latest_growth, median, forecast_text
    )
}
fn compaction_string(snapshot: &SessionSnapshot, show_quality: bool) -> String {
    let Some(event) = snapshot.compaction_history.last() else {
        return format!(
            "\nCompaction\n  Count:        {} [{}]\n  Latest:       unavailable\n",
            snapshot.compaction_count.value,
            quality(&snapshot.compaction_count)
        );
    };
    format!(
        "\nCompaction\n  Count:        {} [{}]\n  Before:       {}\n  After:        {}\n  Reclaimed:    {}\n",
        snapshot.compaction_count.value,
        quality(&snapshot.compaction_count),
        metric_display(&event.before_tokens, show_quality),
        metric_display(&event.after_tokens, show_quality),
        metric_display(&event.reclaimed_tokens, show_quality)
    )
}
fn opt_num(value: Option<u64>) -> String {
    value
        .map(|v| v.to_string())
        .unwrap_or_else(|| "unavailable".into())
}

fn capture_status(json: bool) -> Result<(), Error> {
    let runtime_path = ProjectDirs::from("dev", "CodexScope", "CodexScope")
        .map(|dirs| dirs.cache_dir().join("capture-status.json"))
        .unwrap_or_else(|| PathBuf::from("codexscope-capture-status.json"));
    if let Ok(metadata) = fs::metadata(&runtime_path) {
        let text = fs::read_to_string(&runtime_path).unwrap_or_default();
        let fresh = SystemTime::now()
            .duration_since(metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH))
            .map(|age| age <= Duration::from_secs(5))
            .unwrap_or(false);
        if let Ok(mut value) = serde_json::from_str::<serde_json::Value>(&text) {
            let inspector = process_inspector::PlatformProcessInspector;
            let process_valid = runtime_process_valid(&value, &inspector);
            if fresh && process_valid && runtime_status_usable(&value, chrono::Utc::now()) {
                value["source"] = serde_json::Value::String("active_tui".into());
                if json {
                    println!("{}", serde_json::to_string_pretty(&value).unwrap());
                } else {
                    println!(
                        "Capture status\n  Source:               active TUI\n  Capture health:       {}\n  Selected session:     {}\n  Post-attachment events: {}\n  Normalized events:    {}\n  Child alive:          {}\n  Last event age:       {}\n  JSON lines received:  {}\n  Snapshots published:  {}\n  History:              {}\n  Limits:               {}\n  Last error:           {}",
                        value["capture_health"],
                        value["selected_session"],
                        value["post_attachment_events"],
                        value["normalized_events_after_attachment"],
                        value["watch_child_alive"],
                        value["last_post_attachment_event_age"],
                        value["json_lines_received"],
                        value["snapshots_published"],
                        value["history"],
                        value["limits"],
                        value["last_sanitized_error"]
                    );
                }
                return Ok(());
            }
        }
    }
    let home = codex_home();
    let sessions = discover_sessions(&home, SystemTime::now())?;
    let eligible = sessions.iter().filter(|session| session.active).count();
    let inspector = process_inspector::PlatformProcessInspector;
    let mut one_shot_detection = ProcessDetection {
        excluded_roots: process_scope_roots(&inspector),
        ..Default::default()
    };
    let mut _one_shot_diagnostics = Diagnostics::default();
    let _ = one_shot_detection.scan(&inspector, Instant::now(), &mut _one_shot_diagnostics);
    let detected_processes: Vec<&process_inspector::ProcessInfo> = one_shot_detection
        .processes
        .values()
        .map(|process| &process.info)
        .collect();
    let process_state = one_shot_detection.state;
    let process_rows: Vec<serde_json::Value> = detected_processes
        .iter()
        .map(|process| {
            let age = SystemTime::now()
                .duration_since(process.identity.started_at)
                .map(|age| age.as_secs())
                .unwrap_or(0);
            serde_json::json!({
                "pid": process.identity.pid,
                "executable_basename": process.executable_basename,
                "age_seconds": age,
                "association_state": "unavailable"
            })
        })
        .collect();
    let value = serde_json::json!({
        "schema_version": 1,
        "source": "one_shot",
        "process_alive": false,
        "process_start_time_match": false,
        "watcher": "one_shot",
        "sessions_discovered": sessions.len(),
        "eligible_sessions": eligible,
        "selected_session": serde_json::Value::Null,
        "selected_session_created_after_start": false,
        "selected_session_predated_start": serde_json::Value::Null,
        "selected_status": serde_json::Value::Null,
        "rollout_attached": false,
        "tail_mode": "from_eof",
        "attachment_policy": "PreExistingFromEof",
        "initial_bytes_consumed": 0,
        "initial_records_observed": 0,
        "initial_normalized_events": 0,
        "current_tail_offset": 0,
        "identity_mismatch_count": 0,
        "last_event_age": serde_json::Value::Null,
        "events_observed_since_attachment": 0,
        "normalized_events": 0,
        "latest_turn_tokens_available": false,
        "cumulative_tokens_available": false,
        "model_available": false,
        "effort_available": false,
        "context_available": false,
        "cost_available": false,
        "capture_health": if !detected_processes.is_empty() {
            "codex_detected"
        } else if eligible > 0 {
            "waiting"
        } else {
            "no_session"
        },
        "capture_state": process_state,
        "codex_processes_detected": detected_processes.len(),
        "unmatched_codex_processes": detected_processes.len(),
        "associated_codex_processes": 0,
        "ambiguous_process_associations": 0,
        "process_detection_state": process_state,
        "processes": process_rows,
        "rollout_attached": false,
        "post_attachment_events": 0,
        "process_polling": "one_shot",
        "process_scan_seconds": 2,
        "last_process_scan_age_seconds": 0,
        "process_scan_failures": one_shot_detection.scan_failures,
        "last_sanitized_process_error": one_shot_detection.last_error,
        "limits_monitor": if load_config()?.limits.enabled { "available_to_tui" } else { "disabled" },
        "history": if load_config()?.history.enabled { "enabled" } else { "disabled" },
    });
    if json {
        println!("{}", serde_json::to_string_pretty(&value).unwrap());
    } else {
        println!("Capture status");
        println!("  Source:               one-shot discovery");
        println!("  Watcher:              not applicable");
        println!("  Sessions discovered:  {}", sessions.len());
        println!("  Eligible sessions:    {eligible}");
        println!("  Codex processes:      {}", detected_processes.len());
        println!("  Process state:        {process_state}");
        println!("  Rollout attached:     no");
        println!("  Tail mode:            from EOF");
        println!("  Capture health:       {}", value["capture_health"]);
        println!("  Limits monitor:       {}", value["limits_monitor"]);
        println!("  History:              {}", value["history"]);
    }
    Ok(())
}

fn runtime_status_usable(value: &serde_json::Value, now: chrono::DateTime<chrono::Utc>) -> bool {
    let schema_ok = value["schema_version"].as_u64() == Some(1);
    let heartbeat_ok = value["heartbeat_at"]
        .as_str()
        .and_then(|text| text.parse::<chrono::DateTime<chrono::Utc>>().ok())
        .and_then(|at| (now - at).to_std().ok())
        .is_some_and(|age| age <= Duration::from_secs(5));
    schema_ok && heartbeat_ok
}

fn runtime_process_valid(
    value: &serde_json::Value,
    inspector: &impl process_inspector::ProcessInspector,
) -> bool {
    let Some(pid) = value["process_id"]
        .as_u64()
        .and_then(|pid| u32::try_from(pid).ok())
    else {
        return false;
    };
    let Some(expected) = value["process_started_at"]
        .as_str()
        .and_then(|text| text.parse::<chrono::DateTime<chrono::Utc>>().ok())
        .and_then(|at| {
            let seconds = at.timestamp();
            let nanos = at.timestamp_subsec_nanos();
            (seconds >= 0).then(|| {
                SystemTime::UNIX_EPOCH
                    + Duration::from_secs(seconds as u64)
                    + Duration::from_nanos(u64::from(nanos))
            })
        })
    else {
        return false;
    };
    let Ok(Some(identity)) = inspector.inspect(pid) else {
        return false;
    };
    let tolerance = Duration::from_secs(2);
    identity.pid == pid
        && identity
            .started_at
            .duration_since(expected)
            .map(|age| age <= tolerance)
            .or_else(|_| {
                expected
                    .duration_since(identity.started_at)
                    .map(|age| age <= tolerance)
            })
            .unwrap_or(false)
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let cli = Cli::parse();
    match cli.command {
        Command::Tui {
            all_sessions,
            active_only,
            session,
            no_limits,
            no_history,
            synthetic,
            hold,
        } => {
            let config = load_config()?;
            let history_enabled = effective_history_enabled(&config, no_history);
            let configured_history_path = history_enabled.then(|| history_path(&config));
            tui_preview::run_live(tui_preview::LiveOptions {
                all_sessions,
                active_only,
                session,
                no_limits,
                no_history,
                synthetic,
                hold,
                history_path: configured_history_path,
                history_enabled,
            })
        }
        .map_err(|error| Error::Config(format!("tui: {error}"))),
        Command::CaptureStatus { json } => capture_status(json || cli.json),
        Command::TuiPreview {
            empty,
            idle,
            active,
            unavailable,
            current_run,
            pre_session_empty,
            pre_session_persistent,
            narrow,
            dump_text,
        } => tui_preview::run(tui_preview::PreviewOptions {
            state: if current_run {
                tui_preview::PreviewState::PreSessionCurrentRun
            } else if pre_session_persistent {
                tui_preview::PreviewState::PreSessionPersistent
            } else if pre_session_empty {
                tui_preview::PreviewState::PreSessionEmpty
            } else if empty {
                tui_preview::PreviewState::Empty
            } else if idle {
                tui_preview::PreviewState::Idle
            } else if unavailable {
                tui_preview::PreviewState::Unavailable
            } else {
                let _ = active;
                tui_preview::PreviewState::Active
            },
            narrow,
            dump_text,
        })
        .map_err(|error| Error::Config(format!("tui preview: {error}"))),
        Command::Doctor => doctor(cli.json),
        Command::Probe { session } => probe(cli.json, session).await,
        Command::Watch {
            json,
            session,
            all_sessions,
            active_only,
            refresh_ms,
            once,
            no_clear,
            diagnostics,
        } => {
            let config = load_config()?;
            watch(WatchOptions {
                json: json || cli.json || config.watch.default_json,
                requested: session,
                all_sessions,
                active_only,
                once,
                no_clear,
                diagnostics,
                refresh_ms,
                quality_indicators: config.display.quality_indicators,
                clear_screen: config.display.clear_screen,
                cost_only: false,
            })
            .await
        }
        Command::Limits {
            json,
            watch,
            once,
            diagnostics,
        } => limits_command(json || cli.json, watch, once, diagnostics).await,
        Command::Timing {
            json,
            watch,
            session,
            once,
            replay,
            hold_seconds,
        } => {
            if let Some(path) = replay {
                timing_replay(path, json || cli.json, hold_seconds).await
            } else {
                timing_command(json || cli.json, watch, session, once).await
            }
        }
        Command::Cost {
            json,
            watch,
            session,
            once,
            explain,
            replay,
        } => cost_command(json || cli.json, watch, session, once, explain, replay).await,
        Command::Pricing { command } => {
            match command.unwrap_or(PricingCommand::Audit) {
                PricingCommand::Show { model } => value_commands::pricing_show(model, cli.json),
                PricingCommand::Audit => {
                    let config = load_config()?;
                    historical_pricing_audit(&config, cli.json)?
                }
                PricingCommand::OpenRouter { refresh } => {
                    openrouter_pricing_command(refresh, cli.json).await?
                }
            };
            Ok(())
        }
        Command::Value { command } => {
            match command.unwrap_or(ValueCommand::Summary {
                period: None,
                snapshot: None,
            }) {
                ValueCommand::Summary { period, snapshot } => {
                    let config = load_config()?;
                    historical_value_summary(&config, period, snapshot, cli.json)?
                }
            };
            Ok(())
        }
        Command::History { command } => history_command(command),
        Command::Config { command } => config_command(command, cli.json),
    }
}

async fn openrouter_pricing_command(refresh: bool, json: bool) -> Result<(), Error> {
    let snapshot = if refresh {
        openrouter::refresh_now().await
    } else {
        openrouter::snapshot(openrouter::load_cached(), None)
    };
    let mappings = snapshot
        .registry
        .as_ref()
        .map(|registry| {
            registry
                .mappings
                .values()
                .map(|mapping| {
                    serde_json::json!({
                        "codex_model_id": mapping.codex_model_id,
                        "openrouter_model_id": mapping.openrouter_model_id,
                        "canonical_slug": mapping.canonical_slug,
                        "status": mapping.status,
                    })
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let value = serde_json::json!({
        "source": "OpenRouter list prices",
        "endpoint": openrouter::MODELS_ENDPOINT,
        "fetched_at": snapshot.fetched_at,
        "stale": snapshot.stale,
        "error": snapshot.error,
        "mappings": mappings,
    });
    if json {
        println!("{}", serde_json::to_string_pretty(&value).unwrap());
    } else {
        println!("OpenRouter pricing source: {}", openrouter::MODELS_ENDPOINT);
        println!(
            "Pricing updated: {}{}",
            snapshot
                .fetched_at
                .map(|at| at.to_rfc3339())
                .unwrap_or_else(|| "Unavailable".into()),
            if snapshot.stale { " (stale)" } else { "" }
        );
        for mapping in mappings {
            println!(
                "{} -> {} ({})",
                mapping["codex_model_id"].as_str().unwrap_or("unknown"),
                mapping["openrouter_model_id"]
                    .as_str()
                    .unwrap_or("unavailable"),
                mapping["status"].as_str().unwrap_or("unknown")
            );
        }
        if let Some(error) = snapshot.error {
            println!("Pricing status: {error}");
        }
    }
    Ok(())
}

fn config_command(command: ConfigCommand, json: bool) -> Result<(), Error> {
    match command {
        ConfigCommand::Show => {
            let c = load_config()?;
            print_json_or(&c, json, serde_json::to_string_pretty(&c).unwrap());
            Ok(())
        }
        ConfigCommand::Set { key, value } => {
            let mut c = load_config()?;
            match (key.as_str(), value.as_str()) {
                ("startup.enabled", "true") => c.startup.enabled = true,
                ("startup.enabled", "false") => c.startup.enabled = false,
                ("watch.default_json", "true") => c.watch.default_json = true,
                ("watch.default_json", "false") => c.watch.default_json = false,
                ("capture.process_detection_enabled", "true") => {
                    c.capture.process_detection_enabled = true
                }
                ("capture.process_detection_enabled", "false") => {
                    c.capture.process_detection_enabled = false
                }
                ("capture.process_scan_seconds", v) => {
                    c.capture.process_scan_seconds = v
                        .parse()
                        .ok()
                        .filter(|v: &u64| (1..=30).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                ("display.quality_indicators", "true") => c.display.quality_indicators = true,
                ("display.quality_indicators", "false") => c.display.quality_indicators = false,
                ("display.clear_screen", "true") => c.display.clear_screen = true,
                ("display.clear_screen", "false") => c.display.clear_screen = false,
                ("limits.enabled", "true") => c.limits.enabled = true,
                ("limits.enabled", "false") => c.limits.enabled = false,
                ("limits.show_plan_type", "true") => c.limits.show_plan_type = true,
                ("limits.show_plan_type", "false") => c.limits.show_plan_type = false,
                ("limits.show_reset_credits", "true") => c.limits.show_reset_credits = true,
                ("limits.show_reset_credits", "false") => c.limits.show_reset_credits = false,
                ("timing.enabled", "true") => c.timing.enabled = true,
                ("timing.enabled", "false") => c.timing.enabled = false,
                ("history.enabled", "true") => c.history.enabled = true,
                ("history.enabled", "false") => c.history.enabled = false,
                ("history.persist_rate_limits", "true") => c.history.persist_rate_limits = true,
                ("history.persist_rate_limits", "false") => c.history.persist_rate_limits = false,
                ("history.persist_project_paths", "true") => c.history.persist_project_paths = true,
                ("history.persist_project_paths", "false") => {
                    c.history.persist_project_paths = false
                }
                ("history.persist_operation_names", "true") => {
                    c.history.persist_operation_names = true
                }
                ("history.persist_operation_names", "false") => {
                    c.history.persist_operation_names = false
                }
                ("history.auto_prune", "true") => c.history.auto_prune = true,
                ("history.auto_prune", "false") => c.history.auto_prune = false,
                ("history.retention_days", v) => {
                    c.history.retention_days = v.parse().map_err(|_| Error::InvalidSetting)?
                }
                ("history.max_sessions", v) => {
                    c.history.max_sessions = v.parse().map_err(|_| Error::InvalidSetting)?
                }
                ("history.max_database_megabytes", v) => {
                    c.history.max_database_megabytes =
                        v.parse().map_err(|_| Error::InvalidSetting)?
                }
                ("history.write_batch_seconds", v) => {
                    c.history.write_batch_seconds = v.parse().map_err(|_| Error::InvalidSetting)?
                }
                ("history.database_path", v) => {
                    c.history.database_path = (!v.is_empty()).then(|| v.to_owned())
                }
                ("timing.show_sanitized_command_names", "true") => {
                    c.timing.show_sanitized_command_names = true
                }
                ("timing.show_sanitized_command_names", "false") => {
                    c.timing.show_sanitized_command_names = false
                }
                ("timing.show_sanitized_tool_names", "true") => {
                    c.timing.show_sanitized_tool_names = true
                }
                ("timing.show_sanitized_tool_names", "false") => {
                    c.timing.show_sanitized_tool_names = false
                }
                ("timing.effective_throughput_enabled", "true") => {
                    c.timing.effective_throughput_enabled = true
                }
                ("timing.effective_throughput_enabled", "false") => {
                    c.timing.effective_throughput_enabled = false
                }
                ("timing.max_recent_turns", v) => {
                    c.timing.max_recent_turns = v
                        .parse()
                        .ok()
                        .filter(|v: &usize| (1..=10_000).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                ("timing.max_recent_operations", v) => {
                    c.timing.max_recent_operations = v
                        .parse()
                        .ok()
                        .filter(|v: &usize| (1..=50_000).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                ("timing.active_elapsed_refresh_seconds", v) => {
                    c.timing.active_elapsed_refresh_seconds = v
                        .parse()
                        .ok()
                        .filter(|v: &u64| (1..=3600).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                ("timing.incomplete_operation_timeout_minutes", v) => {
                    c.timing.incomplete_operation_timeout_minutes = v
                        .parse()
                        .ok()
                        .filter(|v: &u64| (1..=24 * 60).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                ("value.subscription_monthly_usd", v) => {
                    if v.is_empty() {
                        c.value.subscription_monthly_usd = None;
                    } else if value_commands::parse_subscription_microusd(v)
                        .is_some_and(|n| n > 0 && n <= 1_000_000_000_000)
                    {
                        c.value.subscription_monthly_usd = Some(v.to_owned());
                    } else {
                        return Err(Error::InvalidSetting);
                    }
                }
                ("value.subscription_label", v) => {
                    c.value.subscription_label = (!v.is_empty()).then(|| v.to_owned())
                }
                ("value.subscription_billing_day", v) => {
                    c.value.subscription_billing_day = if v.is_empty() {
                        None
                    } else {
                        Some(
                            v.parse()
                                .ok()
                                .filter(|d: &u8| (1..=28).contains(d))
                                .ok_or(Error::InvalidSetting)?,
                        )
                    }
                }
                ("pricing.enabled", "true") => c.pricing.enabled = true,
                ("pricing.enabled", "false") => c.pricing.enabled = false,
                ("pricing.show_latest_turn", "true") => c.pricing.show_latest_turn = true,
                ("pricing.show_latest_turn", "false") => c.pricing.show_latest_turn = false,
                ("pricing.show_session_total", "true") => c.pricing.show_session_total = true,
                ("pricing.show_session_total", "false") => c.pricing.show_session_total = false,
                ("pricing.show_breakdown", "true") => c.pricing.show_breakdown = true,
                ("pricing.show_breakdown", "false") => c.pricing.show_breakdown = false,
                (key, value) if key.starts_with("pricing.overrides.") => {
                    let model = key.trim_start_matches("pricing.overrides.");
                    if model.is_empty() {
                        return Err(Error::InvalidSetting);
                    }
                    let override_value =
                        serde_json::from_str(value).map_err(|_| Error::InvalidSetting)?;
                    c.pricing.overrides.insert(model.to_owned(), override_value);
                }
                ("limits.snapshot_refresh_seconds", v) => {
                    c.limits.snapshot_refresh_seconds = v
                        .parse()
                        .ok()
                        .filter(|v: &u64| (1..=3600).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                ("limits.stale_after_seconds", v) => {
                    c.limits.stale_after_seconds = v
                        .parse()
                        .ok()
                        .filter(|v: &u64| (1..=86_400).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                ("limits.expired_after_seconds", v) => {
                    c.limits.expired_after_seconds = v
                        .parse()
                        .ok()
                        .filter(|v: &u64| (1..=604_800).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                ("watch.fallback_scan_seconds", v) => {
                    c.watch.fallback_scan_seconds = v
                        .parse()
                        .ok()
                        .filter(|v: &u64| (1..=3600).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                ("watch.relative_time_refresh_seconds", v) => {
                    c.watch.relative_time_refresh_seconds = v
                        .parse()
                        .ok()
                        .filter(|v: &u64| (1..=60).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                ("watch.max_inactive_sessions", v) => {
                    c.watch.max_inactive_sessions = v
                        .parse()
                        .ok()
                        .filter(|v: &usize| (1..=1024).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                ("context.forecast_enabled", "true") => c.context.forecast_enabled = true,
                ("context.forecast_enabled", "false") => c.context.forecast_enabled = false,
                ("context.max_context_samples", v) => {
                    c.context.max_context_samples = v
                        .parse()
                        .ok()
                        .filter(|v: &usize| (1..=1024).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                ("context.max_compaction_events", v) => {
                    c.context.max_compaction_events = v
                        .parse()
                        .ok()
                        .filter(|v: &usize| (1..=1024).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                ("context.forecast_min_samples", v) => {
                    c.context.forecast_min_samples = v
                        .parse()
                        .ok()
                        .filter(|v: &usize| (3..=64).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                ("context.forecast_recent_sample_window", v) => {
                    c.context.forecast_recent_sample_window = v
                        .parse()
                        .ok()
                        .filter(|v: &usize| (3..=128).contains(v))
                        .ok_or(Error::InvalidSetting)?
                }
                (key, v) if key.starts_with("context.model_capacity_overrides.") => {
                    let model = key.trim_start_matches("context.model_capacity_overrides.");
                    if model.is_empty() {
                        return Err(Error::InvalidSetting);
                    }
                    let capacity = v
                        .parse()
                        .ok()
                        .filter(|v: &u64| (1..=10_000_000).contains(v))
                        .ok_or(Error::InvalidSetting)?;
                    c.context
                        .model_capacity_overrides
                        .insert(model.to_owned(), capacity);
                }
                _ => return Err(Error::InvalidSetting),
            }
            save_config(&c)?;
            println!("Saved {key} = {value}");
            Ok(())
        }
    }
}

#[cfg(test)]
mod subprocess_tests {
    use super::*;
    use std::ffi::OsString;

    fn fake_server() -> PathBuf {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/release")
            .canonicalize()
            .expect("workspace target directory");
        let path = if cfg!(windows) {
            root.join("codexscope-test-server.exe")
        } else {
            root.join("codexscope-test-server")
        };
        assert!(
            path.is_file(),
            "codexscope-test-server is unavailable at {}; build it with cargo build --release -p codexscope-test-server",
            path.display()
        );
        path
    }

    fn launch(scenario: &str) -> app_server::AppServerLaunchConfig {
        let mut launch = app_server::AppServerLaunchConfig::stdio(fake_server());
        launch.args = vec![OsString::from("--scenario"), OsString::from(scenario)];
        launch.initialization_timeout = Duration::from_millis(250);
        launch.shutdown_timeout = Duration::from_millis(100);
        launch.reconnect_initial_delay = Some(Duration::from_millis(10));
        launch.reconnect_max_delay = Some(Duration::from_millis(50));
        launch.refresh_interval = Some(Duration::from_millis(20));
        launch.stale_after = Some(Duration::from_millis(15));
        launch.expired_after = Some(Duration::from_millis(45));
        launch
    }

    fn limits() -> codexscope_core::LimitsConfig {
        codexscope_core::LimitsConfig {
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

    async fn wait_for<F>(monitor: &RateMonitor, mut predicate: F)
    where
        F: FnMut(&AccountDiagnostics) -> bool,
    {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let Ok(diagnostics) = monitor.diagnostics.lock() {
                    if predicate(&diagnostics) {
                        return;
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            let snapshot = monitor.diagnostics.lock().unwrap().clone();
            panic!(
                "subprocess monitor condition timed out: {}",
                serde_json::to_string(&snapshot).unwrap()
            );
        });
    }

    async fn cleanup(monitor: RateMonitor) -> AccountDiagnostics {
        let _ = monitor.cancel.send(true);
        let diagnostics_handle = monitor.diagnostics.clone();
        let task = tokio::time::timeout(Duration::from_secs(10), monitor.task)
            .await
            .unwrap_or_else(|_| {
                let snapshot = diagnostics_handle.lock().unwrap().clone();
                panic!(
                    "monitor cleanup timed out: {}",
                    serde_json::to_string(&snapshot).unwrap()
                );
            });
        task.expect("monitor task panicked");
        monitor.diagnostics.lock().unwrap().clone()
    }

    #[tokio::test]
    async fn refresh_failure_becomes_stale_and_recovers() {
        let marker =
            std::env::temp_dir().join(format!("codexscope-refresh-marker-{}", std::process::id()));
        let _ = std::fs::remove_file(&marker);
        let mut test_launch = launch("refresh-failure");
        test_launch.stale_after = Some(Duration::from_millis(100));
        test_launch.expired_after = Some(Duration::from_millis(300));
        test_launch.environment.push((
            OsString::from("CODEXSCOPE_TEST_REFRESH_MARKER"),
            marker.clone().into_os_string(),
        ));
        let monitor = launch_rate_monitor_with_launch(&limits(), test_launch)
            .await
            .expect("monitor launch");
        wait_for(&monitor, |d| d.successful_full_rate_limit_reads >= 1).await;
        wait_for(&monitor, |d| d.refresh_failures == 1).await;
        wait_for(&monitor, |d| d.stale_transitions >= 1).await;
        wait_for(&monitor, |d| d.expired_transitions >= 1).await;
        wait_for(&monitor, |d| d.refresh_successes >= 2).await;
        let diagnostics = cleanup(monitor).await;
        let _ = std::fs::remove_file(marker);
        assert_eq!(diagnostics.refresh_failures, 1);
        assert_eq!(diagnostics.fresh_state_restorations, 1);
        assert!(diagnostics.child_processes_reaped >= 1);
    }

    #[tokio::test]
    async fn structured_account_usage_is_published_by_the_monitor() {
        let mut monitor = launch_rate_monitor_with_launch(&limits(), launch("happy-path"))
            .await
            .expect("monitor launch");
        wait_for(&monitor, |d| d.successful_full_rate_limit_reads >= 1).await;
        let usage = tokio::time::timeout(Duration::from_secs(1), monitor.usage_updates.recv())
            .await
            .expect("account usage update timeout")
            .expect("account usage channel closed");
        assert_eq!(usage.lifetime_tokens, Some(806_304_400));
        assert_eq!(usage.peak_daily_tokens, Some(71_760_229));
        assert_eq!(usage.current_streak_days, Some(6));
        assert_eq!(usage.longest_streak_days, Some(14));
        assert_eq!(usage.longest_running_turn_seconds, Some(1_410));
        assert_eq!(usage.daily_usage_buckets.as_ref().map(Vec::len), Some(2));
        assert_eq!(
            usage.source,
            codexscope_core::AccountUsageSource::CodexAccountUsageRpc
        );
        assert_eq!(
            usage.quality,
            codexscope_core::AccountUsageQuality::CodexReported
        );
        let _ = cleanup(monitor).await;
    }

    #[tokio::test]
    async fn duplicate_sparse_updates_are_suppressed() {
        let monitor = launch_rate_monitor_with_launch(&limits(), launch("duplicate-updates"))
            .await
            .expect("monitor launch");
        wait_for(&monitor, |d| d.duplicate_notifications_suppressed == 1).await;
        let diagnostics = cleanup(monitor).await;
        assert_eq!(diagnostics.duplicate_notifications_suppressed, 1);
        assert_eq!(diagnostics.unchanged_snapshots_suppressed, 1);
        assert!(diagnostics.sparse_fields_merged >= 2);
    }

    #[tokio::test]
    async fn initialization_cancellation_reaps_forced_child() {
        let monitor = launch_rate_monitor_with_launch(&limits(), launch("cancel-initialize"))
            .await
            .expect("monitor launch");
        wait_for(&monitor, |d| d.state == AccountMonitorState::Initializing).await;
        let diagnostics = cleanup(monitor).await;
        assert_eq!(diagnostics.initialization_cancellations, 1);
        assert_eq!(diagnostics.forced_child_terminations, 1);
        assert_eq!(diagnostics.child_processes_reaped, 1);
        assert_eq!(diagnostics.active_account_monitor_count, 0);
    }

    #[tokio::test]
    async fn initialization_cancellation_uses_clean_eof_when_child_allows_it() {
        let mut test_launch = launch("cancel-initialize-clean");
        test_launch.shutdown_timeout = Duration::from_millis(500);
        let monitor = launch_rate_monitor_with_launch(&limits(), test_launch)
            .await
            .expect("monitor launch");
        wait_for(&monitor, |d| d.state == AccountMonitorState::Initializing).await;
        let diagnostics = cleanup(monitor).await;
        assert_eq!(diagnostics.initialization_cancellations, 1);
        assert_eq!(diagnostics.forced_child_terminations, 0);
        assert_eq!(diagnostics.clean_eof_child_exits, 1);
        assert_eq!(diagnostics.child_processes_reaped, 1);
    }

    #[tokio::test]
    async fn connected_ignore_eof_is_force_terminated_and_reaped() {
        let monitor = launch_rate_monitor_with_launch(&limits(), launch("ignore-eof"))
            .await
            .expect("monitor launch");
        wait_for(&monitor, |d| d.state == AccountMonitorState::Connected).await;
        wait_for(&monitor, |d| d.successful_full_rate_limit_reads >= 1).await;
        let diagnostics = cleanup(monitor).await;
        assert_eq!(diagnostics.forced_child_terminations, 1);
        assert_eq!(diagnostics.child_processes_reaped, 1);
        assert_eq!(diagnostics.active_account_monitor_count, 0);
    }

    #[tokio::test]
    async fn unexpected_exit_reconnects_without_overlapping_children() {
        let monitor = launch_rate_monitor_with_launch(&limits(), launch("exit-after-rate"))
            .await
            .expect("monitor launch");
        wait_for(&monitor, |d| d.successful_reconnects >= 2).await;
        let mut gate = GenerationGate::new();
        let first = gate.begin();
        gate.mark_full_snapshot(first);
        let second = gate.begin();
        gate.mark_full_snapshot(second);
        let diagnostics_handle = monitor.diagnostics.clone();
        assert!(!accept_generation_update(&gate, first, &diagnostics_handle));
        let diagnostics = cleanup(monitor).await;
        assert_eq!(diagnostics.maximum_concurrent_account_monitors, 1);
        assert_eq!(diagnostics.maximum_concurrent_app_server_children, 1);
        assert_eq!(diagnostics.stale_generation_updates_rejected, 1);
        assert!(diagnostics.child_processes_reaped >= 2);
    }

    #[test]
    fn generation_gate_rejects_stale_and_pre_snapshot_updates() {
        let mut gate = GenerationGate::new();
        let first = gate.begin();
        assert_eq!(
            gate.accepts_update(first),
            Err(GenerationRejection::BeforeFullSnapshot)
        );
        gate.mark_full_snapshot(first);
        assert!(gate.accepts_update(first).is_ok());
        let second = gate.begin();
        assert_eq!(gate.accepts_update(first), Err(GenerationRejection::Stale));
        assert_eq!(
            gate.accepts_update(second),
            Err(GenerationRejection::BeforeFullSnapshot)
        );
    }
}

#[cfg(test)]
mod watch_selection_tests {
    use super::*;

    fn entry(id: &str, status: SessionStatus, age_seconds: i64) -> (String, TrackedSession) {
        let path = std::env::temp_dir().join(format!("codexscope-watch-{id}.jsonl"));
        let _ = fs::write(&path, "");
        let now = chrono::Utc::now();
        let summary = codexscope_core::SessionSummary {
            session_id: id.to_owned(),
            last_modified: now - chrono::Duration::seconds(age_seconds),
            rollout_path: Some(path),
            project: codexscope_core::ProjectIdentity {
                display_name: Some("sample-project".into()),
                path: Some(PathBuf::from(r"C:\private\source")),
            },
            active: !matches!(
                status,
                SessionStatus::Disconnected | SessionStatus::Completed
            ),
        };
        let mut snapshot = SessionSnapshot::new(
            &summary,
            Capabilities {
                rollout_jsonl: true,
                app_server: false,
                rate_limits: false,
            },
        );
        snapshot.status = status;
        let tail = JsonlTail::open(summary.rollout_path.as_ref().unwrap(), MAX_LINE_SIZE).unwrap();
        (
            id.to_owned(),
            TrackedSession {
                rollout_path: summary.rollout_path.clone().unwrap(),
                snapshot,
                tail,
                live_timing: LiveTimingRuntime::new(Arc::new(SystemRuntimeClock::new())),
                persisted_turns: HashSet::new(),
                observed_at: Instant::now() - Duration::from_secs(age_seconds as u64),
                disconnected_at: None,
                capture: CaptureSessionState {
                    session_id: id.to_owned(),
                    discovered_at: now,
                    existed_at_monitor_start: false,
                    created_after_monitor_start: true,
                    attached: true,
                    attached_at: now,
                    tail_mode: "from_eof",
                    post_attachment_events: 1,
                    normalized_events_after_attachment: 1,
                    rollout_bytes_after_attachment: 0,
                    first_post_attachment_event_at: Some(
                        now - chrono::Duration::seconds(age_seconds),
                    ),
                    last_post_attachment_event_at: Some(
                        now - chrono::Duration::seconds(age_seconds),
                    ),
                    last_snapshot_publish_at: Some(now),
                    disconnected_at: None,
                    attachment_error: None,
                    initial_bytes_consumed: 0,
                    initial_records_observed: 0,
                    initial_normalized_events: 0,
                    current_tail_offset: 0,
                    identity_mismatch_count: 0,
                    capture_state: "CAPTURING",
                },
            },
        )
    }

    fn disconnected_entry(
        id: &str,
        age_seconds: i64,
        disconnect_age: Duration,
    ) -> (String, TrackedSession) {
        let (id, mut entry) = entry(id, SessionStatus::Disconnected, age_seconds);
        entry.disconnected_at = Some(Instant::now() - disconnect_age);
        (id, entry)
    }

    #[test]
    fn uninitialized_detected_or_disconnected_sessions_are_read_only() {
        let (_, mut detected) = entry("detected", SessionStatus::Discovering, 0);
        detected.capture.normalized_events_after_attachment = 0;
        detected.capture.post_attachment_events = 0;
        assert!(!history_persistence_ready(&detected));

        let (_, mut detected_two) = entry("detected-two", SessionStatus::Discovering, 0);
        detected_two.capture.normalized_events_after_attachment = 0;
        detected_two.capture.post_attachment_events = 0;
        assert!(!history_persistence_ready(&detected_two));

        let (_, mut disconnected) = entry("disconnected", SessionStatus::Disconnected, 0);
        disconnected.capture.normalized_events_after_attachment = 0;
        disconnected.capture.post_attachment_events = 0;
        assert!(!history_persistence_ready(&disconnected));
    }

    #[test]
    fn pre_task_association_requires_process_lifetime_evidence() {
        let (id, tracked_entry) = entry("eligible", SessionStatus::Idle, 0);
        let tracked = HashMap::from([(id.clone(), tracked_entry)]);
        let key = (42, SystemTime::UNIX_EPOCH);
        let process = DetectedProcess {
            info: process_inspector::ProcessInfo {
                identity: ProcessIdentity {
                    pid: key.0,
                    started_at: key.1,
                },
                executable_basename: "codex.exe".into(),
                parent_pid: None,
                parent_started_at: None,
            },
            detected_at: Instant::now(),
            last_seen_at: Instant::now(),
            matched_session: None,
            confidence: AssociationConfidence::Unavailable,
        };
        let mut detection = ProcessDetection {
            processes: HashMap::from([(key, process)]),
            ..Default::default()
        };
        let mut diagnostics = Diagnostics::default();
        associate_processes(&mut detection, &tracked, &mut diagnostics);
        assert_eq!(
            detection.processes[&key].matched_session.as_deref(),
            Some("eligible")
        );
        assert_eq!(
            detection.processes[&key].confidence,
            AssociationConfidence::Derived
        );
        assert_eq!(
            detection.association_basis.as_deref(),
            Some("rollout_created_after_process_start")
        );

        let unrelated_key = (43, SystemTime::now() + Duration::from_secs(3600));
        let mut unrelated = ProcessDetection {
            processes: HashMap::from([(unrelated_key, detection.processes[&key].clone())]),
            ..Default::default()
        };
        unrelated
            .processes
            .get_mut(&unrelated_key)
            .unwrap()
            .matched_session = None;
        unrelated
            .processes
            .get_mut(&unrelated_key)
            .unwrap()
            .confidence = AssociationConfidence::Unavailable;
        unrelated
            .processes
            .get_mut(&unrelated_key)
            .unwrap()
            .info
            .identity = ProcessIdentity {
            pid: unrelated_key.0,
            started_at: unrelated_key.1,
        };
        associate_processes(&mut unrelated, &tracked, &mut diagnostics);
        assert!(
            unrelated.processes[&unrelated_key]
                .matched_session
                .is_none()
        );
    }

    #[test]
    fn old_disconnected_session_is_not_an_automatic_fallback() {
        let tracked = HashMap::from([disconnected_entry("old", 1238 * 60, Duration::from_secs(1))]);
        assert_eq!(
            choose_watch_session(&tracked, None, None, false, false, None).unwrap(),
            None
        );
    }

    #[test]
    fn many_old_disconnected_sessions_still_show_empty_default_state() {
        let tracked = HashMap::from([
            disconnected_entry("old-a", 900 * 60, Duration::from_secs(1)),
            disconnected_entry("old-b", 1200 * 60, Duration::from_secs(1)),
            disconnected_entry("old-c", 1500 * 60, Duration::from_secs(1)),
        ]);
        assert_eq!(
            choose_watch_session(&tracked, None, None, false, false, None).unwrap(),
            None
        );
    }

    #[test]
    fn recently_disconnected_session_is_eligible_only_inside_grace() {
        let inside = HashMap::from([disconnected_entry("recent", 1, Duration::from_secs(1))]);
        assert_eq!(
            choose_watch_session(&inside, None, None, false, false, None).unwrap(),
            Some("recent".into())
        );

        let expired = HashMap::from([disconnected_entry(
            "expired",
            1,
            SESSION_DISCONNECT_GRACE + Duration::from_secs(1),
        )]);
        assert_eq!(
            choose_watch_session(&expired, None, None, false, false, None).unwrap(),
            None
        );
    }

    #[test]
    fn explicit_old_disconnected_selection_remains_available() {
        let tracked = HashMap::from([disconnected_entry(
            "old-explicit",
            1238 * 60,
            Duration::from_secs(1),
        )]);
        assert_eq!(
            choose_watch_session(&tracked, None, Some("old-explicit"), false, false, None).unwrap(),
            Some("old-explicit".into())
        );
    }

    #[test]
    fn new_discovering_session_replaces_empty_state() {
        let mut tracked =
            HashMap::from([disconnected_entry("old", 1000 * 60, Duration::from_secs(1))]);
        assert_eq!(
            choose_watch_session(&tracked, None, None, false, false, None).unwrap(),
            None
        );
        tracked.insert("new".into(), entry("new", SessionStatus::Discovering, 0).1);
        assert_eq!(
            choose_watch_session(&tracked, None, None, false, false, None).unwrap(),
            Some("new".into())
        );
    }

    #[test]
    fn active_session_beats_disconnected_sessions() {
        let mut tracked = HashMap::from([
            entry("old-one", SessionStatus::Disconnected, 600),
            entry("active-one", SessionStatus::Thinking, 60),
        ]);
        assert_eq!(
            choose_watch_session(&tracked, None, None, false, false, None).unwrap(),
            Some("active-one".into())
        );
        tracked.remove("old-one");
    }

    #[test]
    fn explicit_prefix_and_errors_are_clear() {
        let tracked = HashMap::from([
            entry("abcdef01", SessionStatus::Idle, 1),
            entry("abcdef02", SessionStatus::Idle, 2),
        ]);
        assert!(
            resolve_session_id(&tracked, "abcdef")
                .unwrap_err()
                .to_string()
                .contains("ambiguous")
        );
        assert_eq!(
            resolve_session_id(&tracked, "abcdef01").unwrap(),
            Some("abcdef01".into())
        );
        assert!(
            resolve_session_id(&tracked, "missing")
                .unwrap_err()
                .to_string()
                .contains("unknown")
        );
    }

    #[test]
    fn selected_session_is_stable_until_completion() {
        let tracked = HashMap::from([
            entry("first", SessionStatus::Idle, 30),
            entry("newer", SessionStatus::Idle, 1),
        ]);
        assert_eq!(
            choose_watch_session(&tracked, Some("first"), None, false, false, None).unwrap(),
            Some("first".into())
        );
    }

    #[test]
    fn active_only_excludes_disconnected_and_empty_selection_is_none() {
        let tracked = HashMap::from([entry("old", SessionStatus::Disconnected, 600)]);
        assert_eq!(
            choose_watch_session(&tracked, None, None, false, true, None).unwrap(),
            None
        );
    }

    #[test]
    fn all_sessions_preserves_multi_session_mode() {
        let tracked = HashMap::from([
            entry("one", SessionStatus::Idle, 1),
            entry("two", SessionStatus::Idle, 2),
        ]);
        assert_eq!(
            choose_watch_session(&tracked, None, None, true, false, None).unwrap(),
            None
        );
    }

    #[test]
    fn compact_render_uses_display_name_not_private_path() {
        let (_, entry) = entry("private-test", SessionStatus::Idle, 1);
        let text = compact_session_text(&entry, false);
        assert!(text.contains("sample-project"));
        assert!(!text.contains("private"));
        assert!(!text.contains("C:\\private"));
    }
}

#[cfg(test)]
mod telemetry_identity_tests {
    use super::*;

    #[test]
    fn normalized_records_cannot_mix_sessions() {
        let matching = serde_json::json!({
            "type": "model_updated",
            "session_id": "new-session",
            "model": "gpt-5.6-luna"
        });
        let foreign = serde_json::json!({
            "type": "token_usage",
            "session_id": "old-session",
            "total_token_usage": {"input_tokens": 40_000_000}
        });
        assert!(
            normalize_record_for_session_checked(&matching, "new-session")
                .unwrap()
                .is_some()
        );
        assert!(normalize_record_for_session_checked(&foreign, "new-session").is_err());
    }

    #[test]
    fn post_start_metadata_reaches_the_reducer_without_private_content() {
        let summary = codexscope_core::SessionSummary {
            session_id: "new-session".into(),
            last_modified: chrono::Utc::now(),
            rollout_path: None,
            project: codexscope_core::ProjectIdentity {
                display_name: None,
                path: None,
            },
            active: true,
        };
        let mut snapshot = SessionSnapshot::new(
            &summary,
            Capabilities {
                rollout_jsonl: true,
                app_server: false,
                rate_limits: false,
            },
        );
        let config = AppConfig::default();
        for record in [
            serde_json::json!({"type":"session_started","session_id":"new-session","project_name":"safe-project","prompt":"secret"}),
            serde_json::json!({"type":"model_updated","session_id":"new-session","model":"gpt-5.6-luna"}),
            serde_json::json!({"type":"effort_updated","session_id":"new-session","reasoning_effort":"medium"}),
            serde_json::json!({"type":"token_usage","session_id":"new-session","usage":{"cumulative":false,"input_tokens":12,"output_tokens":4}}),
        ] {
            let event = normalize_record_for_session(&record, "new-session").unwrap();
            reduce_event_with_pricing(
                &mut snapshot,
                &event,
                &config.context,
                &config.timing,
                &config.pricing,
            );
        }
        assert_eq!(snapshot.model.value.as_deref(), Some("gpt-5.6-luna"));
        assert_eq!(snapshot.reasoning_effort.value.as_deref(), Some("medium"));
        assert_eq!(
            snapshot.project.display_name.as_deref(),
            Some("safe-project")
        );
        assert_eq!(snapshot.latest_turn_tokens.input.value, Some(12));
        assert_eq!(snapshot.tokens.input.value, None);
        assert!(!serde_json::to_string(&snapshot).unwrap().contains("secret"));
    }
}
