use chrono::{DateTime, Utc};
use codexscope_core::{
    Capabilities, CodexEvent, CodexEventKind, CodexSurface, EventSource, MetricQuality,
    ProjectIdentity, SessionSummary, privacy_safe_record, sanitize_session_id,
};
use directories::BaseDirs;
use std::{
    fs::{self, File},
    io::{self, BufReader, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, SystemTime},
};
use thiserror::Error;

pub mod app_server;

#[derive(Debug, Error)]
pub enum CodexError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("invalid Codex home")]
    InvalidHome,
}

pub fn codex_home() -> PathBuf {
    std::env::var_os("CODEX_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            BaseDirs::new()
                .map(|b| b.home_dir().join(".codex"))
                .unwrap_or_else(|| PathBuf::from(".codex"))
        })
}
pub fn codex_executable() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("CODEX_BIN") {
        return Some(PathBuf::from(path));
    }
    let command = if cfg!(windows) { "where.exe" } else { "which" };
    let output = std::process::Command::new(command)
        .arg("codex")
        .output()
        .ok()?;
    let lines: Vec<String> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(str::to_owned)
        .collect();
    lines
        .iter()
        .find(|line| line.ends_with(".cmd") || line.ends_with(".ps1"))
        .or_else(|| lines.first())
        .map(|line| PathBuf::from(line.trim()))
        .filter(|path| path.exists())
        .or_else(|| Some(PathBuf::from("codex")))
}
pub fn codex_version() -> Option<String> {
    let exe = codex_executable()?;
    let output = if cfg!(windows) {
        Command::new("powershell")
            .args([
                "-NoProfile",
                "-Command",
                &format!("& '{}' --version", exe.display()),
            ])
            .output()
            .ok()?
    } else {
        Command::new(exe).arg("--version").output().ok()?
    };
    let text = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    (!text.is_empty()).then_some(text)
}
pub fn capabilities(home: &Path) -> Capabilities {
    Capabilities {
        rollout_jsonl: home.join("sessions").is_dir() || home.join("archived_sessions").is_dir(),
        app_server: app_server_available(),
        rate_limits: false,
    }
}

pub fn app_server_available() -> bool {
    let Some(exe) = codex_executable() else {
        return false;
    };
    let output = if cfg!(windows) {
        Command::new("powershell")
            .args([
                "-NoProfile",
                "-Command",
                &format!("& '{}' app-server --help", exe.display()),
            ])
            .output()
    } else {
        Command::new(exe).args(["app-server", "--help"]).output()
    };
    output.is_ok_and(|o| o.status.success())
}

pub fn discover_sessions(home: &Path, now: SystemTime) -> Result<Vec<SessionSummary>, CodexError> {
    let mut result = Vec::new();
    for dir in [home.join("sessions"), home.join("archived_sessions")] {
        collect_rollouts(
            &dir,
            now,
            &mut result,
            Some(Duration::from_secs(24 * 60 * 60)),
        )?;
    }
    result.sort_by_key(|s| std::cmp::Reverse(s.last_modified));
    result.dedup_by(|a, b| a.session_id == b.session_id);
    Ok(result)
}

/// Explicit history-import discovery. Unlike live discovery, this scans all
/// rollout partitions and does not impose the live 24-hour window.
pub fn discover_all_sessions(
    home: &Path,
    now: SystemTime,
) -> Result<Vec<SessionSummary>, CodexError> {
    let mut result = Vec::new();
    for dir in [home.join("sessions"), home.join("archived_sessions")] {
        collect_rollouts(&dir, now, &mut result, None)?;
    }
    result.sort_by_key(|s| std::cmp::Reverse(s.last_modified));
    result.dedup_by(|a, b| a.session_id == b.session_id);
    Ok(result)
}

/// Scans only the current and previous two date partitions. Archived sessions are
/// discovered during initial startup and then followed only while tracked.
pub fn discover_watch_sessions(
    home: &Path,
    now: SystemTime,
) -> Result<Vec<SessionSummary>, CodexError> {
    let today = chrono::Utc::now().date_naive();
    let mut result = Vec::new();
    for days_ago in 0..=2 {
        let date = today - chrono::Days::new(days_ago);
        let directory = home
            .join("sessions")
            .join(date.format("%Y").to_string())
            .join(date.format("%m").to_string())
            .join(date.format("%d").to_string());
        collect_rollouts(
            &directory,
            now,
            &mut result,
            Some(Duration::from_secs(24 * 60 * 60)),
        )?;
    }
    result.sort_by_key(|s| std::cmp::Reverse(s.last_modified));
    result.dedup_by(|a, b| a.session_id == b.session_id);
    Ok(result)
}

fn collect_rollouts(
    directory: &Path,
    now: SystemTime,
    result: &mut Vec<SessionSummary>,
    max_age: Option<Duration>,
) -> Result<(), CodexError> {
    if !directory.is_dir() {
        return Ok(());
    }
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            collect_rollouts(&path, now, result, max_age)?;
            continue;
        }
        if path.extension().and_then(|x| x.to_str()) != Some("jsonl") {
            continue;
        }
        let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        let age = now.duration_since(modified).unwrap_or_default();
        if max_age.is_some_and(|limit| age > limit) {
            continue;
        }
        let id = path
            .file_stem()
            .and_then(|x| x.to_str())
            .map(sanitize_session_id)
            .unwrap_or_default();
        result.push(SessionSummary {
            session_id: id,
            last_modified: DateTime::<Utc>::from(modified),
            rollout_path: Some(path),
            project: ProjectIdentity {
                display_name: None,
                path: None,
            },
            active: age.as_secs() < 300,
        });
    }
    Ok(())
}

pub struct JsonlTail {
    path: PathBuf,
    file: File,
    offset: u64,
    pending: Vec<u8>,
    max_line_size: usize,
    start_from_zero: bool,
}
impl JsonlTail {
    pub fn open(path: &Path, max_line_size: usize) -> Result<Self, CodexError> {
        let mut file = File::open(path)?;
        let offset = file.metadata()?.len();
        file.seek(SeekFrom::Start(offset))?;
        Ok(Self {
            path: path.to_owned(),
            file,
            offset,
            pending: Vec::new(),
            max_line_size,
            start_from_zero: false,
        })
    }

    pub fn open_from_start(path: &Path, max_line_size: usize) -> Result<Self, CodexError> {
        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(0))?;
        Ok(Self {
            path: path.to_owned(),
            file,
            offset: 0,
            pending: Vec::new(),
            max_line_size,
            start_from_zero: true,
        })
    }

    pub fn refresh_if_replaced(&mut self) -> Result<bool, CodexError> {
        let path_meta = fs::symlink_metadata(&self.path)?;
        if path_meta.file_type().is_symlink() || !path_meta.is_file() {
            return Ok(false);
        }
        let current_meta = self.file.metadata()?;
        let replaced = path_meta.modified().ok() != current_meta.modified().ok();
        if replaced {
            let mut file = File::open(&self.path)?;
            let offset = if self.start_from_zero {
                0
            } else {
                file.metadata()?.len()
            };
            file.seek(SeekFrom::Start(offset))?;
            self.file = file;
            self.offset = offset;
            self.pending.clear();
        }
        Ok(replaced)
    }
    pub fn read_appended(&mut self) -> Result<Vec<serde_json::Value>, CodexError> {
        let len = self.file.metadata()?.len();
        if len < self.offset {
            self.file.seek(SeekFrom::Start(0))?;
            self.offset = 0;
            self.pending.clear();
        }
        self.file.seek(SeekFrom::Start(self.offset))?;
        let mut reader = BufReader::new(&self.file);
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes)?;
        self.offset += bytes.len() as u64;
        self.pending.extend(bytes);
        let mut records = Vec::new();
        while let Some(pos) = self.pending.iter().position(|b| *b == b'\n') {
            let line: Vec<u8> = self.pending.drain(..=pos).collect();
            if line.len() > self.max_line_size {
                continue;
            }
            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&line[..line.len() - 1]) {
                records.push(v);
            }
        }
        if self.pending.len() > self.max_line_size {
            self.pending.clear();
        }
        Ok(records)
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }
}

pub fn normalize_record(record: &serde_json::Value) -> Option<CodexEvent> {
    let obj = record.as_object()?;
    let session_id = obj
        .get("session_id")
        .or_else(|| {
            obj.get("payload")
                .and_then(|payload| payload.get("session_id"))
        })
        .or_else(|| obj.get("id"))?
        .as_str()
        .map(sanitize_session_id)?;
    let payload_type = obj
        .get("payload")
        .and_then(|payload| payload.get("type"))
        .and_then(|value| value.as_str());
    let kind = match payload_type
        .or_else(|| obj.get("type").and_then(|v| v.as_str()))
        .unwrap_or("warning")
    {
        "session_started" | "session_meta" | "thread_started" => CodexEventKind::SessionActivated,
        "turn_started" | "task_started" => CodexEventKind::TurnStarted,
        "turn_completed" | "task_complete" | "task_completed" => CodexEventKind::TurnCompleted,
        "item_started"
        | "model_started"
        | "response_started"
        | "command_started"
        | "tool_started"
        | "mcp_started"
        | "web_search_started"
        | "approval_requested"
        | "user_input_requested"
        | "patch_apply_begin" => CodexEventKind::ItemStarted,
        "custom_tool_call" | "function_call" | "web_search_call" => CodexEventKind::ItemStarted,
        "item_completed"
        | "model_completed"
        | "response_completed"
        | "command_completed"
        | "tool_completed"
        | "mcp_completed"
        | "web_search_completed"
        | "approval_resolved"
        | "user_input_completed" => CodexEventKind::ItemCompleted,
        "custom_tool_call_output"
        | "function_call_output"
        | "web_search_call_output"
        | "patch_apply_end" => CodexEventKind::ItemCompleted,
        "token_usage" | "usage" => CodexEventKind::TokenUsageUpdated,
        "token_count" => CodexEventKind::TokenUsageUpdated,
        "turn_context" | "context_updated" => CodexEventKind::ContextUpdated,
        "compaction_started" => CodexEventKind::CompactionStarted,
        "compaction_completed" => CodexEventKind::CompactionCompleted,
        "model_updated" => CodexEventKind::ModelUpdated,
        "effort_updated" => CodexEventKind::EffortUpdated,
        "session_ended" => CodexEventKind::SessionEnded,
        "compacted" | "context_compacted" => CodexEventKind::CompactionCompleted,
        _ => CodexEventKind::Warning,
    };
    Some(CodexEvent {
        timestamp: obj
            .get("timestamp")
            .and_then(|v| v.as_str())
            .and_then(|value| value.parse().ok())
            .unwrap_or_else(Utc::now),
        session_id,
        surface: CodexSurface::Cli,
        kind,
        source: EventSource::RolloutJsonl,
        quality: MetricQuality::Exact,
        metadata: privacy_safe_record(record),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    #[test]
    fn tail_reads_only_complete_lines() {
        let f = tempfile::NamedTempFile::new().unwrap();
        let path = f.path().to_owned();
        let mut tail = JsonlTail::open(&path, 1024).unwrap();
        let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
        write!(
            file,
            "{{\"type\":\"turn_started\",\"session_id\":\"abc\"}}\n{{\"type\":"
        )
        .unwrap();
        drop(file);
        assert_eq!(tail.read_appended().unwrap().len(), 1);
        let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
        writeln!(file, "\"turn_completed\",\"session_id\":\"abc\"}}").unwrap();
        assert_eq!(tail.read_appended().unwrap().len(), 1);
    }

    #[test]
    fn post_start_tail_catches_up_once_then_reads_only_appends() {
        let f = tempfile::NamedTempFile::new().unwrap();
        let path = f.path().to_owned();
        let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
        writeln!(
            file,
            "{{\"type\":\"session_started\",\"session_id\":\"new\"}}"
        )
        .unwrap();
        writeln!(file, "{{\"type\":\"turn_started\",\"session_id\":\"new\"}}").unwrap();
        drop(file);

        let mut from_eof = JsonlTail::open(&path, 1024).unwrap();
        assert!(from_eof.read_appended().unwrap().is_empty());

        let mut from_start = JsonlTail::open_from_start(&path, 1024).unwrap();
        assert_eq!(from_start.read_appended().unwrap().len(), 2);
        let offset = from_start.offset();
        let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
        writeln!(
            file,
            "{{\"type\":\"turn_completed\",\"session_id\":\"new\"}}"
        )
        .unwrap();
        drop(file);
        assert_eq!(from_start.read_appended().unwrap().len(), 1);
        assert!(from_start.offset() > offset);
    }

    #[test]
    fn post_start_tail_buffers_partial_catch_up_line() {
        let f = tempfile::NamedTempFile::new().unwrap();
        let path = f.path().to_owned();
        let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
        write!(file, "{{\"type\":\"turn_started\",\"session_id\":\"new\"}}").unwrap();
        drop(file);
        let mut tail = JsonlTail::open_from_start(&path, 1024).unwrap();
        assert!(tail.read_appended().unwrap().is_empty());
        let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
        writeln!(file).unwrap();
        drop(file);
        assert_eq!(tail.read_appended().unwrap().len(), 1);
    }
    #[test]
    fn normalization_is_private() {
        let e = normalize_record(
            &serde_json::json!({"type":"turn_started","session_id":"a/b","prompt":"secret"}),
        )
        .unwrap();
        assert_eq!(e.session_id, "ab");
        assert!(e.metadata.get("prompt").is_none());
    }

    #[test]
    fn task_timing_fields_are_normalized_without_content() {
        let event = normalize_record(&serde_json::json!({
            "type":"event_msg",
            "session_id":"abc",
            "payload":{
                "type":"task_complete",
                "turn_id":"turn-1",
                "duration_ms":1200,
                "time_to_first_token_ms":300,
                "last_agent_message":"private response"
            }
        }))
        .unwrap();
        assert_eq!(event.kind, CodexEventKind::TurnCompleted);
        assert_eq!(
            event
                .metadata
                .get("payload")
                .and_then(|payload| payload.get("duration_ms"))
                .and_then(|value| value.as_u64()),
            Some(1200)
        );
        assert!(
            event
                .metadata
                .get("payload")
                .and_then(|payload| payload.get("last_agent_message"))
                .is_none()
        );
    }

    #[test]
    fn discovery_finds_nested_recent_rollouts() {
        let root = tempfile::tempdir().unwrap();
        let nested = root.path().join("sessions/2026/07/16");
        fs::create_dir_all(&nested).unwrap();
        let rollout = nested.join("rollout-test-session.jsonl");
        fs::write(&rollout, b"").unwrap();
        let sessions = discover_sessions(root.path(), SystemTime::now()).unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].session_id, "rollout-test-session");
    }

    #[test]
    fn watch_discovery_detects_a_new_session_after_startup() {
        let root = tempfile::tempdir().unwrap();
        let date = chrono::Utc::now().date_naive();
        let nested = root
            .path()
            .join("sessions")
            .join(date.format("%Y").to_string())
            .join(date.format("%m").to_string())
            .join(date.format("%d").to_string());
        fs::create_dir_all(&nested).unwrap();
        assert!(
            discover_watch_sessions(root.path(), SystemTime::now())
                .unwrap()
                .is_empty()
        );
        fs::write(nested.join("rollout-new-session.jsonl"), b"").unwrap();
        let sessions = discover_watch_sessions(root.path(), SystemTime::now()).unwrap();
        assert_eq!(
            sessions.first().map(|s| s.session_id.as_str()),
            Some("rollout-new-session")
        );
    }
}
