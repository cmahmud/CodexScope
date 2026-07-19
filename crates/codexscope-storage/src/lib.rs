//! Privacy-safe, local-only persistence for normalized CodexScope metadata.

use chrono::{DateTime, Duration, Utc};
use codexscope_core::{
    MetricQuality, RateLimitAccountSnapshot, SessionSnapshot, SessionStatus, TokenSemantics,
    TurnTiming,
};
use directories::ProjectDirs;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::Duration as StdDuration,
};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StorageOperation {
    WriteBatch,
    ShutdownFlush,
    #[cfg(test)]
    ExportWrite,
    Prune,
}

pub(crate) trait StorageFaultInjector: Send + Sync {
    fn before(&self, operation: StorageOperation) -> Result<(), StorageError>;
}

struct NoFaultInjector;
impl StorageFaultInjector for NoFaultInjector {
    fn before(&self, _operation: StorageOperation) -> Result<(), StorageError> {
        Ok(())
    }
}

pub const SCHEMA_VERSION: i64 = 2;
const BUSY_TIMEOUT_MS: u64 = 2_000;
const QUEUE_BOUND: usize = 256;
pub const AUTO_PRUNE_INTERVAL_SECONDS: i64 = 24 * 60 * 60;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("storage I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("storage database error: {0}")]
    Sql(#[from] rusqlite::Error),
    #[error("unsupported history schema version {0}")]
    UnsupportedSchema(i64),
    #[error("history database path is unsafe or is a directory")]
    UnsafePath,
    #[error("history writer is already stopped")]
    WriterStopped,
    #[error("invalid metric value: {0}")]
    InvalidMetric(String),
}

pub fn default_database_path() -> PathBuf {
    ProjectDirs::from("dev", "CodexScope", "CodexScope")
        .map(|p| p.data_dir().join("history.sqlite3"))
        .unwrap_or_else(|| PathBuf::from("codexscope-history.sqlite3"))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredSession {
    pub session_id: String,
    pub project: String,
    pub surface: String,
    pub started_at: Option<String>,
    pub ended_at: Option<String>,
    pub last_activity_at: Option<String>,
    pub status: String,
    pub model: Option<String>,
    pub reasoning_effort: Option<String>,
    pub completed_turns: u64,
    pub input_tokens: u64,
    pub cached_input_tokens: u64,
    pub output_tokens: u64,
    pub reasoning_tokens: u64,
    pub total_tokens: u64,
    pub known_cost_microunits: Option<u64>,
    pub unpriced_tokens: u64,
    pub updated_at: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredTurn {
    pub session_id: String,
    pub turn_key: String,
    pub started_at: Option<String>,
    pub completed_at: Option<String>,
    pub duration_ms: Option<u64>,
    pub first_model_event_latency_ms: Option<u64>,
    pub busy_ms: Option<u64>,
    pub unaccounted_ms: Option<u64>,
    pub command_ms: Option<u64>,
    pub unique_command_ms: Option<u64>,
    pub tool_ms: Option<u64>,
    pub unique_tool_ms: Option<u64>,
    pub unique_mcp_ms: Option<u64>,
    pub unique_web_search_ms: Option<u64>,
    pub approval_wait_ms: Option<u64>,
    pub user_wait_ms: Option<u64>,
    pub model_active_ms: Option<u64>,
    pub throughput: Option<f64>,
    pub input_tokens: Option<u64>,
    pub cached_input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub cost_microunits: Option<u64>,
    pub quality: String,
    pub completion_status: String,
    pub model: Option<String>,
}

/// Expected post-reconciliation values.  This is deliberately limited to
/// aggregate metrics; no rollout or private event data crosses the storage
/// boundary.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReconciliationTotals {
    pub sessions: u64,
    pub tasks: u64,
    pub input_tokens: u64,
    pub cached_input_tokens: u64,
    pub output_tokens: u64,
    pub reasoning_tokens: u64,
    pub total_tokens: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconciliationWriteResult {
    pub sessions: u64,
    pub tasks: u64,
    pub totals: ReconciliationTotals,
}
#[derive(Debug, Clone, Serialize)]
pub struct StoredCompaction {
    pub session_id: String,
    pub event_key: String,
    pub timestamp: String,
    pub sequence: Option<u64>,
    pub source_event_type: String,
    pub before_tokens: Option<u64>,
    pub after_tokens: Option<u64>,
    pub reclaimed_tokens: Option<u64>,
    pub quality: String,
    pub observed: bool,
}
#[derive(Debug, Clone, Serialize)]
pub struct StoredRateLimit {
    pub account_scope: String,
    pub observed_at: String,
    pub plan_type: Option<String>,
    pub primary_window_minutes: Option<u64>,
    pub primary_used_percent: Option<f64>,
    pub primary_remaining_percent: Option<f64>,
    pub primary_reset_at: Option<String>,
    pub secondary_window_minutes: Option<u64>,
    pub secondary_used_percent: Option<f64>,
    pub secondary_remaining_percent: Option<f64>,
    pub secondary_reset_at: Option<String>,
    pub freshness: String,
    pub reset_credit_count: Option<u64>,
}
#[derive(Debug, Clone, Serialize)]
pub struct HistoryStats {
    pub schema_version: i64,
    pub sessions: u64,
    pub completed_turns: u64,
    pub compactions: u64,
    pub rate_limit_snapshots: u64,
    pub total_tokens: u64,
    pub known_cost_microunits: u64,
    pub unpriced_tokens: u64,
    pub oldest: Option<String>,
    pub newest: Option<String>,
    pub database_bytes: u64,
    pub page_count: u64,
    pub page_size: u64,
    pub freelist_pages: u64,
    pub logical_used_bytes: u64,
    pub reclaimable_bytes: u64,
}
#[derive(Debug, Clone, Serialize)]
pub struct DoctorReport {
    pub enabled: bool,
    pub present: bool,
    pub path: String,
    pub schema_version: Option<i64>,
    pub database_bytes: u64,
    pub page_count: u64,
    pub page_size: u64,
    pub freelist_pages: u64,
    pub logical_used_bytes: u64,
    pub sessions: u64,
    pub completed_turns: u64,
    pub compactions: u64,
    pub rate_limit_snapshots: u64,
    pub oldest: Option<String>,
    pub newest: Option<String>,
    pub last_successful_write: Option<String>,
    pub last_automatic_prune: Option<String>,
    pub queue_high_water: usize,
    pub integrity: String,
    pub error: Option<String>,
}
#[derive(Debug, Clone, Serialize, Default)]
pub struct PruneReport {
    pub dry_run: bool,
    pub sessions_affected: u64,
    pub rows_affected: u64,
    pub turn_rows_pruned: u64,
    pub compaction_rows_pruned: u64,
    pub rate_limit_rows_pruned: u64,
    pub size_enforcement_runs: u64,
    pub size_target_reached: bool,
    pub size_target_not_reached: bool,
    pub physical_bytes_before: u64,
    pub physical_bytes_after: u64,
    pub freelist_pages_before: u64,
    pub freelist_pages_after: u64,
}

#[derive(Debug, Clone)]
pub struct PruneConfig {
    pub retention_days: u64,
    pub max_sessions: usize,
    pub max_database_megabytes: u64,
}
impl Default for PruneConfig {
    fn default() -> Self {
        Self {
            retention_days: 30,
            max_sessions: 500,
            max_database_megabytes: 100,
        }
    }
}

pub struct HistoryDatabase {
    path: PathBuf,
    conn: Connection,
    fault: Arc<dyn StorageFaultInjector>,
}
impl HistoryDatabase {
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let path = path.as_ref().to_path_buf();
        if !path.is_file() {
            return Err(StorageError::UnsafePath);
        }
        let c = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        c.busy_timeout(StdDuration::from_millis(BUSY_TIMEOUT_MS))?;
        Ok(Self {
            path,
            conn: c,
            fault: Arc::new(NoFaultInjector),
        })
    }

    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let path = path.as_ref().to_path_buf();
        if path.exists() && path.is_dir() {
            return Err(StorageError::UnsafePath);
        }
        if let Some(p) = path.parent() {
            fs::create_dir_all(p)?
        }
        let c = Connection::open(&path)?;
        c.busy_timeout(StdDuration::from_millis(BUSY_TIMEOUT_MS))?;
        c.pragma_update(None, "foreign_keys", "ON")?;
        migrate(&c)?;
        Ok(Self {
            path,
            conn: c,
            fault: Arc::new(NoFaultInjector),
        })
    }
    pub(crate) fn open_with_fault_injector(
        path: impl AsRef<Path>,
        fault: Arc<dyn StorageFaultInjector>,
    ) -> Result<Self, StorageError> {
        let mut db = Self::open(path)?;
        db.fault = fault;
        Ok(db)
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn schema_version(&self) -> Result<i64, StorageError> {
        Ok(self.conn.query_row(
            "SELECT COALESCE(MAX(version),0) FROM schema_migrations",
            [],
            |r| r.get(0),
        )?)
    }
    fn validate_tokens(s: &SessionSnapshot) -> Result<(), StorageError> {
        let t = &s.tokens;
        if let (Some(i), Some(c)) = (t.input.value, t.cached_input.value) {
            if c > i {
                return Err(StorageError::InvalidMetric(
                    "cached input exceeds input".into(),
                ));
            }
        }
        if let (Some(i), Some(o), Some(total)) = (t.input.value, t.output.value, t.total.value) {
            if total < i.saturating_add(o) {
                return Err(StorageError::InvalidMetric(
                    "total tokens below input plus output".into(),
                ));
            }
        }
        Ok(())
    }
    pub fn apply_snapshot(
        &mut self,
        s: &SessionSnapshot,
        persist_rate_limits: bool,
        rate: Option<&RateLimitAccountSnapshot>,
    ) -> Result<(u64, u64), StorageError> {
        self.fault.before(StorageOperation::WriteBatch)?;
        Self::validate_tokens(s)?;
        let tx = self.conn.transaction()?;
        let tok = |v: &codexscope_core::MetricValue<Option<u64>>| {
            v.value.unwrap_or(0).min(i64::MAX as u64) as i64
        };
        let cumulative = s.tokens.semantics == TokenSemantics::Cumulative;
        let exact_cumulative = |v: &codexscope_core::MetricValue<Option<u64>>| {
            cumulative && v.value.is_some() && v.quality == MetricQuality::Exact
        };
        let exact_input = exact_cumulative(&s.tokens.input);
        let exact_cached = exact_cumulative(&s.tokens.cached_input);
        let exact_output = exact_cumulative(&s.tokens.output);
        let exact_reasoning = exact_cumulative(&s.tokens.reasoning);
        let exact_total = exact_cumulative(&s.tokens.total);
        let complete_cumulative = cumulative
            && [
                &s.tokens.input,
                &s.tokens.cached_input,
                &s.tokens.output,
                &s.tokens.reasoning,
                &s.tokens.total,
            ]
            .into_iter()
            .all(|v| v.value.is_some() && v.quality == MetricQuality::Exact);
        let cost = s
            .cost
            .session
            .total
            .value
            .as_ref()
            .map(|m| m.microunits.min(i64::MAX as u64) as i64);
        tx.execute(
            "INSERT INTO sessions(session_id,project,surface,started_at,ended_at,last_activity_at,status,model,reasoning_effort,completed_turns,input_tokens,cached_input_tokens,output_tokens,reasoning_tokens,total_tokens,known_cost_microunits,unpriced_tokens,updated_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18) ON CONFLICT(session_id) DO UPDATE SET project=CASE WHEN excluded.project <> 'unknown' THEN excluded.project ELSE sessions.project END,surface=excluded.surface,started_at=COALESCE(sessions.started_at,excluded.started_at),ended_at=COALESCE(excluded.ended_at,sessions.ended_at),last_activity_at=CASE WHEN excluded.last_activity_at > COALESCE(sessions.last_activity_at,excluded.last_activity_at) THEN excluded.last_activity_at ELSE sessions.last_activity_at END,status=CASE WHEN excluded.status='Discovering' THEN sessions.status ELSE excluded.status END,model=COALESCE(excluded.model,sessions.model),reasoning_effort=COALESCE(excluded.reasoning_effort,sessions.reasoning_effort),completed_turns=CASE WHEN excluded.completed_turns >= sessions.completed_turns THEN excluded.completed_turns ELSE sessions.completed_turns END,input_tokens=CASE WHEN ?19 AND excluded.input_tokens >= sessions.input_tokens THEN excluded.input_tokens ELSE sessions.input_tokens END,cached_input_tokens=CASE WHEN ?20 AND excluded.cached_input_tokens >= sessions.cached_input_tokens THEN excluded.cached_input_tokens ELSE sessions.cached_input_tokens END,output_tokens=CASE WHEN ?21 AND excluded.output_tokens >= sessions.output_tokens THEN excluded.output_tokens ELSE sessions.output_tokens END,reasoning_tokens=CASE WHEN ?22 AND excluded.reasoning_tokens >= sessions.reasoning_tokens THEN excluded.reasoning_tokens ELSE sessions.reasoning_tokens END,total_tokens=CASE WHEN ?23 AND excluded.total_tokens >= sessions.total_tokens THEN excluded.total_tokens ELSE sessions.total_tokens END,known_cost_microunits=CASE WHEN ?24 AND excluded.known_cost_microunits IS NOT NULL AND (sessions.known_cost_microunits IS NULL OR excluded.known_cost_microunits >= sessions.known_cost_microunits) THEN excluded.known_cost_microunits ELSE sessions.known_cost_microunits END,unpriced_tokens=CASE WHEN ?24 THEN excluded.unpriced_tokens ELSE sessions.unpriced_tokens END,updated_at=CASE WHEN ?24 THEN excluded.updated_at ELSE sessions.updated_at END",
            params![s.session_id,s.project.display_name.clone().unwrap_or_else(||"unknown".into()),format!("{:?}",s.surface),s.started_at.map(|v|v.to_rfc3339()),(matches!(s.status,SessionStatus::Completed|SessionStatus::Disconnected)).then(||s.last_activity_at.or(s.started_at).map(|v|v.to_rfc3339())).flatten(),s.last_activity_at.map(|v|v.to_rfc3339()),format!("{:?}",s.status),s.model.value,s.reasoning_effort.value,s.timing.completed_turns as i64,tok(&s.tokens.input),tok(&s.tokens.cached_input),tok(&s.tokens.output),tok(&s.tokens.reasoning),tok(&s.tokens.total),cost,s.cost.unpriced_tokens.min(i64::MAX as u64) as i64,Utc::now().to_rfc3339(),exact_input,exact_cached,exact_output,exact_reasoning,exact_total,complete_cumulative])?;
        let mut turns = 0;
        if let Some(t) = &s.timing.latest_completed_turn {
            if let Some(key) = turn_key(t) {
                let x = upsert_turn(&tx, s, t, &key)?;
                turns += x;
            }
        }
        let mut comps = 0;
        for (n, c) in s.compaction_history.iter().enumerate() {
            let key = format!("{}-{}", c.timestamp.to_rfc3339(), n);
            comps+=tx.execute("INSERT INTO compaction_events(session_id,event_key,timestamp,sequence,source_event_type,before_tokens,after_tokens,reclaimed_tokens,quality,observed) VALUES(?1,?2,?3,?4,'CompactionCompleted',?5,?6,?7,?8,1) ON CONFLICT(session_id,event_key) DO UPDATE SET before_tokens=COALESCE(excluded.before_tokens,before_tokens),after_tokens=COALESCE(excluded.after_tokens,after_tokens),reclaimed_tokens=COALESCE(excluded.reclaimed_tokens,reclaimed_tokens),quality=CASE WHEN excluded.quality='Exact' OR (quality='Unavailable' AND excluded.quality IN ('Derived','Estimated')) OR (quality='Estimated' AND excluded.quality='Derived') THEN excluded.quality ELSE quality END",params![s.session_id,key,c.timestamp.to_rfc3339(),n as i64,c.before_tokens.value.map(|x|x as i64),c.after_tokens.value.map(|x|x as i64),c.reclaimed_tokens.value.map(|x|x as i64),format!("{:?}",c.before_tokens.quality)])? as u64;
        }
        if persist_rate_limits {
            if let Some(r) = rate {
                upsert_rate(&tx, r)?;
            }
        }
        tx.commit()?;
        Ok((turns, comps))
    }

    /// Upsert one immutable sanitized reconciliation snapshot in one SQLite
    /// transaction.  Verification is performed on the transaction connection
    /// before commit, so a mismatch cannot leave a partial repair behind.
    pub fn reconcile_sanitized(
        &mut self,
        sessions: &[StoredSession],
        tasks: &[StoredTurn],
        expected: ReconciliationTotals,
    ) -> Result<ReconciliationWriteResult, StorageError> {
        self.fault.before(StorageOperation::WriteBatch)?;
        let tx = self.conn.transaction()?;
        for s in sessions {
            tx.execute(
                "INSERT INTO sessions(session_id,project,surface,started_at,ended_at,last_activity_at,status,model,reasoning_effort,completed_turns,input_tokens,cached_input_tokens,output_tokens,reasoning_tokens,total_tokens,known_cost_microunits,unpriced_tokens,updated_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18) ON CONFLICT(session_id) DO UPDATE SET project=excluded.project,surface=excluded.surface,started_at=excluded.started_at,ended_at=excluded.ended_at,last_activity_at=excluded.last_activity_at,status=excluded.status,model=excluded.model,reasoning_effort=excluded.reasoning_effort,completed_turns=excluded.completed_turns,input_tokens=excluded.input_tokens,cached_input_tokens=excluded.cached_input_tokens,output_tokens=excluded.output_tokens,reasoning_tokens=excluded.reasoning_tokens,total_tokens=excluded.total_tokens,known_cost_microunits=excluded.known_cost_microunits,unpriced_tokens=excluded.unpriced_tokens,updated_at=excluded.updated_at",
                params![s.session_id, s.project, s.surface, s.started_at, s.ended_at, s.last_activity_at, s.status, s.model, s.reasoning_effort, s.completed_turns as i64, s.input_tokens as i64, s.cached_input_tokens as i64, s.output_tokens as i64, s.reasoning_tokens as i64, s.total_tokens as i64, s.known_cost_microunits.map(|v| v as i64), s.unpriced_tokens as i64, s.updated_at],
            )?;
        }
        for t in tasks {
            tx.execute(
                "INSERT INTO turn_summaries(session_id,turn_key,started_at,completed_at,duration_ms,input_tokens,cached_input_tokens,output_tokens,reasoning_tokens,cost_microunits,quality,completion_status,model) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13) ON CONFLICT(session_id,turn_key) DO UPDATE SET started_at=excluded.started_at,completed_at=excluded.completed_at,duration_ms=excluded.duration_ms,input_tokens=excluded.input_tokens,cached_input_tokens=excluded.cached_input_tokens,output_tokens=excluded.output_tokens,reasoning_tokens=excluded.reasoning_tokens,cost_microunits=excluded.cost_microunits,quality=excluded.quality,completion_status=excluded.completion_status,model=excluded.model",
                params![t.session_id, t.turn_key, t.started_at, t.completed_at, t.duration_ms.map(|v| v as i64), t.input_tokens.map(|v| v as i64), t.cached_input_tokens.map(|v| v as i64), t.output_tokens.map(|v| v as i64), t.reasoning_tokens.map(|v| v as i64), t.cost_microunits.map(|v| v as i64), t.quality, t.completion_status, t.model],
            )?;
        }
        let actual = tx.query_row(
            "SELECT (SELECT COUNT(*) FROM sessions),(SELECT COUNT(*) FROM turn_summaries),COALESCE(SUM(input_tokens),0),COALESCE(SUM(cached_input_tokens),0),COALESCE(SUM(output_tokens),0),COALESCE(SUM(reasoning_tokens),0),COALESCE(SUM(total_tokens),0) FROM sessions",
            [],
            |r| Ok(ReconciliationTotals { sessions: r.get::<_, i64>(0)? as u64, tasks: r.get::<_, i64>(1)? as u64, input_tokens: r.get::<_, i64>(2)? as u64, cached_input_tokens: r.get::<_, i64>(3)? as u64, output_tokens: r.get::<_, i64>(4)? as u64, reasoning_tokens: r.get::<_, i64>(5)? as u64, total_tokens: r.get::<_, i64>(6)? as u64 }),
        )?;
        let duplicate_sessions: u64 = tx.query_row("SELECT COUNT(*) FROM (SELECT session_id FROM sessions GROUP BY session_id HAVING COUNT(*) > 1)", [], |r| r.get::<_, i64>(0))? as u64;
        let duplicate_tasks: u64 = tx.query_row("SELECT COUNT(*) FROM (SELECT session_id,turn_key FROM turn_summaries GROUP BY session_id,turn_key HAVING COUNT(*) > 1)", [], |r| r.get::<_, i64>(0))? as u64;
        if actual != expected || duplicate_sessions != 0 || duplicate_tasks != 0 {
            return Err(StorageError::InvalidMetric(format!(
                "reconciliation verification mismatch: actual={actual:?}, expected={expected:?}, duplicate_sessions={duplicate_sessions}, duplicate_tasks={duplicate_tasks}"
            )));
        }
        tx.commit()?;
        Ok(ReconciliationWriteResult {
            sessions: actual.sessions,
            tasks: actual.tasks,
            totals: actual,
        })
    }
    pub fn upsert_snapshot(&mut self, s: &SessionSnapshot) -> Result<(), StorageError> {
        self.apply_snapshot(s, false, None).map(|_| ())
    }
    pub fn persist_completed_turn(
        &mut self,
        s: &SessionSnapshot,
        t: &TurnTiming,
    ) -> Result<u64, StorageError> {
        Self::validate_tokens(s)?;
        // A durable turn intent may reach the writer before the coalesced
        // session snapshot. Ensure the foreign-key parent exists first.
        self.upsert_snapshot(s)?;
        let tx = self.conn.transaction()?;
        let key = turn_key(t).ok_or_else(|| {
            StorageError::InvalidMetric("completed turn has no stable key".into())
        })?;
        let rows = upsert_turn(&tx, s, t, &key)?;
        tx.commit()?;
        Ok(rows)
    }
    pub fn upsert_rate_limits(&mut self, r: &RateLimitAccountSnapshot) -> Result<(), StorageError> {
        let tx = self.conn.transaction()?;
        upsert_rate(&tx, r)?;
        tx.commit()?;
        Ok(())
    }
    pub fn list(
        &self,
        limit: usize,
        completed_only: bool,
    ) -> Result<Vec<StoredSession>, StorageError> {
        let q = if completed_only {
            "SELECT * FROM sessions WHERE ended_at IS NOT NULL ORDER BY COALESCE(last_activity_at,updated_at) DESC LIMIT ?1"
        } else {
            "SELECT * FROM sessions ORDER BY COALESCE(last_activity_at,updated_at) DESC LIMIT ?1"
        };
        let mut st = self.conn.prepare(q)?;
        Ok(st
            .query_map([limit as i64], row_session)?
            .collect::<Result<Vec<_>, _>>()?)
    }
    pub fn show(&self, id: &str) -> Result<Option<serde_json::Value>, StorageError> {
        let s = self
            .conn
            .query_row(
                "SELECT * FROM sessions WHERE session_id=?1",
                [id],
                row_session,
            )
            .optional()?;
        let Some(s) = s else { return Ok(None) };
        let turns = self.turns(id)?;
        let comps = self.compactions(id)?;
        Ok(Some(
            serde_json::json!({"session":s,"completed_turns":turns,"compactions":comps}),
        ))
    }
    pub fn turns(&self, id: &str) -> Result<Vec<StoredTurn>, StorageError> {
        let mut st=self.conn.prepare("SELECT session_id,turn_key,started_at,completed_at,duration_ms,first_model_event_latency_ms,busy_ms,unaccounted_ms,command_ms,unique_command_ms,tool_ms,unique_tool_ms,unique_mcp_ms,unique_web_search_ms,approval_wait_ms,user_wait_ms,model_active_ms,throughput,input_tokens,cached_input_tokens,output_tokens,reasoning_tokens,cost_microunits,quality,completion_status,model FROM turn_summaries WHERE session_id=?1 ORDER BY completed_at")?;
        Ok(st
            .query_map([id], row_turn)?
            .collect::<Result<Vec<_>, _>>()?)
    }
    pub fn all_turns(&self) -> Result<Vec<StoredTurn>, StorageError> {
        let mut st = self.conn.prepare("SELECT session_id,turn_key,started_at,completed_at,duration_ms,first_model_event_latency_ms,busy_ms,unaccounted_ms,command_ms,unique_command_ms,tool_ms,unique_tool_ms,unique_mcp_ms,unique_web_search_ms,approval_wait_ms,user_wait_ms,model_active_ms,throughput,input_tokens,cached_input_tokens,output_tokens,reasoning_tokens,cost_microunits,quality,completion_status,model FROM turn_summaries ORDER BY session_id,turn_key")?;
        Ok(st.query_map([], row_turn)?.collect::<Result<Vec<_>, _>>()?)
    }
    pub fn compactions(&self, id: &str) -> Result<Vec<StoredCompaction>, StorageError> {
        let mut st=self.conn.prepare("SELECT session_id,event_key,timestamp,sequence,source_event_type,before_tokens,after_tokens,reclaimed_tokens,quality,observed FROM compaction_events WHERE session_id=?1 ORDER BY timestamp")?;
        Ok(st
            .query_map([id], row_compaction)?
            .collect::<Result<Vec<_>, _>>()?)
    }
    pub fn stats(&self) -> Result<HistoryStats, StorageError> {
        let x=self.conn.query_row("SELECT COUNT(*),COALESCE(SUM(completed_turns),0),COALESCE(SUM(total_tokens),0),COALESCE(SUM(known_cost_microunits),0),COALESCE(SUM(unpriced_tokens),0),MIN(COALESCE(started_at,last_activity_at)),MAX(COALESCE(last_activity_at,updated_at)) FROM sessions",[],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,i64>(1)?,r.get::<_,i64>(2)?,r.get::<_,i64>(3)?,r.get::<_,i64>(4)?,r.get(5)?,r.get(6)?)))?;
        let pages = self.page_meta()?;
        Ok(HistoryStats {
            schema_version: self.schema_version()?,
            sessions: x.0 as u64,
            completed_turns: self.count("turn_summaries")?,
            compactions: self.count("compaction_events")?,
            rate_limit_snapshots: self.count("rate_limit_snapshots")?,
            total_tokens: x.2 as u64,
            known_cost_microunits: x.3 as u64,
            unpriced_tokens: x.4 as u64,
            oldest: x.5,
            newest: x.6,
            database_bytes: fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0),
            page_count: pages.0,
            page_size: pages.1,
            freelist_pages: pages.2,
            logical_used_bytes: (pages.0.saturating_sub(pages.2)) * pages.1,
            reclaimable_bytes: pages.2 * pages.1,
        })
    }
    fn count(&self, table: &str) -> Result<u64, StorageError> {
        Ok(self
            .conn
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| {
                r.get::<_, i64>(0)
            })? as u64)
    }
    fn page_meta(&self) -> Result<(u64, u64, u64), StorageError> {
        Ok((
            self.conn
                .query_row("PRAGMA page_count", [], |r| r.get::<_, i64>(0))? as u64,
            self.conn
                .query_row("PRAGMA page_size", [], |r| r.get::<_, i64>(0))? as u64,
            self.conn
                .query_row("PRAGMA freelist_count", [], |r| r.get::<_, i64>(0))? as u64,
        ))
    }
    pub fn clear(&mut self) -> Result<u64, StorageError> {
        let tx = self.conn.transaction()?;
        let n = tx.execute("DELETE FROM sessions", [])? as u64;
        tx.commit()?;
        Ok(n)
    }
    pub fn automatic_prune_due(&self, now: DateTime<Utc>) -> Result<bool, StorageError> {
        let last: Option<String> = self
            .conn
            .query_row(
                "SELECT value FROM storage_metadata WHERE key='last_automatic_prune'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        Ok(last
            .and_then(|v| v.parse::<DateTime<Utc>>().ok())
            .is_none_or(|at| {
                now.signed_duration_since(at).num_seconds() >= AUTO_PRUNE_INTERVAL_SECONDS
            }))
    }
    pub fn automatic_prune(
        &mut self,
        now: DateTime<Utc>,
        cfg: &PruneConfig,
    ) -> Result<Option<PruneReport>, StorageError> {
        if !self.automatic_prune_due(now)? {
            return Ok(None);
        }
        let report = self.prune_with_config(cfg, false)?;
        self.conn.execute("INSERT INTO storage_metadata(key,value) VALUES('last_automatic_prune',?1) ON CONFLICT(key) DO UPDATE SET value=excluded.value", [now.to_rfc3339()])?;
        Ok(Some(report))
    }
    pub fn prune(
        &mut self,
        retention_days: u64,
        max_sessions: usize,
        dry_run: bool,
    ) -> Result<PruneReport, StorageError> {
        self.prune_with_config(
            &PruneConfig {
                retention_days,
                max_sessions,
                max_database_megabytes: 100,
            },
            dry_run,
        )
    }
    pub fn prune_with_config(
        &mut self,
        cfg: &PruneConfig,
        dry_run: bool,
    ) -> Result<PruneReport, StorageError> {
        self.fault.before(StorageOperation::Prune)?;
        let before = fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        let page_before = self.page_meta()?;
        let cutoff = (Utc::now() - Duration::days(cfg.retention_days as i64)).to_rfc3339();
        let mut ids: Vec<String> = self.conn.prepare("SELECT session_id FROM sessions WHERE ended_at IS NOT NULL AND COALESCE(last_activity_at,updated_at) < ?1 ORDER BY COALESCE(last_activity_at,updated_at)")?.query_map([&cutoff], |r| r.get(0))?.collect::<Result<_, _>>()?;
        let total = self.count("sessions")?;
        let target = total.saturating_sub(cfg.max_sessions as u64);
        if (ids.len() as u64) < target {
            let mut q = self.conn.prepare("SELECT session_id FROM sessions WHERE ended_at IS NOT NULL ORDER BY COALESCE(last_activity_at,updated_at)")?;
            for id in q.query_map([], |r| r.get::<_, String>(0))? {
                let id = id?;
                if !ids.contains(&id) {
                    ids.push(id);
                }
                if ids.len() as u64 >= target {
                    break;
                }
            }
        }
        let limit = cfg.max_database_megabytes.saturating_mul(1024 * 1024);
        let logical_before = (page_before.0.saturating_sub(page_before.2)) * page_before.1;
        if logical_before > limit {
            let mut q = self.conn.prepare("SELECT session_id FROM sessions WHERE ended_at IS NOT NULL ORDER BY COALESCE(last_activity_at,updated_at)")?;
            for id in q.query_map([], |r| r.get::<_, String>(0))? {
                let id = id?;
                if !ids.contains(&id) {
                    ids.push(id);
                }
                if ids.len() as u64 >= total {
                    break;
                }
            }
        }
        let mut report = PruneReport {
            dry_run,
            sessions_affected: ids.len() as u64,
            size_enforcement_runs: 1,
            ..Default::default()
        };
        if !dry_run && !ids.is_empty() {
            let tx = self.conn.transaction()?;
            for id in &ids {
                tx.execute(
                    "DELETE FROM sessions WHERE session_id=?1 AND ended_at IS NOT NULL",
                    [id],
                )?;
            }
            tx.commit()?;
        }
        let page_after = self.page_meta()?;
        let logical_after = (page_after.0.saturating_sub(page_after.2)) * page_after.1;
        report.size_target_reached = logical_after <= limit;
        report.size_target_not_reached = !report.size_target_reached;
        report.physical_bytes_before = before;
        report.physical_bytes_after = fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        report.freelist_pages_before = page_before.2;
        report.freelist_pages_after = page_after.2;
        report.rows_affected = report.sessions_affected;
        Ok(report)
    }
    pub fn export(&self) -> Result<serde_json::Value, StorageError> {
        let sessions = self.list(usize::MAX, false)?;
        let mut turns = Vec::new();
        let mut comps = Vec::new();
        for s in &sessions {
            turns.extend(self.turns(&s.session_id)?);
            comps.extend(self.compactions(&s.session_id)?)
        }
        Ok(
            serde_json::json!({"schema_version":SCHEMA_VERSION,"exported_at":Utc::now().to_rfc3339(),"sessions":sessions,"turn_summaries":turns,"compaction_events":comps}),
        )
    }
    #[cfg(test)]
    pub(crate) fn export_to_path(
        &self,
        output: &Path,
        fault: &dyn StorageFaultInjector,
    ) -> Result<(), StorageError> {
        fault.before(StorageOperation::ExportWrite)?;
        if output.exists() {
            return Err(StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "export destination exists",
            )));
        }
        let parent = output.parent().ok_or_else(|| {
            StorageError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "export destination has no parent",
            ))
        })?;
        fs::create_dir_all(parent)?;
        let tmp = output.with_extension("json.tmp");
        let text = serde_json::to_vec_pretty(&self.export()?)
            .map_err(|e| StorageError::Io(std::io::Error::other(e.to_string())))?;
        fs::write(&tmp, text)?;
        fs::rename(&tmp, output).map_err(StorageError::Io)
    }
    pub fn scrub(&mut self) -> Result<u64, StorageError> {
        Ok(self.conn.execute("UPDATE sessions SET project=''", [])? as u64)
    }
    pub fn doctor(path: &Path, enabled: bool) -> DoctorReport {
        let present = path.is_file();
        let bytes = fs::metadata(path).map(|m| m.len()).unwrap_or(0);
        match Self::open(path) {
            Ok(db) => {
                let st = db.stats().ok();
                let pages = db.page_meta().unwrap_or_default();
                DoctorReport {
                    enabled,
                    present,
                    path: path.display().to_string(),
                    schema_version: db.schema_version().ok(),
                    database_bytes: bytes,
                    page_count: pages.0,
                    page_size: pages.1,
                    freelist_pages: pages.2,
                    logical_used_bytes: (pages.0.saturating_sub(pages.2)) * pages.1,
                    sessions: st.as_ref().map_or(0, |x| x.sessions),
                    completed_turns: st.as_ref().map_or(0, |x| x.completed_turns),
                    compactions: st.as_ref().map_or(0, |x| x.compactions),
                    rate_limit_snapshots: st.as_ref().map_or(0, |x| x.rate_limit_snapshots),
                    oldest: st.as_ref().and_then(|x| x.oldest.clone()),
                    newest: st.as_ref().and_then(|x| x.newest.clone()),
                    last_successful_write: None,
                    last_automatic_prune: None,
                    queue_high_water: 0,
                    integrity: db
                        .conn
                        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
                        .unwrap_or_else(|e| format!("error: {e}")),
                    error: None,
                }
            }
            Err(e) => DoctorReport {
                enabled,
                present,
                path: path.display().to_string(),
                schema_version: None,
                database_bytes: bytes,
                page_count: 0,
                page_size: 0,
                freelist_pages: 0,
                logical_used_bytes: 0,
                sessions: 0,
                completed_turns: 0,
                compactions: 0,
                rate_limit_snapshots: 0,
                oldest: None,
                newest: None,
                last_successful_write: None,
                last_automatic_prune: None,
                queue_high_water: 0,
                integrity: "unavailable".into(),
                error: Some(e.to_string()),
            },
        }
    }
}

fn turn_key(t: &TurnTiming) -> Option<String> {
    t.turn_id
        .clone()
        .or_else(|| match (t.total.started_at, t.total.completed_at) {
            (Some(started), Some(completed)) => Some(format!(
                "{}:{}",
                started.to_rfc3339(),
                completed.to_rfc3339()
            )),
            (None, Some(completed)) => Some(completed.to_rfc3339()),
            _ => None,
        })
}
fn dur(v: &codexscope_core::MetricValue<Option<codexscope_core::DurationValue>>) -> Option<i64> {
    v.value.map(|x| x.milliseconds.min(i64::MAX as u64) as i64)
}
fn upsert_turn(
    tx: &rusqlite::Transaction<'_>,
    s: &SessionSnapshot,
    t: &TurnTiming,
    key: &str,
) -> Result<u64, StorageError> {
    let sql = "INSERT INTO turn_summaries(session_id,turn_key,started_at,completed_at,duration_ms,first_model_event_latency_ms,busy_ms,unaccounted_ms,command_ms,unique_command_ms,tool_ms,unique_tool_ms,unique_mcp_ms,unique_web_search_ms,approval_wait_ms,user_wait_ms,model_active_ms,throughput,input_tokens,cached_input_tokens,output_tokens,reasoning_tokens,cost_microunits,quality,completion_status,model) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26) ON CONFLICT(session_id,turn_key) DO UPDATE SET started_at=COALESCE(started_at,excluded.started_at),completed_at=COALESCE(excluded.completed_at,completed_at),duration_ms=CASE WHEN quality <> 'Exact' OR excluded.quality='Exact' THEN COALESCE(excluded.duration_ms,duration_ms) ELSE duration_ms END,quality=CASE WHEN excluded.quality='Exact' OR (quality='Unavailable' AND excluded.quality IN ('Derived','Estimated')) OR (quality='Estimated' AND excluded.quality='Derived') THEN excluded.quality ELSE quality END,completion_status=CASE WHEN excluded.quality='Exact' THEN excluded.completion_status ELSE completion_status END,model=COALESCE(excluded.model,model)";
    Ok(tx.execute(
        sql,
        params![
            s.session_id,
            key,
            t.total.started_at.map(|x| x.to_rfc3339()),
            t.total.completed_at.map(|x| x.to_rfc3339()),
            dur(&t.total.duration),
            dur(&t.first_model_event_latency),
            dur(&t.overall_busy_time),
            dur(&t.unaccounted_time),
            dur(&t.command_time),
            dur(&t.unique_command_time),
            dur(&t.tool_time),
            dur(&t.unique_tool_time),
            dur(&t.unique_mcp_time),
            dur(&t.unique_web_search_time),
            dur(&t.approval_wait_time),
            dur(&t.user_wait_time),
            dur(&t.model_active.duration),
            t.effective_output_tokens_per_second.value,
            s.latest_turn_tokens.input.value.map(|x| x as i64),
            s.latest_turn_tokens.cached_input.value.map(|x| x as i64),
            s.latest_turn_tokens.output.value.map(|x| x as i64),
            s.latest_turn_tokens.reasoning.value.map(|x| x as i64),
            s.cost
                .latest_turn
                .total
                .value
                .as_ref()
                .map(|x| x.microunits as i64),
            format!("{:?}", t.total.duration.quality),
            "completed",
            t.model.value.clone()
        ],
    )? as u64)
}
fn upsert_rate(
    tx: &rusqlite::Transaction<'_>,
    r: &RateLimitAccountSnapshot,
) -> Result<(), StorageError> {
    let Some(at) = r.observed_at else {
        return Ok(());
    };
    let w = |x: Option<&codexscope_core::RateLimitWindow>| {
        (
            x.and_then(|v| v.window_duration_minutes.value),
            x.and_then(|v| v.used_percent.value),
            x.and_then(|v| v.remaining_percent.value),
            x.and_then(|v| v.resets_at.value).map(|v| v.to_rfc3339()),
        )
    };
    let a = w(r.primary.as_ref());
    let b = w(r.secondary.as_ref());
    tx.execute("INSERT INTO rate_limit_snapshots(account_scope,observed_at,plan_type,primary_window_minutes,primary_used_percent,primary_remaining_percent,primary_reset_at,secondary_window_minutes,secondary_used_percent,secondary_remaining_percent,secondary_reset_at,freshness,reset_credit_count) VALUES('local-account',?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12) ON CONFLICT(account_scope,observed_at) DO NOTHING",params![at.to_rfc3339(),r.plan_type.value,a.0,a.1,a.2,a.3,b.0,b.1,b.2,b.3,format!("{:?}",r.freshness),r.reset_credits.as_ref().map(|x|x.available_count as i64)])?;
    Ok(())
}

fn row_session(r: &rusqlite::Row<'_>) -> rusqlite::Result<StoredSession> {
    Ok(StoredSession {
        session_id: r.get(0)?,
        project: r.get(1)?,
        surface: r.get(2)?,
        started_at: r.get(3)?,
        ended_at: r.get(4)?,
        last_activity_at: r.get(5)?,
        status: r.get(6)?,
        model: r.get(7)?,
        reasoning_effort: r.get(8)?,
        completed_turns: r.get::<_, i64>(9)? as u64,
        input_tokens: r.get::<_, i64>(10)? as u64,
        cached_input_tokens: r.get::<_, i64>(11)? as u64,
        output_tokens: r.get::<_, i64>(12)? as u64,
        reasoning_tokens: r.get::<_, i64>(13)? as u64,
        total_tokens: r.get::<_, i64>(14)? as u64,
        known_cost_microunits: r.get::<_, Option<i64>>(15)?.map(|x| x as u64),
        unpriced_tokens: r.get::<_, i64>(16)? as u64,
        updated_at: r.get(17)?,
    })
}
fn row_turn(r: &rusqlite::Row<'_>) -> rusqlite::Result<StoredTurn> {
    Ok(StoredTurn {
        session_id: r.get(0)?,
        turn_key: r.get(1)?,
        started_at: r.get(2)?,
        completed_at: r.get(3)?,
        duration_ms: r.get::<_, Option<i64>>(4)?.map(|x| x as u64),
        first_model_event_latency_ms: r.get::<_, Option<i64>>(5)?.map(|x| x as u64),
        busy_ms: r.get::<_, Option<i64>>(6)?.map(|x| x as u64),
        unaccounted_ms: r.get::<_, Option<i64>>(7)?.map(|x| x as u64),
        command_ms: r.get::<_, Option<i64>>(8)?.map(|x| x as u64),
        unique_command_ms: r.get::<_, Option<i64>>(9)?.map(|x| x as u64),
        tool_ms: r.get::<_, Option<i64>>(10)?.map(|x| x as u64),
        unique_tool_ms: r.get::<_, Option<i64>>(11)?.map(|x| x as u64),
        unique_mcp_ms: r.get::<_, Option<i64>>(12)?.map(|x| x as u64),
        unique_web_search_ms: r.get::<_, Option<i64>>(13)?.map(|x| x as u64),
        approval_wait_ms: r.get::<_, Option<i64>>(14)?.map(|x| x as u64),
        user_wait_ms: r.get::<_, Option<i64>>(15)?.map(|x| x as u64),
        model_active_ms: r.get::<_, Option<i64>>(16)?.map(|x| x as u64),
        throughput: r.get(17)?,
        input_tokens: r.get::<_, Option<i64>>(18)?.map(|x| x as u64),
        cached_input_tokens: r.get::<_, Option<i64>>(19)?.map(|x| x as u64),
        output_tokens: r.get::<_, Option<i64>>(20)?.map(|x| x as u64),
        reasoning_tokens: r.get::<_, Option<i64>>(21)?.map(|x| x as u64),
        cost_microunits: r.get::<_, Option<i64>>(22)?.map(|x| x as u64),
        quality: r.get(23)?,
        completion_status: r.get(24)?,
        model: r.get(25)?,
    })
}
fn row_compaction(r: &rusqlite::Row<'_>) -> rusqlite::Result<StoredCompaction> {
    Ok(StoredCompaction {
        session_id: r.get(0)?,
        event_key: r.get(1)?,
        timestamp: r.get(2)?,
        sequence: r.get::<_, Option<i64>>(3)?.map(|x| x as u64),
        source_event_type: r.get(4)?,
        before_tokens: r.get::<_, Option<i64>>(5)?.map(|x| x as u64),
        after_tokens: r.get::<_, Option<i64>>(6)?.map(|x| x as u64),
        reclaimed_tokens: r.get::<_, Option<i64>>(7)?.map(|x| x as u64),
        quality: r.get(8)?,
        observed: r.get::<_, i64>(9)? != 0,
    })
}

fn migrate(c: &Connection) -> Result<(), StorageError> {
    c.execute_batch("CREATE TABLE IF NOT EXISTS schema_migrations(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL); CREATE TABLE IF NOT EXISTS storage_metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL); CREATE TABLE IF NOT EXISTS sessions(session_id TEXT PRIMARY KEY,project TEXT NOT NULL,surface TEXT NOT NULL,started_at TEXT,ended_at TEXT,last_activity_at TEXT,status TEXT NOT NULL,model TEXT,reasoning_effort TEXT,completed_turns INTEGER NOT NULL DEFAULT 0,input_tokens INTEGER NOT NULL DEFAULT 0,cached_input_tokens INTEGER NOT NULL DEFAULT 0,output_tokens INTEGER NOT NULL DEFAULT 0,reasoning_tokens INTEGER NOT NULL DEFAULT 0,total_tokens INTEGER NOT NULL DEFAULT 0,known_cost_microunits INTEGER,unpriced_tokens INTEGER NOT NULL DEFAULT 0,updated_at TEXT NOT NULL); CREATE TABLE IF NOT EXISTS turn_summaries(session_id TEXT NOT NULL,turn_key TEXT NOT NULL,started_at TEXT,completed_at TEXT,duration_ms INTEGER,first_model_event_latency_ms INTEGER,busy_ms INTEGER,unaccounted_ms INTEGER,command_ms INTEGER,unique_command_ms INTEGER,tool_ms INTEGER,unique_tool_ms INTEGER,unique_mcp_ms INTEGER,unique_web_search_ms INTEGER,approval_wait_ms INTEGER,user_wait_ms INTEGER,model_active_ms INTEGER,throughput REAL,input_tokens INTEGER,cached_input_tokens INTEGER,output_tokens INTEGER,reasoning_tokens INTEGER,cost_microunits INTEGER,quality TEXT NOT NULL,completion_status TEXT NOT NULL,model TEXT,PRIMARY KEY(session_id,turn_key),FOREIGN KEY(session_id) REFERENCES sessions(session_id) ON DELETE CASCADE); CREATE TABLE IF NOT EXISTS compaction_events(session_id TEXT NOT NULL,event_key TEXT NOT NULL,timestamp TEXT NOT NULL,sequence INTEGER,source_event_type TEXT NOT NULL,before_tokens INTEGER,after_tokens INTEGER,reclaimed_tokens INTEGER,quality TEXT NOT NULL,observed INTEGER NOT NULL,PRIMARY KEY(session_id,event_key),FOREIGN KEY(session_id) REFERENCES sessions(session_id) ON DELETE CASCADE); CREATE TABLE IF NOT EXISTS rate_limit_snapshots(account_scope TEXT NOT NULL,observed_at TEXT NOT NULL,plan_type TEXT,primary_window_minutes INTEGER,primary_used_percent REAL,primary_remaining_percent REAL,primary_reset_at TEXT,secondary_window_minutes INTEGER,secondary_used_percent REAL,secondary_remaining_percent REAL,secondary_reset_at TEXT,freshness TEXT NOT NULL,reset_credit_count INTEGER,PRIMARY KEY(account_scope,observed_at)); CREATE INDEX IF NOT EXISTS sessions_activity ON sessions(last_activity_at); CREATE INDEX IF NOT EXISTS turns_session ON turn_summaries(session_id); CREATE INDEX IF NOT EXISTS compactions_session ON compaction_events(session_id); INSERT OR IGNORE INTO schema_migrations VALUES(1,datetime('now')); ")?;
    let current: i64 = c.query_row(
        "SELECT COALESCE(MAX(version),0) FROM schema_migrations",
        [],
        |r| r.get(0),
    )?;
    if current > SCHEMA_VERSION {
        return Err(StorageError::UnsupportedSchema(current));
    }
    for (table, column, definition) in [
        ("turn_summaries", "first_model_event_latency_ms", "INTEGER"),
        ("turn_summaries", "busy_ms", "INTEGER"),
        ("turn_summaries", "unaccounted_ms", "INTEGER"),
        ("turn_summaries", "command_ms", "INTEGER"),
        ("turn_summaries", "unique_command_ms", "INTEGER"),
        ("turn_summaries", "tool_ms", "INTEGER"),
        ("turn_summaries", "unique_tool_ms", "INTEGER"),
        ("turn_summaries", "unique_mcp_ms", "INTEGER"),
        ("turn_summaries", "unique_web_search_ms", "INTEGER"),
        ("turn_summaries", "approval_wait_ms", "INTEGER"),
        ("turn_summaries", "user_wait_ms", "INTEGER"),
        ("turn_summaries", "model_active_ms", "INTEGER"),
        ("turn_summaries", "throughput", "REAL"),
        ("turn_summaries", "input_tokens", "INTEGER"),
        ("turn_summaries", "cached_input_tokens", "INTEGER"),
        ("turn_summaries", "output_tokens", "INTEGER"),
        ("turn_summaries", "reasoning_tokens", "INTEGER"),
        ("turn_summaries", "cost_microunits", "INTEGER"),
        (
            "turn_summaries",
            "completion_status",
            "TEXT NOT NULL DEFAULT 'completed'",
        ),
        ("turn_summaries", "model", "TEXT"),
        ("compaction_events", "sequence", "INTEGER"),
        (
            "compaction_events",
            "source_event_type",
            "TEXT NOT NULL DEFAULT 'CompactionCompleted'",
        ),
        (
            "compaction_events",
            "observed",
            "INTEGER NOT NULL DEFAULT 1",
        ),
        ("rate_limit_snapshots", "plan_type", "TEXT"),
        ("rate_limit_snapshots", "primary_window_minutes", "INTEGER"),
        ("rate_limit_snapshots", "primary_remaining_percent", "REAL"),
        ("rate_limit_snapshots", "primary_reset_at", "TEXT"),
        (
            "rate_limit_snapshots",
            "secondary_window_minutes",
            "INTEGER",
        ),
        ("rate_limit_snapshots", "secondary_used_percent", "REAL"),
        (
            "rate_limit_snapshots",
            "secondary_remaining_percent",
            "REAL",
        ),
        ("rate_limit_snapshots", "secondary_reset_at", "TEXT"),
        ("rate_limit_snapshots", "reset_credit_count", "INTEGER"),
    ] {
        let exists = c
            .prepare(&format!("PRAGMA table_info({table})"))?
            .query_map([], |r| r.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .any(|name| name == column);
        if !exists {
            c.execute(
                &format!("ALTER TABLE {table} ADD COLUMN {column} {definition}"),
                [],
            )?;
        }
    }
    // Schema v2 makes the existing separate token-category columns part of
    // the public storage contract. The migration is intentionally additive:
    // it preserves sanitized data and never repurposes total_tokens.
    if current < 2 {
        c.execute(
            "INSERT OR IGNORE INTO schema_migrations(version, applied_at) VALUES(2, datetime('now'))",
            [],
        )?;
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct WriterStats {
    pub database_opens: u64,
    pub intents_received: u64,
    pub intents_coalesced: u64,
    pub intents_dropped: u64,
    pub queue_high_water: usize,
    pub batches: u64,
    pub successful_transactions: u64,
    pub failed_transactions: u64,
    pub lock_timeouts: u64,
    pub rows_inserted: u64,
    pub rows_updated: u64,
    pub duplicate_upserts_suppressed: u64,
    pub shutdown_flushes: u64,
    pub shutdown_flush_failures: u64,
    pub automatic_prune_attempts: u64,
    pub automatic_prune_considered: u64,
    pub automatic_prune_skipped_interval: u64,
    pub automatic_prune_startup: u64,
    pub automatic_prune_post_session: u64,
    pub automatic_prune_successes: u64,
    pub automatic_prune_failures: u64,
}
enum Intent {
    Snapshot(Box<SessionSnapshot>),
    CompletedTurn(Box<SessionSnapshot>, Box<TurnTiming>),
    Rate(Box<RateLimitAccountSnapshot>),
}
pub struct HistoryWriter {
    tx: Option<mpsc::SyncSender<Intent>>,
    stats: Arc<Mutex<WriterStats>>,
    join: Option<thread::JoinHandle<()>>,
}
impl HistoryWriter {
    pub fn start(path: PathBuf, batch_seconds: u64) -> Result<Self, StorageError> {
        Self::start_with_config(path, batch_seconds, false, PruneConfig::default())
    }
    pub fn start_with_config(
        path: PathBuf,
        batch_seconds: u64,
        auto_prune: bool,
        prune: PruneConfig,
    ) -> Result<Self, StorageError> {
        Self::start_with_config_and_fault(
            path,
            batch_seconds,
            auto_prune,
            prune,
            Arc::new(NoFaultInjector),
        )
    }
    pub(crate) fn start_with_config_and_fault(
        path: PathBuf,
        batch_seconds: u64,
        auto_prune: bool,
        prune: PruneConfig,
        fault: Arc<dyn StorageFaultInjector>,
    ) -> Result<Self, StorageError> {
        let (tx, rx) = mpsc::sync_channel(QUEUE_BOUND);
        let stats = Arc::new(Mutex::new(WriterStats::default()));
        let out = stats.clone();
        let shutdown_requested = Arc::new(AtomicBool::new(false));
        let shutdown_requested_thread = shutdown_requested.clone();
        let database = HistoryDatabase::open_with_fault_injector(path, fault)?;
        {
            let mut stats = stats.lock().unwrap();
            stats.database_opens = 1;
        }
        let join = thread::Builder::new()
            .name("codexscope-history".into())
            .spawn(move || {
                let mut db = database;
                let mut pending: HashMap<String, Intent> = HashMap::new();
                let flush = |p: &mut HashMap<String, Intent>, db: &mut HistoryDatabase| {
                    if p.is_empty() {
                        return;
                    }
                    let batch = std::mem::take(p);
                    {
                        let mut s = out.lock().unwrap();
                        s.batches = s.batches.saturating_add(1);
                    }
                    for (_, i) in batch {
                        let completed_session = matches!(&i, Intent::Snapshot(s) if matches!(s.status, SessionStatus::Completed | SessionStatus::Disconnected));
                        let r = match i {
                            Intent::Snapshot(s) => db.apply_snapshot(&s, false, None),
                            Intent::CompletedTurn(s, t) => db.persist_completed_turn(&s, &t).map(|n| (n, 0)),
                            Intent::Rate(r) => db.upsert_rate_limits(&r).map(|()| (0, 0)),
                        };
                        match r {
                            Ok((a, b)) => {
                                let mut s = out.lock().unwrap();
                                s.successful_transactions =
                                    s.successful_transactions.saturating_add(1);
                                s.rows_inserted = s.rows_inserted.saturating_add(a + b + 1);
                                if completed_session && auto_prune {
                                    drop(s);
                                    let mut stats = out.lock().unwrap();
                                    stats.automatic_prune_considered = stats.automatic_prune_considered.saturating_add(1);
                                    match db.automatic_prune(Utc::now(), &prune) {
                                        Ok(Some(_)) => { stats.automatic_prune_attempts = stats.automatic_prune_attempts.saturating_add(1); stats.automatic_prune_post_session = stats.automatic_prune_post_session.saturating_add(1); stats.automatic_prune_successes = stats.automatic_prune_successes.saturating_add(1); }
                                        Ok(None) => stats.automatic_prune_skipped_interval = stats.automatic_prune_skipped_interval.saturating_add(1),
                                        Err(_) => { stats.automatic_prune_attempts = stats.automatic_prune_attempts.saturating_add(1); stats.automatic_prune_post_session = stats.automatic_prune_post_session.saturating_add(1); stats.automatic_prune_failures = stats.automatic_prune_failures.saturating_add(1); }
                                    }
                                }
                            }
                            Err(error) => {
                                let mut s = out.lock().unwrap();
                                s.failed_transactions = s.failed_transactions.saturating_add(1);
                                if is_lock_error(&error) { s.lock_timeouts = s.lock_timeouts.saturating_add(1); }
                                if shutdown_requested_thread.load(Ordering::Relaxed) {
                                    s.shutdown_flush_failures = s.shutdown_flush_failures.saturating_add(1);
                                }
                            }
                        }
                    }
                };
                if auto_prune {
                    let mut stats = out.lock().unwrap();
                    stats.automatic_prune_considered = stats.automatic_prune_considered.saturating_add(1);
                    match db.automatic_prune(Utc::now(), &prune) {
                        Ok(Some(_)) => { stats.automatic_prune_attempts = stats.automatic_prune_attempts.saturating_add(1); stats.automatic_prune_startup = stats.automatic_prune_startup.saturating_add(1); stats.automatic_prune_successes = stats.automatic_prune_successes.saturating_add(1); }
                        Ok(None) => stats.automatic_prune_skipped_interval = stats.automatic_prune_skipped_interval.saturating_add(1),
                        Err(_) => { stats.automatic_prune_attempts = stats.automatic_prune_attempts.saturating_add(1); stats.automatic_prune_startup = stats.automatic_prune_startup.saturating_add(1); stats.automatic_prune_failures = stats.automatic_prune_failures.saturating_add(1); }
                    }
                }
                let timeout = StdDuration::from_secs(batch_seconds.max(1));
                loop {
                    match rx.recv_timeout(timeout) {
                        Ok(i) => {
                            let k = match &i {
                                Intent::Snapshot(s) => s.session_id.clone(),
                                Intent::CompletedTurn(s, t) => format!("turn:{}:{}", s.session_id, turn_key(t).unwrap_or_default()),
                                Intent::Rate(_) => "local-account".into(),
                            };
                            let mut s = out.lock().unwrap();
                            if pending.insert(k, i).is_some() {
                                s.intents_coalesced += 1
                            } else {
                                s.intents_received += 1
                            }
                            s.queue_high_water = s.queue_high_water.max(pending.len());
                        }
                        Err(mpsc::RecvTimeoutError::Timeout) => flush(&mut pending, &mut db),
                        Err(mpsc::RecvTimeoutError::Disconnected) => {
                            shutdown_requested_thread.store(true, Ordering::Relaxed);
                            if db.fault.before(StorageOperation::ShutdownFlush).is_err() {
                                let mut stats = out.lock().unwrap();
                                stats.shutdown_flush_failures = stats.shutdown_flush_failures.saturating_add(1);
                            }
                            flush(&mut pending, &mut db);
                            break;
                        }
                    }
                }
            })
            .map_err(StorageError::Io)?;
        Ok(Self {
            tx: Some(tx),
            stats,
            join: Some(join),
        })
    }
    pub fn send(&self, s: &SessionSnapshot) {
        self.send_intent(Intent::Snapshot(Box::new(s.clone())))
    }
    pub fn send_rate_limits(&self, r: &RateLimitAccountSnapshot) {
        self.send_intent(Intent::Rate(Box::new(r.clone())))
    }
    pub fn send_completed_turn(&self, s: &SessionSnapshot, t: &TurnTiming) {
        if let Some(tx) = &self.tx {
            if tx
                .send(Intent::CompletedTurn(
                    Box::new(s.clone()),
                    Box::new(t.clone()),
                ))
                .is_err()
            {
                let mut stats = self.stats.lock().unwrap();
                stats.intents_dropped = stats.intents_dropped.saturating_add(1);
            }
        }
    }
    fn send_intent(&self, i: Intent) {
        if let Some(tx) = &self.tx {
            match tx.try_send(i) {
                Ok(()) => {}
                Err(mpsc::TrySendError::Full(_)) => self.stats.lock().unwrap().intents_dropped += 1,
                Err(mpsc::TrySendError::Disconnected(_)) => {}
            }
        }
    }
    pub fn stats(&self) -> WriterStats {
        self.stats.lock().unwrap().clone()
    }
    pub fn shutdown(self) {
        let _ = self.shutdown_with_stats();
    }
    pub fn shutdown_with_stats(mut self) -> WriterStats {
        self.tx.take();
        if let Some(j) = self.join.take() {
            if j.join().is_err() {
                self.stats.lock().unwrap().shutdown_flush_failures += 1
            }
        }
        self.stats.lock().unwrap().shutdown_flushes += 1;
        self.stats()
    }
}

fn is_lock_error(error: &StorageError) -> bool {
    matches!(error, StorageError::Sql(rusqlite::Error::SqliteFailure(e, _)) if matches!(e.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use codexscope_codex::normalize_record;
    use codexscope_core::{
        Capabilities, ContextConfig, MetricQuality, MetricValue, PricingConfig, ProjectIdentity,
        SessionSnapshot, SessionSummary, TimingConfig, TokenMetrics, TokenSemantics,
        parse_rate_limit_snapshot, reduce_event_with_pricing,
    };
    use serde_json::Value;
    use tempfile::tempdir;

    struct OnceFault {
        operation: StorageOperation,
        remaining: Mutex<u32>,
    }
    impl OnceFault {
        fn new(operation: StorageOperation) -> Arc<Self> {
            Arc::new(Self {
                operation,
                remaining: Mutex::new(1),
            })
        }
    }
    impl StorageFaultInjector for OnceFault {
        fn before(&self, operation: StorageOperation) -> Result<(), StorageError> {
            let mut remaining = self.remaining.lock().unwrap();
            if operation == self.operation && *remaining > 0 {
                *remaining -= 1;
                return Err(StorageError::Io(std::io::Error::other(
                    "injected storage fault",
                )));
            }
            Ok(())
        }
    }
    #[test]
    fn creates_and_migrates() {
        let d = tempdir().unwrap();
        let db = HistoryDatabase::open(d.path().join("h.sqlite")).unwrap();
        assert_eq!(db.schema_version().unwrap(), SCHEMA_VERSION)
    }
    #[test]
    fn default_path_is_not_codex_home() {
        assert!(!default_database_path().to_string_lossy().contains(".codex"))
    }
    #[test]
    fn schema_is_metadata_only_and_clear_is_safe() {
        let d = tempdir().unwrap();
        let db = HistoryDatabase::open(d.path().join("h.sqlite")).unwrap();
        let names: Vec<String> = db
            .conn
            .prepare("SELECT name FROM sqlite_master WHERE type='table'")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert!(names.contains(&"sessions".into()));
        assert!(
            !names.iter().any(|n| n.contains("prompt")
                || n.contains("response")
                || n.contains("credential"))
        )
    }
    #[test]
    fn snapshot_upsert_is_idempotent_and_does_not_store_path() {
        let d = tempdir().unwrap();
        let mut db = HistoryDatabase::open(d.path().join("h.sqlite")).unwrap();
        let s = SessionSnapshot::new(
            &SessionSummary {
                session_id: "safe-session".into(),
                last_modified: Utc::now(),
                rollout_path: Some("C:\\private\\rollout.jsonl".into()),
                project: ProjectIdentity {
                    display_name: Some("demo".into()),
                    path: Some("C:\\private".into()),
                },
                active: false,
            },
            Capabilities {
                rollout_jsonl: true,
                app_server: false,
                rate_limits: false,
            },
        );
        db.upsert_snapshot(&s).unwrap();
        db.upsert_snapshot(&s).unwrap();
        assert_eq!(db.stats().unwrap().sessions, 1);
        let raw: String = db
            .conn
            .query_row(
                "SELECT project FROM sessions WHERE session_id='safe-session'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(raw, "demo");
        assert!(!raw.contains("private"))
    }

    #[test]
    fn partial_live_snapshot_cannot_replace_repaired_history() {
        let d = tempdir().unwrap();
        let path = d.path().join("repaired.sqlite");
        let mut db = HistoryDatabase::open(&path).unwrap();
        db.conn
            .execute(
                "INSERT INTO sessions(session_id,project,surface,status,model,reasoning_effort,completed_turns,input_tokens,cached_input_tokens,output_tokens,reasoning_tokens,total_tokens,known_cost_microunits,unpriced_tokens,updated_at) VALUES('repaired','fixture','Cli','Completed','gpt-5.6-luna','medium',158,300_000_000,20_000_000,400_000_000,77_911_400,797_911_400,70_100_657,0,'2026-07-17T00:00:00Z')",
                [],
            )
            .unwrap();
        let summary = SessionSummary {
            session_id: "repaired".into(),
            last_modified: Utc::now(),
            rollout_path: None,
            project: ProjectIdentity {
                display_name: None,
                path: None,
            },
            active: true,
        };
        let mut partial = SessionSnapshot::new(
            &summary,
            Capabilities {
                rollout_jsonl: true,
                app_server: false,
                rate_limits: false,
            },
        );
        partial.status = SessionStatus::Discovering;
        db.upsert_snapshot(&partial).unwrap();
        let stored = db.list(10, false).unwrap().pop().unwrap();
        assert_eq!(stored.total_tokens, 797_911_400);
        assert_eq!(stored.known_cost_microunits, Some(70_100_657));
        assert_eq!(stored.model.as_deref(), Some("gpt-5.6-luna"));

        partial.model = MetricValue {
            value: Some("gpt-5.6-luna".into()),
            quality: MetricQuality::Exact,
        };
        partial.tokens = TokenMetrics {
            input: MetricValue {
                value: Some(400_000_000),
                quality: MetricQuality::Exact,
            },
            cached_input: MetricValue {
                value: Some(20_000_000),
                quality: MetricQuality::Exact,
            },
            output: MetricValue {
                value: Some(500_000_000),
                quality: MetricQuality::Exact,
            },
            reasoning: MetricValue {
                value: Some(77_911_400),
                quality: MetricQuality::Exact,
            },
            total: MetricValue {
                value: Some(997_911_400),
                quality: MetricQuality::Exact,
            },
            semantics: TokenSemantics::Cumulative,
        };
        db.upsert_snapshot(&partial).unwrap();
        let stored = db.list(10, false).unwrap().pop().unwrap();
        assert_eq!(stored.total_tokens, 997_911_400);
        assert_eq!(stored.input_tokens, 400_000_000);
        assert_eq!(stored.known_cost_microunits, Some(70_100_657));
    }

    #[test]
    fn writer_start_and_stop_without_intents_does_not_change_repaired_database() {
        let d = tempdir().unwrap();
        let path = d.path().join("tui-clone.sqlite");
        {
            let db = HistoryDatabase::open(&path).unwrap();
            for i in 0..48 {
                db.conn
                    .execute(
                        "INSERT INTO sessions(session_id,project,surface,status,completed_turns,total_tokens,updated_at) VALUES(?1,'fixture','Cli','Completed',?2,?3,'2026-07-17T00:00:00Z')",
                        params![format!("session-{i}"), if i < 14 { 4 } else { 3 }, if i == 47 { 797_911_400 - 47 * 16_000_000 } else { 16_000_000 }],
                    )
                    .unwrap();
            }
        }
        let mut before = HistoryDatabase::open_read_only(&path)
            .unwrap()
            .export()
            .unwrap();
        before["exported_at"] = serde_json::Value::Null;
        let writer = HistoryWriter::start(path.clone(), 1).unwrap();
        let stats = writer.shutdown_with_stats();
        let mut after = HistoryDatabase::open_read_only(&path)
            .unwrap()
            .export()
            .unwrap();
        after["exported_at"] = serde_json::Value::Null;
        assert_eq!(before, after);
        assert_eq!(stats.intents_received, 0);
        assert_eq!(after["sessions"].as_array().unwrap().len(), 48);
    }

    fn reconciliation_session(id: &str, tokens: u64) -> StoredSession {
        StoredSession {
            session_id: id.into(),
            project: "fixture".into(),
            surface: "Cli".into(),
            started_at: None,
            ended_at: None,
            last_activity_at: None,
            status: "Completed".into(),
            model: Some("gpt-5.6-luna".into()),
            reasoning_effort: Some("medium".into()),
            completed_turns: 1,
            input_tokens: tokens,
            cached_input_tokens: 0,
            output_tokens: 0,
            reasoning_tokens: 0,
            total_tokens: tokens,
            known_cost_microunits: None,
            unpriced_tokens: 0,
            updated_at: "2026-07-17T00:00:00Z".into(),
        }
    }

    fn reconciliation_turn(id: &str) -> StoredTurn {
        StoredTurn {
            session_id: id.into(),
            turn_key: "task-1".into(),
            started_at: None,
            completed_at: Some("2026-07-17T00:00:00Z".into()),
            duration_ms: Some(1000),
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
            input_tokens: Some(10),
            cached_input_tokens: Some(0),
            output_tokens: Some(0),
            reasoning_tokens: Some(0),
            cost_microunits: None,
            quality: "Exact".into(),
            completion_status: "completed".into(),
            model: Some("gpt-5.6-luna".into()),
        }
    }

    #[test]
    fn reconciliation_snapshot_commits_once_and_is_idempotent() {
        let d = tempdir().unwrap();
        let mut db = HistoryDatabase::open(d.path().join("reconcile.sqlite")).unwrap();
        let sessions = vec![reconciliation_session("reconciled", 10)];
        let tasks = vec![reconciliation_turn("reconciled")];
        let expected = ReconciliationTotals {
            sessions: 1,
            tasks: 1,
            input_tokens: 10,
            cached_input_tokens: 0,
            output_tokens: 0,
            reasoning_tokens: 0,
            total_tokens: 10,
        };
        assert_eq!(
            db.reconcile_sanitized(&sessions, &tasks, expected)
                .unwrap()
                .totals,
            expected
        );
        assert_eq!(
            db.reconcile_sanitized(&sessions, &tasks, expected)
                .unwrap()
                .totals,
            expected
        );
        assert_eq!(db.stats().unwrap().sessions, 1);
        assert_eq!(db.stats().unwrap().completed_turns, 1);
    }

    #[test]
    fn reconciliation_verification_failure_rolls_back_without_partial_rows() {
        let d = tempdir().unwrap();
        let mut db = HistoryDatabase::open(d.path().join("rollback.sqlite")).unwrap();
        let sessions = vec![reconciliation_session("must-rollback", 10)];
        let tasks = vec![reconciliation_turn("must-rollback")];
        let wrong = ReconciliationTotals {
            sessions: 1,
            tasks: 1,
            input_tokens: 99,
            cached_input_tokens: 0,
            output_tokens: 0,
            reasoning_tokens: 0,
            total_tokens: 99,
        };
        assert!(db.reconcile_sanitized(&sessions, &tasks, wrong).is_err());
        assert_eq!(db.stats().unwrap().sessions, 0);
        assert_eq!(db.stats().unwrap().completed_turns, 0);
    }

    #[test]
    fn reconciliation_preserves_unrelated_rows_when_expected_includes_them() {
        let d = tempdir().unwrap();
        let mut db = HistoryDatabase::open(d.path().join("unrelated.sqlite")).unwrap();
        let unrelated = reconciliation_session("unrelated", 7);
        db.reconcile_sanitized(
            std::slice::from_ref(&unrelated),
            &[],
            ReconciliationTotals {
                sessions: 1,
                input_tokens: 7,
                total_tokens: 7,
                ..Default::default()
            },
        )
        .unwrap();
        let repaired = reconciliation_session("repaired", 10);
        let expected = ReconciliationTotals {
            sessions: 2,
            tasks: 1,
            input_tokens: 17,
            total_tokens: 17,
            ..Default::default()
        };
        db.reconcile_sanitized(&[repaired], &[reconciliation_turn("repaired")], expected)
            .unwrap();
        assert!(db.show("unrelated").unwrap().is_some());
        assert!(db.show("repaired").unwrap().is_some());
    }

    #[test]
    fn sanitized_replay_persists_every_completed_turn_and_is_idempotent() {
        let d = tempdir().unwrap();
        let path = d.path().join("history.sqlite");
        let summary = SessionSummary {
            session_id: "history-replay".into(),
            last_modified: Utc::now(),
            rollout_path: None,
            project: ProjectIdentity {
                display_name: Some("fixture".into()),
                path: None,
            },
            active: false,
        };
        let capabilities = Capabilities {
            rollout_jsonl: true,
            app_server: false,
            rate_limits: false,
        };
        for _ in 0..2 {
            let mut snapshot = SessionSnapshot::new(&summary, capabilities.clone());
            let writer = HistoryWriter::start(path.clone(), 1).unwrap();
            for line in include_str!("../../../fixtures/history/sanitized-replay.jsonl").lines() {
                let value: Value = serde_json::from_str(line).unwrap();
                let event = normalize_record(&value).unwrap();
                reduce_event_with_pricing(
                    &mut snapshot,
                    &event,
                    &ContextConfig::default(),
                    &TimingConfig::default(),
                    &PricingConfig::default(),
                );
                if let Some(turn) = snapshot.timing.latest_completed_turn.as_ref() {
                    if event.kind == codexscope_core::CodexEventKind::TurnCompleted {
                        writer.send_completed_turn(&snapshot, turn);
                    }
                }
                writer.send(&snapshot);
            }
            writer.shutdown();
        }
        let db = HistoryDatabase::open(&path).unwrap();
        assert_eq!(db.stats().unwrap().sessions, 1);
        assert_eq!(db.stats().unwrap().completed_turns, 3);
        assert_eq!(db.compactions("history-replay").unwrap().len(), 1);
        assert_eq!(
            db.turns("history-replay")
                .unwrap()
                .iter()
                .map(|t| t.turn_key.as_str())
                .collect::<Vec<_>>(),
            vec!["turn-1", "turn-2", "turn-3"]
        );
        assert_eq!(db.stats().unwrap().rate_limit_snapshots, 0);
    }

    #[test]
    fn automatic_prune_interval_is_persisted_and_failure_safe() {
        let d = tempdir().unwrap();
        let mut db = HistoryDatabase::open(d.path().join("history.sqlite")).unwrap();
        let base = Utc::now();
        assert!(
            db.automatic_prune(base, &PruneConfig::default())
                .unwrap()
                .is_some()
        );
        assert!(
            db.automatic_prune(base + chrono::Duration::hours(23), &PruneConfig::default())
                .unwrap()
                .is_none()
        );
        assert!(
            db.automatic_prune(base + chrono::Duration::hours(24), &PruneConfig::default())
                .unwrap()
                .is_some()
        );
        let stored: String = db
            .conn
            .query_row(
                "SELECT value FROM storage_metadata WHERE key='last_automatic_prune'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(stored.contains("T"));
    }

    #[test]
    fn pre_rate_limit_schema_is_migrated_without_losing_session_data() {
        let d = tempdir().unwrap();
        let path = d.path().join("old.sqlite");
        let c = rusqlite::Connection::open(&path).unwrap();
        c.execute_batch("CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL); INSERT INTO schema_migrations VALUES(1, datetime('now')); CREATE TABLE storage_metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL); CREATE TABLE sessions(session_id TEXT PRIMARY KEY,project TEXT NOT NULL,surface TEXT NOT NULL,started_at TEXT,ended_at TEXT,last_activity_at TEXT,status TEXT NOT NULL,completed_turns INTEGER NOT NULL DEFAULT 0,input_tokens INTEGER NOT NULL DEFAULT 0,cached_input_tokens INTEGER NOT NULL DEFAULT 0,output_tokens INTEGER NOT NULL DEFAULT 0,reasoning_tokens INTEGER NOT NULL DEFAULT 0,total_tokens INTEGER NOT NULL DEFAULT 0,known_cost_microunits INTEGER,unpriced_tokens INTEGER NOT NULL DEFAULT 0,updated_at TEXT NOT NULL); CREATE TABLE turn_summaries(session_id TEXT NOT NULL,turn_key TEXT NOT NULL,started_at TEXT,completed_at TEXT,duration_ms INTEGER,quality TEXT NOT NULL,PRIMARY KEY(session_id,turn_key)); CREATE TABLE compaction_events(session_id TEXT NOT NULL,event_key TEXT NOT NULL,timestamp TEXT NOT NULL,before_tokens INTEGER,after_tokens INTEGER,reclaimed_tokens INTEGER,quality TEXT NOT NULL,PRIMARY KEY(session_id,event_key)); CREATE TABLE rate_limit_snapshots(account_scope TEXT NOT NULL,observed_at TEXT NOT NULL,primary_used_percent REAL,secondary_used_percent REAL,plan_type TEXT,freshness TEXT NOT NULL,PRIMARY KEY(account_scope,observed_at)); INSERT INTO sessions(session_id,project,surface,status,updated_at) VALUES('old','fixture','Cli','Completed',datetime('now')); ").unwrap();
        drop(c);
        let db = HistoryDatabase::open(&path).unwrap();
        assert_eq!(db.stats().unwrap().sessions, 1);
        let cols: Vec<String> = db
            .conn
            .prepare("PRAGMA table_info(rate_limit_snapshots)")
            .unwrap()
            .query_map([], |r| r.get(1))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert!(cols.contains(&"primary_reset_at".into()));
        assert!(cols.contains(&"secondary_window_minutes".into()));
        drop(db);
        let db2 = HistoryDatabase::open(&path).unwrap();
        assert_eq!(db2.schema_version().unwrap(), SCHEMA_VERSION);
    }

    #[test]
    fn retention_protects_active_sessions_and_dry_run_is_read_only() {
        let d = tempdir().unwrap();
        let mut db = HistoryDatabase::open(d.path().join("history.sqlite")).unwrap();
        for (id, active) in [
            ("old-completed", false),
            ("new-completed", false),
            ("active", true),
        ] {
            let summary = SessionSummary {
                session_id: id.into(),
                last_modified: Utc::now(),
                rollout_path: None,
                project: ProjectIdentity {
                    display_name: Some("fixture".into()),
                    path: None,
                },
                active,
            };
            let mut snapshot = SessionSnapshot::new(
                &summary,
                Capabilities {
                    rollout_jsonl: false,
                    app_server: false,
                    rate_limits: false,
                },
            );
            snapshot.status = if active {
                codexscope_core::SessionStatus::Thinking
            } else {
                codexscope_core::SessionStatus::Completed
            };
            snapshot.started_at = Some(Utc::now() - chrono::Duration::days(60));
            snapshot.last_activity_at = Some(Utc::now() - chrono::Duration::days(60));
            db.upsert_snapshot(&snapshot).unwrap();
        }
        let before = db.stats().unwrap().sessions;
        let dry = db
            .prune_with_config(
                &PruneConfig {
                    retention_days: 30,
                    max_sessions: 1,
                    max_database_megabytes: 100,
                },
                true,
            )
            .unwrap();
        assert!(dry.dry_run);
        assert_eq!(db.stats().unwrap().sessions, before);
        db.prune_with_config(
            &PruneConfig {
                retention_days: 30,
                max_sessions: 1,
                max_database_megabytes: 100,
            },
            false,
        )
        .unwrap();
        assert!(db.show("active").unwrap().is_some());
        assert!(db.show("old-completed").unwrap().is_none());
        assert!(db.show("new-completed").unwrap().is_none());
    }

    #[test]
    fn writer_pressure_preserves_distinct_completed_turns() {
        let d = tempdir().unwrap();
        let path = d.path().join("pressure.sqlite");
        let summary = SessionSummary {
            session_id: "history-replay".into(),
            last_modified: Utc::now(),
            rollout_path: None,
            project: ProjectIdentity {
                display_name: Some("fixture".into()),
                path: None,
            },
            active: false,
        };
        let caps = Capabilities {
            rollout_jsonl: false,
            app_server: false,
            rate_limits: false,
        };
        let mut snapshot = SessionSnapshot::new(&summary, caps);
        let writer = HistoryWriter::start(path.clone(), 60).unwrap();
        for line in include_str!("../../../fixtures/history/sanitized-replay.jsonl").lines() {
            let event = normalize_record(&serde_json::from_str::<Value>(line).unwrap()).unwrap();
            reduce_event_with_pricing(
                &mut snapshot,
                &event,
                &ContextConfig::default(),
                &TimingConfig::default(),
                &PricingConfig::default(),
            );
            if event.kind == codexscope_core::CodexEventKind::TurnCompleted {
                writer.send_completed_turn(
                    &snapshot,
                    snapshot.timing.latest_completed_turn.as_ref().unwrap(),
                );
            }
        }
        for _ in 0..1000 {
            writer.send(&snapshot);
        }
        let stats = writer.stats();
        assert!(stats.queue_high_water <= 256);
        writer.shutdown();
        let db = HistoryDatabase::open(path).unwrap();
        assert_eq!(db.stats().unwrap().completed_turns, 3);
    }

    #[test]
    fn account_rate_limit_replay_is_coalesced_without_session_duplication() {
        let d = tempdir().unwrap();
        let mut db = HistoryDatabase::open(d.path().join("rate.sqlite")).unwrap();
        let at = Utc::now();
        let rate = parse_rate_limit_snapshot(
            &serde_json::json!({"rateLimits":{"primary":{"usedPercent":25,"windowDurationMins":300,"resetsAt":1784200000},"secondary":{"usedPercent":10,"windowDurationMins":60,"resetsAt":1784190000}},"planType":"plus"}),
            at,
        );
        db.upsert_rate_limits(&rate).unwrap();
        db.upsert_rate_limits(&rate).unwrap();
        assert_eq!(db.stats().unwrap().rate_limit_snapshots, 1);
        assert_eq!(db.stats().unwrap().sessions, 0);
    }

    #[test]
    fn invalid_token_relationship_and_future_schema_fail_closed() {
        let d = tempdir().unwrap();
        let path = d.path().join("invalid.sqlite");
        let mut db = HistoryDatabase::open(&path).unwrap();
        let summary = SessionSummary {
            session_id: "invalid".into(),
            last_modified: Utc::now(),
            rollout_path: None,
            project: ProjectIdentity {
                display_name: Some("fixture".into()),
                path: None,
            },
            active: false,
        };
        let mut snapshot = SessionSnapshot::new(
            &summary,
            Capabilities {
                rollout_jsonl: false,
                app_server: false,
                rate_limits: false,
            },
        );
        snapshot.tokens.input.value = Some(1);
        snapshot.tokens.cached_input.value = Some(2);
        assert!(db.upsert_snapshot(&snapshot).is_err());
        assert_eq!(db.stats().unwrap().sessions, 0);
        let future = d.path().join("future.sqlite");
        let c = rusqlite::Connection::open(&future).unwrap();
        c.execute_batch("CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL); INSERT INTO schema_migrations VALUES(99, datetime('now')); ").unwrap();
        drop(c);
        assert!(matches!(
            HistoryDatabase::open(&future),
            Err(StorageError::UnsupportedSchema(99))
        ));
    }

    #[test]
    fn locked_database_has_bounded_failure_and_no_successful_write() {
        let d = tempdir().unwrap();
        let path = d.path().join("locked.sqlite");
        let writer = HistoryWriter::start(path.clone(), 1).unwrap();
        let locker = rusqlite::Connection::open(&path).unwrap();
        locker.busy_timeout(StdDuration::from_millis(100)).unwrap();
        let open_deadline = std::time::Instant::now() + StdDuration::from_secs(10);
        while std::time::Instant::now() < open_deadline && writer.stats().database_opens == 0 {
            std::thread::yield_now();
        }
        assert_eq!(writer.stats().database_opens, 1);
        locker.execute_batch("BEGIN IMMEDIATE").unwrap();
        let summary = SessionSummary {
            session_id: "locked".into(),
            last_modified: Utc::now(),
            rollout_path: None,
            project: ProjectIdentity {
                display_name: Some("fixture".into()),
                path: None,
            },
            active: false,
        };
        let snapshot = SessionSnapshot::new(
            &summary,
            Capabilities {
                rollout_jsonl: false,
                app_server: false,
                rate_limits: false,
            },
        );
        writer.send(&snapshot);
        let deadline = std::time::Instant::now() + StdDuration::from_secs(10);
        while std::time::Instant::now() < deadline && writer.stats().failed_transactions == 0 {
            std::thread::yield_now();
        }
        let stats = writer.stats();
        assert_eq!(stats.failed_transactions, 1);
        assert_eq!(stats.lock_timeouts, 1);
        assert_eq!(stats.successful_transactions, 0);
        locker.execute_batch("ROLLBACK").unwrap();
        writer.shutdown();
    }

    #[test]
    fn injected_shutdown_flush_failure_is_reported_once() {
        let d = tempdir().unwrap();
        let fault = OnceFault::new(StorageOperation::ShutdownFlush);
        let writer = HistoryWriter::start_with_config_and_fault(
            d.path().join("shutdown.sqlite"),
            1,
            false,
            PruneConfig::default(),
            fault,
        )
        .unwrap();
        let stats = writer.shutdown_with_stats();
        assert_eq!(stats.shutdown_flushes, 1);
        assert_eq!(stats.shutdown_flush_failures, 1);
        assert_eq!(stats.failed_transactions, 0);
    }

    #[test]
    fn export_failure_is_atomic_and_sanitized() {
        let d = tempdir().unwrap();
        let db = HistoryDatabase::open(d.path().join("export.sqlite")).unwrap();
        let output = d.path().join("missing").join("export.json");
        let fault = OnceFault::new(StorageOperation::ExportWrite);
        let error = db.export_to_path(&output, fault.as_ref()).unwrap_err();
        assert!(!output.exists());
        assert!(!output.with_extension("json.tmp").exists());
        assert!(!error.to_string().contains("missing"));
    }

    #[test]
    fn automatic_prune_failure_preserves_session_and_timestamp() {
        let d = tempdir().unwrap();
        let fault = OnceFault::new(StorageOperation::Prune);
        let mut db =
            HistoryDatabase::open_with_fault_injector(d.path().join("prune.sqlite"), fault)
                .unwrap();
        let summary = SessionSummary {
            session_id: "prune-failure".into(),
            last_modified: Utc::now(),
            rollout_path: None,
            project: ProjectIdentity {
                display_name: Some("fixture".into()),
                path: None,
            },
            active: false,
        };
        let mut snapshot = SessionSnapshot::new(
            &summary,
            Capabilities {
                rollout_jsonl: false,
                app_server: false,
                rate_limits: false,
            },
        );
        snapshot.status = SessionStatus::Completed;
        db.upsert_snapshot(&snapshot).unwrap();
        assert!(
            db.automatic_prune(Utc::now(), &PruneConfig::default())
                .is_err()
        );
        assert!(db.show("prune-failure").unwrap().is_some());
        assert!(
            db.conn
                .query_row::<Option<String>, _, _>(
                    "SELECT value FROM storage_metadata WHERE key='last_automatic_prune'",
                    [],
                    |r| r.get(0)
                )
                .optional()
                .unwrap()
                .is_none()
        );
        assert!(
            db.automatic_prune(Utc::now(), &PruneConfig::default())
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn startup_automatic_prune_failure_is_counted_once_and_retries() {
        let d = tempdir().unwrap();
        let path = d.path().join("startup-prune.sqlite");
        let fault = OnceFault::new(StorageOperation::Prune);
        let writer = HistoryWriter::start_with_config_and_fault(
            path.clone(),
            1,
            true,
            PruneConfig::default(),
            fault,
        )
        .unwrap();
        let stats = writer.shutdown_with_stats();
        assert_eq!(stats.automatic_prune_failures, 1);
        assert_eq!(stats.automatic_prune_attempts, 1);
        let mut db = HistoryDatabase::open(&path).unwrap();
        assert!(
            db.conn
                .query_row::<Option<String>, _, _>(
                    "SELECT value FROM storage_metadata WHERE key='last_automatic_prune'",
                    [],
                    |r| r.get(0)
                )
                .optional()
                .unwrap()
                .is_none()
        );
        assert!(
            db.automatic_prune(Utc::now(), &PruneConfig::default())
                .unwrap()
                .is_some()
        );
    }
}
