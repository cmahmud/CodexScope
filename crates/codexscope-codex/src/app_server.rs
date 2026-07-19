use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::{ffi::OsString, path::PathBuf, time::Duration};

pub const INITIALIZE: &str = "initialize";
pub const INITIALIZED: &str = "initialized";
pub const ACCOUNT_READ: &str = "account/read";
pub const RATE_LIMITS_READ: &str = "account/rateLimits/read";
pub const ACCOUNT_USAGE_READ: &str = "account/usage/read";
pub const RATE_LIMITS_UPDATED: &str = "account/rateLimits/updated";
pub const MAX_PROTOCOL_MESSAGE_SIZE: usize = 256 * 1024;
pub const MAX_STDERR_LINE_SIZE: usize = 2048;
pub const MAX_STDERR_RETAINED_BYTES: usize = 16 * 1024;
pub const MAX_STDERR_RETAINED_LINES: usize = 32;

#[derive(Debug, Clone)]
pub struct AppServerLaunchConfig {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    pub environment: Vec<(OsString, OsString)>,
    pub initialization_timeout: Duration,
    pub shutdown_timeout: Duration,
    pub reconnect_initial_delay: Option<Duration>,
    pub reconnect_max_delay: Option<Duration>,
    pub refresh_interval: Option<Duration>,
    pub stale_after: Option<Duration>,
    pub expired_after: Option<Duration>,
}

impl AppServerLaunchConfig {
    pub fn stdio(executable: PathBuf) -> Self {
        Self {
            executable,
            args: vec!["app-server".into(), "--stdio".into()],
            environment: Vec::new(),
            initialization_timeout: Duration::from_secs(10),
            shutdown_timeout: Duration::from_secs(2),
            reconnect_initial_delay: None,
            reconnect_max_delay: None,
            refresh_interval: None,
            stale_after: None,
            expired_after: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ProtocolMessage {
    pub id: Option<i64>,
    pub method: Option<String>,
    pub result: Option<Value>,
    pub error: Option<ProtocolError>,
    pub params: Option<Value>,
}

#[derive(Debug, Clone)]
pub struct ProtocolError {
    pub code: Option<i64>,
    pub message: String,
}

pub fn initialize_request() -> Value {
    json!({"jsonrpc":"2.0","id":1,"method":INITIALIZE,"params":{"clientInfo":{"name":"codexscope","version":env!("CARGO_PKG_VERSION")},"capabilities":{"experimentalApi":false}}})
}
pub fn initialized_notification() -> Value {
    json!({"jsonrpc":"2.0","method":INITIALIZED,"params":{}})
}
pub fn account_read_request() -> Value {
    json!({"jsonrpc":"2.0","id":2,"method":ACCOUNT_READ,"params":{"refreshToken":false}})
}
pub fn rate_limits_read_request() -> Value {
    json!({"jsonrpc":"2.0","id":3,"method":RATE_LIMITS_READ,"params":null})
}

pub fn account_usage_read_request() -> Value {
    json!({"jsonrpc":"2.0","id":4,"method":ACCOUNT_USAGE_READ,"params":null})
}

#[derive(Debug, Clone, Deserialize)]
pub struct AccountTokenUsageResponse {
    pub summary: Option<AccountTokenUsageSummary>,
    #[serde(rename = "dailyUsageBuckets")]
    pub daily_usage_buckets: Option<Vec<AccountTokenUsageDailyBucket>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountTokenUsageSummary {
    pub lifetime_tokens: Option<Value>,
    pub peak_daily_tokens: Option<Value>,
    pub current_streak_days: Option<Value>,
    pub longest_streak_days: Option<Value>,
    pub longest_running_turn_sec: Option<Value>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountTokenUsageDailyBucket {
    pub start_date: Option<Value>,
    pub tokens: Option<Value>,
}

pub fn parse_account_usage_response(
    response: Value,
    fetched_at: chrono::DateTime<chrono::Utc>,
) -> codexscope_core::AccountUsageSnapshot {
    let Ok(response) = serde_json::from_value::<AccountTokenUsageResponse>(response) else {
        return codexscope_core::AccountUsageSnapshot::unavailable(
            fetched_at,
            "malformed account usage response",
        );
    };
    let summary = response.summary.unwrap_or(AccountTokenUsageSummary {
        lifetime_tokens: None,
        peak_daily_tokens: None,
        current_streak_days: None,
        longest_streak_days: None,
        longest_running_turn_sec: None,
    });
    let number = |value: Option<Value>| {
        value
            .and_then(|value| value.as_i64())
            .and_then(|value| (value >= 0).then_some(value as u64))
    };
    let daily_usage_buckets = response.daily_usage_buckets.map(|buckets| {
        buckets
            .into_iter()
            .filter_map(|bucket| {
                let start_date = bucket.start_date?.as_str()?.to_owned();
                chrono::NaiveDate::parse_from_str(&start_date, "%Y-%m-%d").ok()?;
                Some(codexscope_core::AccountUsageDailyBucket {
                    start_date,
                    tokens: number(bucket.tokens)?,
                })
            })
            .collect()
    });
    codexscope_core::AccountUsageSnapshot::reported(
        number(summary.lifetime_tokens),
        number(summary.peak_daily_tokens),
        number(summary.current_streak_days),
        number(summary.longest_streak_days),
        number(summary.longest_running_turn_sec),
        daily_usage_buckets,
        fetched_at,
    )
}

pub fn parse_message(line: &str) -> Result<ProtocolMessage, serde_json::Error> {
    let value: Value = serde_json::from_str(line)?;
    Ok(ProtocolMessage {
        id: value.get("id").and_then(|value| value.as_i64()),
        method: value
            .get("method")
            .and_then(|value| value.as_str())
            .map(str::to_owned),
        result: value.get("result").cloned(),
        error: value.get("error").map(|error| ProtocolError {
            code: error.get("code").and_then(|value| value.as_i64()),
            message: error
                .get("message")
                .and_then(|value| value.as_str())
                .unwrap_or("JSON-RPC error")
                .to_owned(),
        }),
        params: value.get("params").cloned(),
    })
}

pub fn is_read_only_method(method: &str) -> bool {
    matches!(
        method,
        INITIALIZE
            | INITIALIZED
            | ACCOUNT_READ
            | RATE_LIMITS_READ
            | ACCOUNT_USAGE_READ
            | RATE_LIMITS_UPDATED
    )
}

pub fn protocol_message_is_within_limit(message: &str) -> bool {
    message.len() <= MAX_PROTOCOL_MESSAGE_SIZE
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct StderrStats {
    pub observed: u64,
    pub retained: u64,
    pub redacted: u64,
    pub truncated: u64,
    pub dropped: u64,
}

#[derive(Debug, Default)]
pub struct StderrCollector {
    partial: Vec<u8>,
    retained: VecDeque<String>,
    retained_bytes: usize,
    pub stats: StderrStats,
}

impl StderrCollector {
    pub fn feed(&mut self, bytes: &[u8]) {
        self.partial.extend_from_slice(bytes);
        while let Some(index) = self.partial.iter().position(|byte| *byte == b'\n') {
            let line = self.partial.drain(..=index).collect::<Vec<_>>();
            self.accept_line(&line[..line.len().saturating_sub(1)]);
        }
        if self.partial.len() > MAX_STDERR_LINE_SIZE {
            let line = std::mem::take(&mut self.partial);
            self.accept_line(&line);
        }
    }

    pub fn finish(&mut self) {
        if !self.partial.is_empty() {
            let line = std::mem::take(&mut self.partial);
            self.accept_line(&line);
        }
    }

    fn accept_line(&mut self, bytes: &[u8]) {
        self.stats.observed = self.stats.observed.saturating_add(1);
        let mut text = String::from_utf8_lossy(bytes)
            .trim_end_matches('\r')
            .to_owned();
        if text.len() > MAX_STDERR_LINE_SIZE {
            text.truncate(MAX_STDERR_LINE_SIZE);
            self.stats.truncated = self.stats.truncated.saturating_add(1);
        }
        let sanitized = sanitize_stderr_line(&text);
        if sanitized != text {
            self.stats.redacted = self.stats.redacted.saturating_add(1);
        }
        let size = sanitized.len();
        while self.retained.len() >= MAX_STDERR_RETAINED_LINES
            || self.retained_bytes.saturating_add(size) > MAX_STDERR_RETAINED_BYTES
        {
            if let Some(old) = self.retained.pop_front() {
                self.retained_bytes = self.retained_bytes.saturating_sub(old.len());
            } else {
                self.stats.dropped = self.stats.dropped.saturating_add(1);
                return;
            }
        }
        self.retained_bytes = self.retained_bytes.saturating_add(size);
        self.retained.push_back(sanitized);
        self.stats.retained = self.stats.retained.saturating_add(1);
    }
}

pub fn sanitize_stderr_line(line: &str) -> String {
    let mut output = line.to_owned();
    for key in [
        "authorization",
        "access_token",
        "refresh_token",
        "id_token",
        "secret",
        "password",
        "cookie",
    ] {
        let lower = output.to_ascii_lowercase();
        if let Some(start) = lower.find(key) {
            if let Some(separator) = output[start..].find([':', '=']) {
                let value_start = start + separator + 1;
                let value_end = output[value_start..]
                    .find([',', ' ', '}', '"'])
                    .map(|index| value_start + index)
                    .unwrap_or(output.len());
                output.replace_range(value_start..value_end, "[REDACTED]");
            }
        }
    }
    if let Some(start) = output.find("Bearer ") {
        let value_start = start + "Bearer ".len();
        let value_end = output[value_start..]
            .find(char::is_whitespace)
            .map(|index| value_start + index)
            .unwrap_or(output.len());
        output.replace_range(value_start..value_end, "[REDACTED]");
    }
    output
        .split_whitespace()
        .map(|word| {
            if word.contains('@') {
                "[REDACTED_EMAIL]"
            } else {
                word
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn protocol_builders_are_read_only() {
        assert_eq!(account_read_request()["params"]["refreshToken"], false);
        assert!(is_read_only_method(RATE_LIMITS_READ));
        assert!(is_read_only_method(ACCOUNT_USAGE_READ));
        assert!(!is_read_only_method("account/rateLimitResetCredit/consume"));
    }

    #[test]
    fn account_usage_parser_tolerates_optional_and_malformed_fields() {
        let snapshot = parse_account_usage_response(
            json!({
                "summary": {"lifetimeTokens": 42, "peakDailyTokens": "bad", "currentStreakDays": 3},
                "dailyUsageBuckets": [
                    {"startDate": "2026-07-17", "tokens": 10},
                    {"startDate": "not-a-date", "tokens": 99},
                    {"startDate": "2026-07-18", "tokens": -1}
                ]
            }),
            chrono::Utc::now(),
        );
        assert_eq!(snapshot.lifetime_tokens, Some(42));
        assert_eq!(snapshot.peak_daily_tokens, None);
        assert_eq!(snapshot.current_streak_days, Some(3));
        assert_eq!(snapshot.daily_usage_buckets.unwrap().len(), 1);
    }
    #[test]
    fn sparse_notification_parses_without_retaining_unknown_content() {
        let parsed = parse_message(r#"{"jsonrpc":"2.0","method":"account/rateLimits/updated","params":{"rateLimits":{"primary":{"usedPercent":42}}}}"#).unwrap();
        assert_eq!(parsed.method.as_deref(), Some(RATE_LIMITS_UPDATED));
        assert!(parsed.params.unwrap().get("rateLimits").is_some());
    }

    #[test]
    fn protocol_message_limit_is_explicit_and_bounded() {
        assert!(protocol_message_is_within_limit(
            &"x".repeat(MAX_PROTOCOL_MESSAGE_SIZE)
        ));
        assert!(!protocol_message_is_within_limit(
            &"x".repeat(MAX_PROTOCOL_MESSAGE_SIZE + 1)
        ));
    }

    #[test]
    fn stderr_collector_handles_crlf_partial_lines_and_redaction() {
        let mut collector = StderrCollector::default();
        collector.feed(b"email user@example.com\r\nBearer secret-token\npartial");
        collector.finish();
        assert_eq!(collector.stats.observed, 3);
        assert!(collector.stats.redacted >= 2);
        assert!(sanitize_stderr_line("access_token: secret").contains("[REDACTED]"));
    }

    #[test]
    fn stderr_collector_remains_bounded() {
        let mut collector = StderrCollector::default();
        for _ in 0..100 {
            collector.feed(b"ordinary stderr line\n");
        }
        assert!(collector.retained.len() <= MAX_STDERR_RETAINED_LINES);
        assert!(collector.retained_bytes <= MAX_STDERR_RETAINED_BYTES);
    }

    #[test]
    fn launch_configuration_keeps_structured_stdio_defaults() {
        let config = AppServerLaunchConfig::stdio(PathBuf::from("codex"));
        assert_eq!(
            config.args,
            vec![OsString::from("app-server"), OsString::from("--stdio")]
        );
        assert!(config.environment.is_empty());
    }
}
