use serde_json::{Value, json};
use std::io::{self, BufRead, Write};

fn scenario() -> String {
    let mut arguments = std::env::args().skip(1);
    while let Some(argument) = arguments.next() {
        if let Some(value) = argument.strip_prefix("--scenario=") {
            return value.to_owned();
        }
        if argument == "--scenario" {
            if let Some(value) = arguments.next() {
                return value;
            }
        }
    }
    std::env::var("CODEXSCOPE_TEST_SCENARIO").unwrap_or_else(|_| "happy-path".into())
}

fn main() {
    let scenario = scenario();
    let refresh_recovery = std::env::var_os("CODEXSCOPE_TEST_REFRESH_MARKER")
        .map(|path| std::path::PathBuf::from(path).exists())
        .unwrap_or(false);
    emit_stderr_scenario(&scenario);
    let stdin = io::stdin();
    let mut stdout = io::stdout();
    let mut initialized = false;
    let mut account_read = false;
    let mut rate_limit_reads = 0_u32;
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        if scenario == "malformed-json" {
            println!("{{malformed");
            break;
        }
        let Ok(request) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let method = request
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let id = request.get("id").cloned();
        match method {
            "initialize" => {
                if scenario == "delayed-initialize" || scenario == "cancel-initialize" {
                    std::thread::sleep(std::time::Duration::from_secs(30));
                }
                if scenario == "cancel-initialize-clean" {
                    std::thread::sleep(std::time::Duration::from_millis(50));
                    break;
                }
                if scenario == "initialization-error" {
                    respond(
                        &mut stdout,
                        json!({"jsonrpc":"2.0","id":id,"error":{"code":-32000,"message":"test initialization failure"}}),
                    );
                    break;
                }
                if scenario == "malformed-initialize" {
                    writeln!(stdout, "{{malformed").ok();
                    break;
                }
                respond(
                    &mut stdout,
                    json!({"jsonrpc":"2.0","id":id,"result":{"userAgent":"codexscope-test","codexHome":"","platformFamily":"windows","platformOs":"windows"}}),
                );
            }
            "initialized" => initialized = true,
            "account/read" if initialized => {
                account_read = true;
                let account = match scenario.as_str() {
                    "api-key" => json!({"type":"apiKey"}),
                    "signed-out" => Value::Null,
                    "unsupported-account" => json!({"type":"future"}),
                    "malformed-account" => json!({}),
                    _ => json!({"type":"chatgpt","planType":"plus"}),
                };
                respond(
                    &mut stdout,
                    json!({"jsonrpc":"2.0","id":id,"result":{"account":account,"requiresOpenaiAuth":true}}),
                );
                if scenario == "exit-after-account" {
                    break;
                }
            }
            "account/rateLimits/read" if account_read => {
                rate_limit_reads = rate_limit_reads.saturating_add(1);
                if scenario == "refresh-failure" && !refresh_recovery && rate_limit_reads == 2 {
                    if let Some(path) = std::env::var_os("CODEXSCOPE_TEST_REFRESH_MARKER") {
                        let _ = std::fs::write(path, b"refresh-failed");
                    }
                    respond(
                        &mut stdout,
                        json!({"jsonrpc":"2.0","id":id,"error":{"code":-32001,"message":"scripted refresh failure"}}),
                    );
                    continue;
                }
                if scenario == "rate-read-error" {
                    respond(
                        &mut stdout,
                        json!({"jsonrpc":"2.0","id":id,"error":{"code":-32001,"message":"test rate read failure"}}),
                    );
                    continue;
                }
                if scenario == "oversized" {
                    let payload = "x".repeat(256 * 1024 + 1);
                    respond(
                        &mut stdout,
                        json!({"jsonrpc":"2.0","id":id,"result":{"padding":payload}}),
                    );
                    continue;
                }
                respond(
                    &mut stdout,
                    json!({"jsonrpc":"2.0","id":id,"result":{"rateLimits":{"primary":{"usedPercent":22,"windowDurationMins":10080,"resetsAt":4102444800u64}},"rateLimitResetCredits":{"availableCount":2}}}),
                );
                if scenario == "exit-after-rate" {
                    break;
                }
                if scenario == "duplicate-updates" && rate_limit_reads == 1 {
                    let update = json!({"jsonrpc":"2.0","method":"account/rateLimits/updated","params":{"rateLimits":{"primary":{"usedPercent":23,"windowDurationMins":10080,"resetsAt":4102444800u64}}}});
                    respond(&mut stdout, update.clone());
                    respond(&mut stdout, update);
                    respond(
                        &mut stdout,
                        json!({"jsonrpc":"2.0","method":"account/rateLimits/updated","params":{"rateLimits":{"primary":{"usedPercent":24}}}}),
                    );
                }
            }
            "account/usage/read" if account_read => {
                if scenario == "usage-read-error" {
                    respond(
                        &mut stdout,
                        json!({"jsonrpc":"2.0","id":id,"error":{"code":-32001,"message":"test usage read failure"}}),
                    );
                    continue;
                }
                respond(
                    &mut stdout,
                    json!({"jsonrpc":"2.0","id":id,"result":{"summary":{"lifetimeTokens":806304400,"peakDailyTokens":71760229,"currentStreakDays":6,"longestStreakDays":14,"longestRunningTurnSec":1410},"dailyUsageBuckets":[{"startDate":"2026-07-16","tokens":1200},{"startDate":"2026-07-17","tokens":3400}]}}),
                );
            }
            _ => {}
        }
        if scenario == "ignore-eof" {
            continue;
        }
    }
    if scenario == "ignore-eof" {
        std::thread::sleep(std::time::Duration::from_secs(30));
    }
}

fn emit_stderr_scenario(scenario: &str) {
    let mut stderr = io::stderr();
    match scenario {
        "stderr-basic" => {
            writeln!(stderr, "ordinary stderr line").ok();
        }
        "stderr-crlf" => {
            stderr.write_all(b"first\r\nsecond\r\npartial").ok();
        }
        "stderr-invalid-utf8" => {
            stderr.write_all(b"bad\xffline\n").ok();
        }
        "stderr-long" => {
            stderr
                .write_all(format!("{}\n", "x".repeat(4096)).as_bytes())
                .ok();
        }
        "stderr-many" => {
            for index in 0..100 {
                writeln!(stderr, "line-{index}").ok();
            }
        }
        "stderr-secrets" => {
            writeln!(
                stderr,
                "Bearer secret-token email user@example.com access_token=secret"
            )
            .ok();
        }
        _ => {}
    }
    stderr.flush().ok();
}

fn respond(stdout: &mut io::Stdout, value: Value) {
    writeln!(stdout, "{}", value).expect("test server stdout");
    stdout.flush().expect("test server flush");
}
