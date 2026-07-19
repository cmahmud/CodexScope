use std::io::{self, Read, Write};
use std::process;

fn session(id: &str) -> String {
    format!(
        r#"{{"record_type":"session_snapshot","session":null,"capture":{{"attached":true,"post_attachment_events":1,"normalized_events_after_attachment":1,"last_post_attachment_event_at":null,"disconnected_at":null,"attachment_error":null}},"account":null,"session_id":"{id}"}}"#
    )
}

fn main() {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "normal".into());
    match mode.as_str() {
        "partial" => {
            let line = session("partial");
            let split = line.len() / 2;
            print!("{}", &line[..split]);
            io::stdout().flush().unwrap();
            println!("{}", &line[split..]);
        }
        "malformed" => println!("not-json\n{}", session("after-error")),
        "multi" => println!("{}\n{}", session("one"), session("two")),
        "limit" => println!(
            r#"{{"record_type":"account_rate_limits","session":null,"capture":null,"account":null}}"#
        ),
        "stderr" => {
            eprintln!("bridge diagnostic\r\n{}", "x".repeat(8192));
            println!("{}", session("stderr"));
        }
        "nonzero" => process::exit(17),
        "eof" => (),
        "alive" => {
            let mut input = [0_u8; 1];
            let _ = io::stdin().read(&mut input);
        }
        _ => println!("{}", session("normal")),
    }
}
