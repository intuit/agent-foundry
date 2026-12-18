//! Hermetic stdio JSON-RPC smoke test for the `foundry-mcp` binary.
//!
//! Sends initialize/tools/list/ping, malformed + unknown requests, and
//! tool-call validation failures (which return before any HTTP call),
//! reading stdout lines via a channel with a deadline. No network is
//! contacted: FOUNDRY_URL points at a discard port and every exercised
//! tool call fails argument validation first.

use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

struct Proc {
    child: Child,
    stdin: Option<ChildStdin>,
    rx: mpsc::Receiver<String>,
}

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn() -> Proc {
    let mut child = Command::new(env!("CARGO_BIN_EXE_foundry-mcp"))
        .env("FOUNDRY_URL", "http://127.0.0.1:9")
        .env("FOUNDRY_TOKEN", "test-token")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn foundry-mcp");
    let stdin = child.stdin.take().expect("stdin");
    let stdout = child.stdout.take().expect("stdout");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let reader = BufReader::new(stdout);
        for line in reader.lines() {
            match line {
                Ok(l) => {
                    if tx.send(l).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    });
    Proc {
        child,
        stdin: Some(stdin),
        rx,
    }
}

impl Proc {
    fn send(&mut self, line: &str) {
        let stdin = self.stdin.as_mut().expect("stdin open");
        writeln!(stdin, "{line}").expect("write stdin");
        stdin.flush().expect("flush stdin");
    }

    fn recv_json(&mut self, deadline: Instant) -> serde_json::Value {
        // Locally re-parse with serde_json via a literal dependency use:
        // foundry-mcp-bin depends on serde_json, available to integration tests.
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "timed out waiting for stdout line");
            match self.rx.recv_timeout(remaining) {
                Ok(line) => {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    return serde_json::from_str(trimmed)
                        .unwrap_or_else(|e| panic!("invalid JSON line {line:?}: {e}"));
                }
                Err(_) => panic!("timed out / stdout closed waiting for response"),
            }
        }
    }

    fn close_and_wait(&mut self) {
        drop(self.stdin.take());
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if self.child.try_wait().expect("try_wait").is_some() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "process did not exit on stdin EOF"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

#[test]
fn stdio_initialize_list_ping_errors_and_validation() {
    let mut proc = spawn();

    proc.send(""); // blank line: skipped
    proc.send(
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}"#,
    );
    proc.send(r#"{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}"#);
    proc.send(r#"{"jsonrpc":"2.0","id":3,"method":"ping","params":{}}"#);
    // notifications/invalid-version have no usable id path yet; send after
    proc.send(r#"{"jsonrpc":"1.0","id":4,"method":"ping","params":{}}"#);
    proc.send(r#"{"jsonrpc":"2.0","id":5,"method":"no/such-method","params":{}}"#);
    proc.send(r#"{"jsonrpc":"2.0","method":"ping","params":{}}"#); // no id -> no response
    proc.send("this is not json");
    proc.send(
        r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"no_such_tool","arguments":{}}}"#,
    );
    // Validation failures (plain tool errors): never reach HTTP.
    proc.send(
        r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"foundry_invoke_ingot","arguments":{}}}"#,
    );
    proc.send(
        r#"{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"foundry_invoke_ingot","arguments":{"name":""}}}"#,
    );
    proc.send(
        r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"foundry_invoke_ingot","arguments":{"name":42}}}"#,
    );
    proc.send(
        r#"{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"preview_publish","arguments":{}}}"#,
    );
    proc.send(
        r#"{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"preview_rollback","arguments":{"app":"a"}}}"#,
    );
    proc.send(
        r#"{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"preview_rollback","arguments":{"app":"a","to_version":0}}}"#,
    );
    proc.send(
        r#"{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"preview_put_source","arguments":{}}}"#,
    );
    proc.send(
        r#"{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"preview_put_app","arguments":{"app":42}}}"#,
    );
    proc.send(
        r#"{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"preview_put_source","arguments":{"source":42}}}"#,
    );

    // Responses may arrive concurrently/out of order; match by id.
    // The parse-error response has id null; collect it first by scanning.
    let mut by_id: std::collections::HashMap<String, serde_json::Value> = Default::default();
    let mut parse_error = None;
    let deadline = Instant::now() + Duration::from_secs(15);
    while by_id.len() < 15 || parse_error.is_none() {
        let resp = proc.recv_json(deadline);
        match resp.get("id") {
            Some(serde_json::Value::Null) | None => parse_error = Some(resp),
            Some(id) => {
                by_id.insert(id.to_string(), resp);
            }
        }
    }
    let get = |id: i64| by_id.get(&id.to_string()).expect("response id");

    let init = get(1);
    assert_eq!(init["result"]["protocolVersion"], "2024-11-05");
    assert_eq!(init["result"]["serverInfo"]["name"], "foundry-mcp");

    let tools = get(2)["result"]["tools"].as_array().expect("tools array");
    let names: Vec<&str> = tools
        .iter()
        .map(|t| t["name"].as_str().expect("tool name"))
        .collect();
    for expected in [
        "foundry_list_ingots",
        "foundry_invoke_ingot",
        "foundry_list_workspaces",
        "foundry_create_workspace",
        "preview_put_app",
        "preview_put_source",
        "preview_errors",
        "preview_publish",
        "preview_publishes",
        "preview_rollback",
    ] {
        assert!(
            names.contains(&expected),
            "missing tool {expected} in {names:?}"
        );
    }

    assert_eq!(get(3)["result"], serde_json::json!({}));
    assert_eq!(get(4)["error"]["code"], -32600);
    assert_eq!(get(5)["error"]["code"], -32601);
    assert!(
        get(5)["error"]["message"]
            .as_str()
            .expect("msg")
            .contains("no/such-method")
    );
    assert_eq!(get(6)["error"]["code"], -32601);

    let perr = parse_error.expect("parse error response");
    assert_eq!(perr["error"]["code"], -32700);

    // Plain tool errors: isError content text is the raw validation message.
    for (id, needle) in [
        (7, "missing required argument \"name\""),
        (8, "must be a non-empty string"),
        (9, "must be a string"),
        (10, "missing required argument \"app\""),
        (11, "to_version must be a positive"),
        (12, "to_version must be a positive"),
        (13, "missing required argument \"source\""),
        (14, "must be a string"),
        (15, "must be a string"),
    ] {
        let r = get(id);
        assert_eq!(r["result"]["isError"], true, "id {id}: {r}");
        let text = r["result"]["content"][0]["text"].as_str().expect("text");
        assert!(
            text.contains(needle),
            "id {id} text {text:?} lacks {needle:?}"
        );
    }

    proc.close_and_wait();
}
