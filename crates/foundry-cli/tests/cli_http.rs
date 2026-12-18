use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Output};
use std::sync::mpsc;
use std::thread;

fn response(stream: &mut TcpStream, status: &str, body: &str) {
    let bytes = body.as_bytes();
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        bytes.len()
    )
    .unwrap();
    stream.write_all(bytes).unwrap();
}

fn read_request(stream: &mut TcpStream) -> String {
    let mut request = Vec::new();
    let mut buf = [0_u8; 1024];
    loop {
        let n = stream.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        request.extend_from_slice(&buf[..n]);
        if request.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    String::from_utf8_lossy(&request).into_owned()
}

fn serve_once(listener: TcpListener, tx: mpsc::Sender<String>, body: &'static str) {
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let request = read_request(&mut stream);
        tx.send(request).unwrap();
        response(&mut stream, "200 OK", body);
    });
}

fn run_cli(server: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_foundry-cli"))
        .arg("--server")
        .arg(server)
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn cli_parses_and_executes_health_and_list_commands() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let server = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::channel();

    serve_once(listener, tx.clone(), r#"{"ok":true}"#);
    let output = run_cli(&server, &["health"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["ok"],
        true
    );
    assert!(rx.recv().unwrap().starts_with("GET /health "));

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let server = format!("http://{}", listener.local_addr().unwrap());
    serve_once(
        listener,
        tx,
        r#"[{"name":"sample","version":1,"language":"wat","owner":"test","status":"active","created_at":"2025-01-01T00:00:00Z","updated_at":"2025-01-01T00:00:00Z","resource_limits":{"memory_mb":64,"timeout_ms":5000,"allowed_hosts":[],"allowed_paths":{},"config":{},"bindings":[]}}]"#,
    );
    let output = run_cli(&server, &["ingot", "list"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let listed: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(listed[0]["name"], "sample");
    assert!(rx.recv().unwrap().starts_with("GET /ingots "));
}

#[test]
fn cli_validates_arguments_before_http_and_reports_http_errors() {
    let invalid = run_cli("http://127.0.0.1:1", &["preview", "rollback", "demo", "0"]);
    assert!(!invalid.status.success());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("invalid value"));

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let server = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let request = read_request(&mut stream);
        tx.send(request).unwrap();
        response(&mut stream, "404 Not Found", r#"{"error":"not found"}"#);
    });

    let output = run_cli(&server, &["ingot", "get", "absent"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("not found"));
    assert!(rx.recv().unwrap().starts_with("GET /ingots/absent "));
}
