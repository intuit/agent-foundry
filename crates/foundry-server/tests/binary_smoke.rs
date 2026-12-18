//! Hermetic smoke tests for the `foundry` server binary.
//!
//! Each test spawns the real binary on an ephemeral port with a unique
//! temp sqlite DB, polls `/health` with a deadline, and kills the child
//! on drop (including on panic).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn ephemeral_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral")
        .local_addr()
        .expect("local addr")
        .port()
}

fn temp_db(name: &str) -> PathBuf {
    let uniq = format!(
        "foundry-server-test-{}-{}-{}",
        name,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    );
    std::env::temp_dir().join(uniq).with_extension("db")
}

fn base_command(port: u16, db: &PathBuf) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_foundry"));
    cmd.arg("--port")
        .arg(port.to_string())
        .env("FOUNDRY_SNAPSHOT_BACKEND", "sqlite")
        .env("FOUNDRY_DB_PATH", db)
        .env("FOUNDRY_AUTH_MODE", "disabled")
        .env("FOUNDRY_BIND_ADDR", "127.0.0.1")
        .env_remove("FOUNDRY_DISTRIBUTED")
        .env_remove("FOUNDRY_BINDINGS")
        .env_remove("FOUNDRY_POSTGRES_DSN")
        .env_remove("FOUNDRY_WORKSPACE_API")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    cmd
}

/// Minimal HTTP/1.0 GET; returns (status, body).
fn http_get(port: u16, path: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    writeln!(stream, "GET {path} HTTP/1.0\r\nHost: 127.0.0.1\r\n\r").ok()?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw).ok()?;
    let status: u16 = raw.split_whitespace().nth(1)?.parse().unwrap_or_default();
    let body = raw.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
    Some((status, body))
}

fn wait_health(port: u16, child: &mut Child) -> (u16, String) {
    wait_health_path(port, child, "/health")
}

fn wait_health_path(port: u16, child: &mut Child, path: &str) -> (u16, String) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            panic!("server exited early with {status}");
        }
        if let Some(resp) = http_get(port, path)
            && resp.0 == 200
        {
            return resp;
        }
        assert!(
            Instant::now() < deadline,
            "server did not become healthy within 30s"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn spawn_server(extra_env: &[(&str, &str)], args: &[&str]) -> (ChildGuard, u16, PathBuf) {
    let port = ephemeral_port();
    let db = temp_db("main");
    let mut cmd = base_command(port, &db);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    cmd.args(args);
    let child = cmd.spawn().expect("spawn foundry");
    (ChildGuard(child), port, db)
}

#[test]
fn server_health_livez_and_404_then_sigterm_shutdown() {
    let (mut guard, port, db) = spawn_server(&[], &[]);
    let (status, body) = wait_health(port, &mut guard.0);
    assert_eq!(status, 200);
    assert!(body.contains("\"ok\""), "health body: {body}");

    let (status, body) = http_get(port, "/livez").expect("livez");
    assert_eq!(status, 200);
    assert_eq!(body.trim(), "ok");

    let (status, _) = http_get(port, "/definitely-not-a-route").expect("404 route");
    assert_eq!(status, 404);

    assert!(db.exists(), "sqlite db created at {db:?}");

    // Graceful SIGTERM exercises wait_for_shutdown_signal + drain.
    let pid = guard.0.id();
    let killed = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    if killed {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if guard.0.try_wait().expect("try_wait").is_some() {
                break;
            }
            assert!(Instant::now() < deadline, "server ignored SIGTERM");
            std::thread::sleep(Duration::from_millis(50));
        }
    } else {
        let _ = guard.0.kill();
        let _ = guard.0.wait();
    }
    let _ = std::fs::remove_file(&db);
}

#[test]
fn server_scheduler_role_serves_probe_routes() {
    let (mut guard, port, db) = spawn_server(&[], &["--role", "scheduler"]);
    let (status, _) = wait_health_path(port, &mut guard.0, "/healthz");
    assert_eq!(status, 200);
    let (status, _) = http_get(port, "/readyz").expect("readyz");
    assert_eq!(status, 200);
    let _ = std::fs::remove_file(&db);
}

#[test]
fn server_valid_bindings_env_starts() {
    let (mut guard, port, db) =
        spawn_server(&[("FOUNDRY_BINDINGS", "api=http://127.0.0.1:9")], &[]);
    let (status, _) = wait_health(port, &mut guard.0);
    assert_eq!(status, 200);
    let _ = std::fs::remove_file(&db);
}

/// Run the binary expecting a fast, non-zero exit; returns its stderr.
fn expect_fast_failure(env: &[(&str, &str)], args: &[&str]) -> String {
    let port = ephemeral_port();
    let db = temp_db("fail");
    let err_path = db.with_extension("stderr.log");
    let err_file = std::fs::File::create(&err_path).expect("stderr file");
    let mut cmd = base_command(port, &db);
    cmd.stderr(err_file);
    for (k, v) in env {
        if *v == "\0REMOVE" {
            cmd.env_remove(k);
        } else {
            cmd.env(k, v);
        }
    }
    cmd.args(args);
    let mut guard = ChildGuard(cmd.spawn().expect("spawn foundry"));
    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(st) = guard.0.try_wait().expect("try_wait") {
            break st;
        }
        assert!(Instant::now() < deadline, "process did not exit promptly");
        std::thread::sleep(Duration::from_millis(50));
    };
    let err = std::fs::read_to_string(&err_path).unwrap_or_default();
    let _ = std::fs::remove_file(&db);
    let _ = std::fs::remove_file(&err_path);
    assert!(
        !status.success(),
        "expected failure, args={args:?} env={env:?}"
    );
    err
}

#[test]
fn server_rejects_unknown_role() {
    let err = expect_fast_failure(&[], &["--role", "bogus"]);
    assert!(
        err.contains("bogus") || err.contains("unknown role"),
        "{err}"
    );
}

#[test]
fn server_rejects_distributed_memory_backend() {
    let err = expect_fast_failure(
        &[("FOUNDRY_SNAPSHOT_BACKEND", "memory")],
        &["--role", "api"],
    );
    assert!(err.contains("shared snapshot backend"), "{err}");
}

#[test]
fn server_rejects_unsupported_backend() {
    let err = expect_fast_failure(&[("FOUNDRY_SNAPSHOT_BACKEND", "cassandra")], &[]);
    assert!(
        err.contains("unsupported FOUNDRY_SNAPSHOT_BACKEND"),
        "{err}"
    );
}

#[test]
fn server_rejects_postgres_without_dsn() {
    let err = expect_fast_failure(
        &[
            ("FOUNDRY_SNAPSHOT_BACKEND", "postgres"),
            ("FOUNDRY_POSTGRES_DSN", "\0REMOVE"),
        ],
        &[],
    );
    assert!(err.contains("FOUNDRY_POSTGRES_DSN"), "{err}");
}

#[test]
fn server_rejects_invalid_bindings() {
    let err = expect_fast_failure(&[("FOUNDRY_BINDINGS", "noequals")], &[]);
    assert!(err.contains("FOUNDRY_BINDINGS"), "{err}");
}

#[test]
fn server_rejects_invalid_bind_addr() {
    let err = expect_fast_failure(&[("FOUNDRY_BIND_ADDR", "not-an-ip")], &[]);
    assert!(err.contains("FOUNDRY_BIND_ADDR"), "{err}");
}
