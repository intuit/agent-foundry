//! Rust client for the Agent Foundry HTTP API.
//!
//! Create a [`Client`] with the gateway base URL. Use [`Client::with_bearer_token`]
//! when the server expects a bearer token.

use std::time::Duration;

use base64::Engine as _;
use foundry_core::registry::{CreateIngotRequest, Ingot, ResourceLimits, UpdateIngotRequest};
use foundry_core::{FoundryError, Result};
use foundry_snapshot::{AclRole, Grant, GranteeType, Group, StagingWorkspace};
use foundry_workflow::{Workflow, WorkflowRun};
use reqwest::StatusCode;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Receipt from creating or updating a module. Use `get_ingot` for its metadata.
#[derive(Debug, Serialize, Deserialize)]
pub struct IngotReceipt {
    pub name: String,
    pub version: i32,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub invoke_url: Option<String>,
}

/// A workflow registration returns counts, not the full graph.
#[derive(Debug, Serialize, Deserialize)]
pub struct WorkflowReceipt {
    pub name: String,
    pub version: i32,
    pub status: String,
    pub steps: usize,
    pub nodes: usize,
}

/// The gateway acknowledges a run before step results are available.
#[derive(Debug, Serialize, Deserialize)]
pub struct RunReceipt {
    pub id: String,
    pub workflow: String,
    pub status: String,
    pub started_at: String,
}

#[derive(Clone)]
pub struct Client {
    base_url: String,
    http: reqwest::Client,
    token: Option<String>,
}

impl Client {
    pub fn new(base_url: impl Into<String>) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_string();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .expect("reqwest client");
        Self {
            base_url,
            http,
            token: None,
        }
    }

    pub fn with_bearer_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    fn req(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let mut r = self
            .http
            .request(method, format!("{}{}", self.base_url, path));
        if let Some(tok) = &self.token {
            r = r.bearer_auth(tok);
        }
        r
    }

    fn map_status(status: StatusCode, msg: String) -> FoundryError {
        match status {
            StatusCode::NOT_FOUND => FoundryError::NotFound(msg),
            StatusCode::CONFLICT => FoundryError::Conflict(msg),
            StatusCode::BAD_REQUEST => FoundryError::BadRequest(msg),
            StatusCode::UNAUTHORIZED => FoundryError::Unauthorized(msg),
            StatusCode::FORBIDDEN => FoundryError::Forbidden(msg),
            StatusCode::SERVICE_UNAVAILABLE => FoundryError::Unavailable(msg),
            StatusCode::GATEWAY_TIMEOUT | StatusCode::REQUEST_TIMEOUT => FoundryError::Timeout(msg),
            _ => FoundryError::Internal(format!("HTTP {status}: {msg}")),
        }
    }

    async fn parse<T: DeserializeOwned>(&self, resp: reqwest::Response) -> Result<T> {
        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        if !status.is_success() {
            let msg = String::from_utf8_lossy(&bytes).into_owned();
            return Err(Self::map_status(status, msg));
        }
        serde_json::from_slice(&bytes)
            .map_err(|e| FoundryError::Internal(format!("decode response: {e}")))
    }

    async fn expect_ok(&self, resp: reqwest::Response) -> Result<()> {
        let status = resp.status();
        if status.is_success() {
            return Ok(());
        }
        let msg = resp.text().await.unwrap_or_default();
        Err(Self::map_status(status, msg))
    }

    pub async fn health(&self) -> Result<Value> {
        let resp = self
            .req(reqwest::Method::GET, "/health")
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn whoami(&self) -> Result<Value> {
        let resp = self
            .req(reqwest::Method::GET, "/whoami")
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    // --- Ingots ---

    pub async fn push_ingot(
        &self,
        name: &str,
        wasm: &[u8],
        language: &str,
        limits: Option<ResourceLimits>,
    ) -> Result<IngotReceipt> {
        let body = CreateIngotRequest {
            name: name.to_string(),
            wasm_base64: base64::engine::general_purpose::STANDARD.encode(wasm),
            language: language.to_string(),
            owner: String::new(),
            resource_limits: limits,
        };
        let resp = self
            .req(reqwest::Method::POST, "/ingots")
            .json(&body)
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        if resp.status() == StatusCode::CONFLICT {
            let upd = UpdateIngotRequest {
                wasm_base64: body.wasm_base64,
                resource_limits: body.resource_limits,
            };
            let enc_name = percent_encode_segment(name);
            let resp2 = self
                .req(reqwest::Method::PUT, &format!("/ingots/{enc_name}"))
                .json(&upd)
                .send()
                .await
                .map_err(|e| FoundryError::Internal(e.to_string()))?;
            return self.parse(resp2).await;
        }
        self.parse(resp).await
    }

    pub async fn list_ingots(&self) -> Result<Vec<Ingot>> {
        let resp = self
            .req(reqwest::Method::GET, "/ingots")
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn get_ingot(&self, name: &str) -> Result<Ingot> {
        let enc_name = percent_encode_segment(name);
        let resp = self
            .req(reqwest::Method::GET, &format!("/ingots/{enc_name}"))
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn delete_ingot(&self, name: &str) -> Result<()> {
        let enc_name = percent_encode_segment(name);
        let resp = self
            .req(reqwest::Method::DELETE, &format!("/ingots/{enc_name}"))
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.expect_ok(resp).await
    }

    pub async fn invoke_ingot(&self, name: &str, payload: &[u8]) -> Result<Vec<u8>> {
        let enc_name = percent_encode_segment(name);
        let resp = self
            .req(reqwest::Method::POST, &format!("/ingots/{enc_name}/invoke"))
            .body(payload.to_vec())
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        if !status.is_success() {
            let msg = String::from_utf8_lossy(&bytes).into_owned();
            return Err(Self::map_status(status, msg));
        }
        Ok(bytes.to_vec())
    }

    // --- Workflows ---

    pub async fn create_workflow(&self, wf: &Workflow) -> Result<WorkflowReceipt> {
        let resp = self
            .req(reqwest::Method::POST, "/workflows")
            .json(wf)
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn list_workflows(&self) -> Result<Vec<Workflow>> {
        let resp = self
            .req(reqwest::Method::GET, "/workflows")
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn get_workflow(&self, name: &str) -> Result<Workflow> {
        let enc_name = percent_encode_segment(name);
        let resp = self
            .req(reqwest::Method::GET, &format!("/workflows/{enc_name}"))
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn delete_workflow(&self, name: &str) -> Result<()> {
        let enc_name = percent_encode_segment(name);
        let resp = self
            .req(reqwest::Method::DELETE, &format!("/workflows/{enc_name}"))
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.expect_ok(resp).await
    }

    pub async fn run_workflow(&self, name: &str, input: Value) -> Result<RunReceipt> {
        let enc_name = percent_encode_segment(name);
        let resp = self
            .req(reqwest::Method::POST, &format!("/workflows/{enc_name}/run"))
            .json(&input)
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn get_run(&self, workflow: &str, run_id: &str) -> Result<WorkflowRun> {
        let enc_wf = percent_encode_segment(workflow);
        let enc_run = percent_encode_segment(run_id);
        let resp = self
            .req(
                reqwest::Method::GET,
                &format!("/workflows/{enc_wf}/runs/{enc_run}"),
            )
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn list_runs(&self, workflow: &str) -> Result<Vec<WorkflowRun>> {
        let enc_wf = percent_encode_segment(workflow);
        let resp = self
            .req(reqwest::Method::GET, &format!("/workflows/{enc_wf}/runs"))
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn wait_for_run(
        &self,
        workflow: &str,
        run_id: &str,
        poll_interval: Duration,
        timeout: Duration,
    ) -> Result<WorkflowRun> {
        let deadline = tokio::time::Instant::now() + timeout;
        tokio::time::timeout_at(deadline, async {
            loop {
                let run = self.get_run(workflow, run_id).await?;
                if matches!(run.status.as_str(), "completed" | "failed" | "cancelled") {
                    return Ok(run);
                }
                tokio::time::sleep(poll_interval).await;
            }
        })
        .await
        .map_err(|_| {
            FoundryError::Timeout(format!(
                "waiting for run {run_id} timed out after {:?}",
                timeout
            ))
        })?
    }

    // --- Schedules ---

    pub async fn list_schedules(&self) -> Result<Value> {
        let resp = self
            .req(reqwest::Method::GET, "/schedules")
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn create_schedule(&self, body: Value) -> Result<Value> {
        let resp = self
            .req(reqwest::Method::POST, "/schedules")
            .json(&body)
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn delete_schedule(&self, id: &str) -> Result<()> {
        let enc_id = percent_encode_segment(id);
        let resp = self
            .req(reqwest::Method::DELETE, &format!("/schedules/{enc_id}"))
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.expect_ok(resp).await
    }

    // --- Workspaces & Sharing ---

    pub async fn list_workspaces(&self) -> Result<Vec<StagingWorkspace>> {
        let resp = self
            .req(reqwest::Method::GET, "/v1/workspaces")
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn create_workspace(&self, display: &str) -> Result<StagingWorkspace> {
        let resp = self
            .req(reqwest::Method::POST, "/v1/workspaces")
            .json(&json!({ "display": display }))
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn grant(
        &self,
        resource_path: &str,
        grantee_type: GranteeType,
        grantee_id: &str,
        role: AclRole,
    ) -> Result<Value> {
        let resp = self
            .req(reqwest::Method::POST, &format!("{resource_path}/grants"))
            .json(&json!({
                "grantee_type": grantee_type,
                "grantee_id": grantee_id,
                "role": role,
            }))
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn list_grants(&self, resource_path: &str) -> Result<Vec<Grant>> {
        let resp = self
            .req(reqwest::Method::GET, &format!("{resource_path}/grants"))
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn list_groups(&self) -> Result<Vec<Group>> {
        let resp = self
            .req(reqwest::Method::GET, "/groups")
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn host_fns(&self) -> Result<Value> {
        let resp = self
            .req(reqwest::Method::GET, "/host-fns")
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn preview_put_app(&self, app: &str, template: &str) -> Result<Value> {
        validate_safe_segment(app, "app")?;
        let encoded_app = percent_encode_segment(app);
        let resp = self
            .req(reqwest::Method::PUT, &format!("/preview/{encoded_app}"))
            .json(&json!({ "template": template }))
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn preview_put_source(&self, app: &str, path: &str, src: &str) -> Result<Value> {
        validate_safe_segment(app, "app")?;
        let encoded_app = percent_encode_segment(app);
        let trimmed = path.trim_start_matches('/');
        if trimmed.is_empty() {
            return Err(FoundryError::BadRequest(
                "preview source path cannot be empty".into(),
            ));
        }
        let mut encoded_segs = Vec::new();
        for seg in trimmed.split('/') {
            validate_safe_segment(seg, "path")?;
            encoded_segs.push(percent_encode_segment(seg));
        }
        let encoded_path = encoded_segs.join("/");
        let resp = self
            .req(
                reqwest::Method::POST,
                &format!("/preview/{encoded_app}/source/{encoded_path}"),
            )
            .body(src.to_string())
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn preview_errors(&self, app: &str) -> Result<Value> {
        validate_safe_segment(app, "app")?;
        let encoded_app = percent_encode_segment(app);
        let resp = self
            .req(
                reqwest::Method::GET,
                &format!("/preview/{encoded_app}/errors"),
            )
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn preview_publish(&self, app: &str) -> Result<Value> {
        validate_safe_segment(app, "app")?;
        let encoded_app = percent_encode_segment(app);
        let resp = self
            .req(
                reqwest::Method::POST,
                &format!("/preview/{encoded_app}/publish"),
            )
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }
    pub async fn preview_publishes(&self, app: &str) -> Result<Value> {
        validate_safe_segment(app, "app")?;
        let app = percent_encode_segment(app);
        let resp = self
            .req(reqwest::Method::GET, &format!("/preview/{app}/publishes"))
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }

    pub async fn preview_rollback(&self, app: &str, to_version: i32) -> Result<Value> {
        validate_safe_segment(app, "app")?;
        let app = percent_encode_segment(app);
        let resp = self
            .req(reqwest::Method::POST, &format!("/preview/{app}/rollback"))
            .json(&json!({ "to_version": to_version }))
            .send()
            .await
            .map_err(|e| FoundryError::Internal(e.to_string()))?;
        self.parse(resp).await
    }
}

fn validate_safe_segment(seg: &str, field: &str) -> Result<()> {
    if seg.is_empty() || seg == "." || seg == ".." || seg.contains('\\') || seg.contains('\0') {
        return Err(FoundryError::BadRequest(format!(
            "invalid {field} segment {seg:?}"
        )));
    }
    Ok(())
}

/// Percent-encodes a single URL path segment (RFC 3986 unreserved characters
/// pass through; characters such as `#`, `?`, `%`, and spaces are encoded).
fn percent_encode_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for b in segment.as_bytes() {
        let unreserved = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~');
        if unreserved {
            out.push(*b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    /// Serves canned `(status, body)` responses in order and records requests.
    fn stub_server(responses: Vec<(u16, String)>) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let recorded = captured.clone();
        std::thread::spawn(move || {
            for (status, body) in responses {
                let Ok((mut sock, _)) = listener.accept() else {
                    return;
                };
                let mut reader = BufReader::new(sock.try_clone().unwrap());
                let mut head = String::new();
                let mut content_len = 0usize;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        break;
                    }
                    if line == "\r\n" {
                        break;
                    }
                    if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        content_len = v.trim().parse().unwrap_or(0);
                    }
                    head.push_str(&line);
                }
                let mut payload = vec![0u8; content_len];
                let _ = reader.read_exact(&mut payload);
                head.push_str(&String::from_utf8_lossy(&payload));
                recorded.lock().unwrap().push(head);
                let reason = match status {
                    200 => "OK",
                    201 => "Created",
                    204 => "No Content",
                    400 => "Bad Request",
                    401 => "Unauthorized",
                    403 => "Forbidden",
                    404 => "Not Found",
                    409 => "Conflict",
                    408 => "Request Timeout",
                    504 => "Gateway Timeout",
                    503 => "Service Unavailable",
                    _ => "Error",
                };
                let resp = format!(
                    "HTTP/1.1 {status} {reason}\r\ncontent-length: {}\r\ncontent-type: application/json\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes());
            }
        });
        (format!("http://{addr}"), captured)
    }

    fn client(base: &str) -> Client {
        Client::new(base).with_bearer_token("test-token")
    }

    fn run_json(status: &str) -> String {
        json!({
            "id": "run-1", "workflow": "wf", "status": status,
            "input": {}, "started_at": "2026-01-01T00:00:00Z",
            "duration_ms": 1, "steps": []
        })
        .to_string()
    }

    #[test]
    fn segment_encoding_and_validation() {
        assert_eq!(percent_encode_segment("abc-._~123"), "abc-._~123");
        assert_eq!(
            percent_encode_segment("a b/c?d#e%f"),
            "a%20b%2Fc%3Fd%23e%25f"
        );
        assert_eq!(percent_encode_segment(""), "");
        assert!(validate_safe_segment("ok", "app").is_ok());
        for bad in ["", ".", "..", "a\\b", "a\0b"] {
            assert!(validate_safe_segment(bad, "app").is_err(), "{bad:?}");
        }
    }

    #[test]
    fn status_mapping_is_exhaustive() {
        use foundry_core::FoundryError as E;
        let map = |code: u16| Client::map_status(StatusCode::from_u16(code).unwrap(), "m".into());
        assert!(matches!(map(404), E::NotFound(_)));
        assert!(matches!(map(409), E::Conflict(_)));
        assert!(matches!(map(400), E::BadRequest(_)));
        assert!(matches!(map(401), E::Unauthorized(_)));
        assert!(matches!(map(403), E::Forbidden(_)));
        assert!(matches!(map(503), E::Unavailable(_)));
        assert!(matches!(map(504), E::Timeout(_)));
        assert!(matches!(map(408), E::Timeout(_)));
        assert!(matches!(map(500), E::Internal(_)));
        assert!(matches!(map(418), E::Internal(_)));
    }

    #[tokio::test]
    async fn health_whoami_and_error_mapping_over_http() {
        let (base, seen) = stub_server(vec![
            (200, json!({"status": "ok"}).to_string()),
            (200, json!({"subject": "alice"}).to_string()),
            (404, "no such ingot".into()),
            (400, "bad request".into()),
        ]);
        let c = client(&base);
        assert_eq!(c.health().await.unwrap()["status"], "ok");
        assert_eq!(c.whoami().await.unwrap()["subject"], "alice");
        assert!(matches!(
            c.get_ingot("ghost").await,
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            c.list_schedules().await,
            Err(FoundryError::BadRequest(_))
        ));
        let requests = seen.lock().unwrap();
        assert_eq!(requests.len(), 4);
        assert!(requests[0].starts_with("GET /health"));
        assert!(
            requests[0]
                .to_ascii_lowercase()
                .contains("authorization: bearer test-token"),
            "bearer token must be attached: {}",
            requests[0]
        );
        assert!(requests[2].contains("/ingots/ghost"));
    }

    #[tokio::test]
    async fn push_ingot_falls_back_to_update_on_conflict() {
        let receipt = json!({
            "name": "echo", "version": 2, "status": "active",
            "invoke_url": "/ingots/echo/invoke"
        })
        .to_string();
        let (base, seen) = stub_server(vec![(409, "exists".into()), (200, receipt)]);
        let c = client(&base);
        let receipt = c
            .push_ingot("echo", b"wasm-bytes", "rust", None)
            .await
            .unwrap();
        assert_eq!(receipt.version, 2);
        let requests = seen.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].starts_with("POST /ingots"));
        assert!(requests[1].starts_with("PUT /ingots/echo"));
        // Base64 of "wasm-bytes" travels in both bodies.
        assert!(requests[0].contains("d2FzbS1ieXRlcw=="));
        assert!(requests[1].contains("d2FzbS1ieXRlcw=="));
    }

    #[tokio::test]
    async fn invoke_and_delete_ingot_paths() {
        let (base, seen) = stub_server(vec![
            (200, "raw-output".into()),
            (500, "boom".into()),
            (204, String::new()),
        ]);
        let c = client(&base);
        assert_eq!(c.invoke_ingot("echo", b"in").await.unwrap(), b"raw-output");
        assert!(matches!(
            c.invoke_ingot("echo", b"in").await,
            Err(FoundryError::Internal(_))
        ));
        c.delete_ingot("echo").await.unwrap();
        let requests = seen.lock().unwrap();
        assert!(requests[0].starts_with("POST /ingots/echo/invoke"));
        assert!(requests[2].starts_with("DELETE /ingots/echo"));
    }

    #[tokio::test]
    async fn workflow_run_polling_and_timeout() {
        let (base, _) = stub_server(vec![
            (200, run_json("running")),
            (200, run_json("running")),
            (200, run_json("completed")),
        ]);
        let c = client(&base);
        let run = c
            .wait_for_run(
                "wf",
                "run-1",
                Duration::from_millis(1),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert_eq!(run.status, "completed");

        let (base, _) = stub_server(vec![(200, run_json("running")); 32]);
        let c = client(&base);
        assert!(matches!(
            c.wait_for_run(
                "wf",
                "run-1",
                Duration::from_millis(5),
                Duration::from_millis(40)
            )
            .await,
            Err(FoundryError::Timeout(_))
        ));
    }

    #[tokio::test]
    async fn preview_paths_validate_segments_before_http() {
        let (base, seen) = stub_server(vec![(200, json!({"ok": true}).to_string())]);
        let c = client(&base);
        assert!(c.preview_put_app("..", "tpl").await.is_err());
        assert!(c.preview_put_app("", "tpl").await.is_err());
        assert!(c.preview_put_source("app", "/", "src").await.is_err());
        assert!(
            c.preview_put_source("app", "../escape", "src")
                .await
                .is_err()
        );
        assert!(c.preview_errors("a\\b").await.is_err());
        assert!(
            seen.lock().unwrap().is_empty(),
            "invalid segments must not hit HTTP"
        );
        c.preview_put_app("my-app", "tpl").await.unwrap();
        let requests = seen.lock().unwrap();
        assert!(requests[0].starts_with("PUT /preview/my-app"));
    }

    fn ingot_json(name: &str) -> Value {
        json!({
            "name": name, "version": 3, "language": "rust", "owner": "alice",
            "status": "active", "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-02T00:00:00Z",
            "resource_limits": {"memory_mb": 64, "timeout_ms": 5000}
        })
    }

    fn workflow_value(name: &str) -> Value {
        json!({"name": name, "version": 2})
    }

    fn workspace_json(id: &str, display: &str) -> Value {
        json!({
            "id": id, "display": display, "owner": "alice",
            "created_at": "2026-01-01T00:00:00Z"
        })
    }

    #[tokio::test]
    async fn client_without_token_sends_no_auth_and_trims_trailing_slash() {
        let (base, seen) = stub_server(vec![(200, json!({"status": "ok"}).to_string())]);
        let c = Client::new(format!("{base}/"));
        assert_eq!(c.health().await.unwrap()["status"], "ok");
        let requests = seen.lock().unwrap();
        assert!(requests[0].starts_with("GET /health"));
        assert!(
            !requests[0].to_ascii_lowercase().contains("authorization:"),
            "no bearer header without token: {}",
            requests[0]
        );
    }

    #[tokio::test]
    async fn push_ingot_created_with_limits_and_ingot_reads() {
        let receipt = json!({"name": "echo", "version": 1, "status": "active"}).to_string();
        let (base, seen) = stub_server(vec![
            (201, receipt),
            (
                200,
                json!([ingot_json("echo"), ingot_json("other")]).to_string(),
            ),
            (200, ingot_json("my ingot").to_string()),
            (503, "registry unavailable".into()),
            (409, "exists".into()),
            (500, "update boom".into()),
        ]);
        let c = client(&base);
        let limits = ResourceLimits {
            memory_mb: 128,
            timeout_ms: 9000,
            ..Default::default()
        };
        let receipt = c
            .push_ingot("echo", b"wasm", "rust", Some(limits))
            .await
            .unwrap();
        assert_eq!((receipt.version, receipt.invoke_url.as_deref()), (1, None));
        let listed = c.list_ingots().await.unwrap();
        assert_eq!(listed.len(), 2);
        assert_eq!(listed[1].name, "other");
        assert_eq!(c.get_ingot("my ingot").await.unwrap().version, 3);
        assert!(matches!(
            c.list_ingots().await,
            Err(FoundryError::Unavailable(_))
        ));
        // Conflict fallback whose PUT also fails surfaces the PUT error.
        assert!(matches!(
            c.push_ingot("echo", b"wasm", "rust", None).await,
            Err(FoundryError::Internal(_))
        ));
        let requests = seen.lock().unwrap();
        assert_eq!(requests.len(), 6);
        assert!(requests[0].starts_with("POST /ingots"));
        assert!(requests[0].contains("\"memory_mb\":128"), "{}", requests[0]);
        assert!(
            requests[0].contains("\"language\":\"rust\""),
            "{}",
            requests[0]
        );
        assert!(requests[1].starts_with("GET /ingots"));
        assert!(requests[2].starts_with("GET /ingots/my%20ingot"));
        assert!(requests[4].starts_with("POST /ingots"));
        assert!(requests[5].starts_with("PUT /ingots/echo"));
    }

    #[tokio::test]
    async fn workflow_crud_runs_and_error_mapping() {
        let receipt =
            json!({"name": "wf1", "version": 2, "status": "active", "steps": 1, "nodes": 1})
                .to_string();
        let (base, seen) = stub_server(vec![
            (201, receipt),
            (
                200,
                json!([workflow_value("wf1"), workflow_value("wf2")]).to_string(),
            ),
            (200, workflow_value("wf 1").to_string()),
            (204, String::new()),
            (404, "no workflow".into()),
            (
                200,
                json!({"id": "run-9", "workflow": "wf1", "status": "pending",
                       "started_at": "2026-01-01T00:00:00Z"})
                .to_string(),
            ),
            (200, run_json("completed")),
            (200, format!("[{}]", run_json("running"))),
            (400, "bad workflow".into()),
            (404, "no run".into()),
        ]);
        let c = client(&base);
        let wf: Workflow = serde_json::from_value(workflow_value("wf1")).unwrap();
        let receipt = c.create_workflow(&wf).await.unwrap();
        assert_eq!((receipt.steps, receipt.nodes, receipt.version), (1, 1, 2));
        let listed = c.list_workflows().await.unwrap();
        assert_eq!(listed.len(), 2);
        assert_eq!(listed[0].name, "wf1");
        assert_eq!(c.get_workflow("wf 1").await.unwrap().name, "wf 1");
        c.delete_workflow("wf1").await.unwrap();
        assert!(matches!(
            c.delete_workflow("wf1").await,
            Err(FoundryError::NotFound(_))
        ));
        let run_receipt = c.run_workflow("wf1", json!({"answer": 42})).await.unwrap();
        assert_eq!(
            (run_receipt.id.as_str(), run_receipt.workflow.as_str()),
            ("run-9", "wf1")
        );
        assert_eq!(c.get_run("wf1", "run 9").await.unwrap().status, "completed");
        let runs = c.list_runs("wf1").await.unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].status, "running");
        assert!(matches!(
            c.create_workflow(&wf).await,
            Err(FoundryError::BadRequest(_))
        ));
        assert!(matches!(
            c.get_run("wf1", "run-9").await,
            Err(FoundryError::NotFound(_))
        ));
        let requests = seen.lock().unwrap();
        assert_eq!(requests.len(), 10);
        assert!(requests[0].starts_with("POST /workflows"));
        assert!(requests[0].contains("\"name\":\"wf1\""), "{}", requests[0]);
        assert!(requests[1].starts_with("GET /workflows"));
        assert!(requests[2].starts_with("GET /workflows/wf%201"));
        assert!(requests[3].starts_with("DELETE /workflows/wf1"));
        assert!(requests[5].starts_with("POST /workflows/wf1/run"));
        assert!(requests[5].contains("\"answer\":42"), "{}", requests[5]);
        assert!(requests[6].starts_with("GET /workflows/wf1/runs/run%209"));
        assert!(requests[7].starts_with("GET /workflows/wf1/runs"));
        assert!(
            requests[7]
                .to_ascii_lowercase()
                .contains("authorization: bearer test-token"),
            "{}",
            requests[7]
        );
    }

    #[tokio::test]
    async fn wait_for_run_terminal_failed_cancelled_and_poll_error() {
        let (base, _) = stub_server(vec![
            (200, run_json("failed")),
            (200, run_json("cancelled")),
            (404, "gone".into()),
        ]);
        let c = client(&base);
        let wait = || {
            c.wait_for_run(
                "wf",
                "run-1",
                Duration::from_millis(1),
                Duration::from_secs(5),
            )
        };
        assert_eq!(wait().await.unwrap().status, "failed");
        assert_eq!(wait().await.unwrap().status, "cancelled");
        assert!(matches!(wait().await, Err(FoundryError::NotFound(_))));
    }

    #[tokio::test]
    async fn schedules_create_list_delete_and_errors() {
        let (base, seen) = stub_server(vec![
            (200, json!([{"id": "s1", "cron": "0 * * * *"}]).to_string()),
            (201, json!({"id": "s2", "cron": "0 0 * * *"}).to_string()),
            (204, String::new()),
            (403, "forbidden".into()),
        ]);
        let c = client(&base);
        assert_eq!(c.list_schedules().await.unwrap()[0]["id"], "s1");
        let created = c
            .create_schedule(json!({"cron": "0 0 * * *", "workflow": "wf1"}))
            .await
            .unwrap();
        assert_eq!(created["id"], "s2");
        c.delete_schedule("s 1").await.unwrap();
        assert!(matches!(
            c.delete_schedule("s2").await,
            Err(FoundryError::Forbidden(_))
        ));
        let requests = seen.lock().unwrap();
        assert!(requests[0].starts_with("GET /schedules"));
        assert!(requests[1].starts_with("POST /schedules"));
        assert!(
            requests[1].contains("\"workflow\":\"wf1\""),
            "{}",
            requests[1]
        );
        assert!(requests[2].starts_with("DELETE /schedules/s%201"));
        assert!(requests[3].starts_with("DELETE /schedules/s2"));
    }

    #[tokio::test]
    async fn workspaces_grants_groups_and_host_fns() {
        let grant = json!({
            "id": "g1", "resource_type": "ingot", "stage": "prod",
            "resource_name": "echo", "grantee_type": "user",
            "grantee_id": "alice", "role": "viewer", "granted_by": "bob",
            "granted_at": "2026-01-01T00:00:00Z"
        });
        let group = json!({
            "id": "grp1", "name": "admins", "description": "ops",
            "created_by": "alice", "created_at": "2026-01-01T00:00:00Z"
        });
        let (base, seen) = stub_server(vec![
            (200, json!([workspace_json("ws1", "Team")]).to_string()),
            (201, workspace_json("ws2", "New WS").to_string()),
            (200, json!({"granted": true}).to_string()),
            (200, json!([grant]).to_string()),
            (200, json!([group]).to_string()),
            (200, json!({"host_fns": ["log", "now"]}).to_string()),
            (401, "unauthorized".into()),
        ]);
        let c = client(&base);
        let workspaces = c.list_workspaces().await.unwrap();
        assert_eq!(workspaces[0].display, "Team");
        let created = c.create_workspace("New WS").await.unwrap();
        assert_eq!(created.id, "ws2");
        let granted = c
            .grant("/ingots/echo", GranteeType::Group, "grp1", AclRole::Editor)
            .await
            .unwrap();
        assert_eq!(granted["granted"], true);
        let grants = c.list_grants("/ingots/echo").await.unwrap();
        assert_eq!(grants.len(), 1);
        assert_eq!(grants[0].grantee_id, "alice");
        assert_eq!(grants[0].role, AclRole::Viewer);
        let groups = c.list_groups().await.unwrap();
        assert_eq!(groups[0].name, "admins");
        assert_eq!(c.host_fns().await.unwrap()["host_fns"][1], "now");
        assert!(matches!(
            c.host_fns().await,
            Err(FoundryError::Unauthorized(_))
        ));
        let requests = seen.lock().unwrap();
        assert_eq!(requests.len(), 7);
        assert!(requests[0].starts_with("GET /v1/workspaces"));
        assert!(requests[1].starts_with("POST /v1/workspaces"));
        assert!(
            requests[1].contains("\"display\":\"New WS\""),
            "{}",
            requests[1]
        );
        assert!(requests[2].starts_with("POST /ingots/echo/grants"));
        assert!(
            requests[2].contains("\"grantee_type\":\"group\""),
            "{}",
            requests[2]
        );
        assert!(
            requests[2].contains("\"grantee_id\":\"grp1\""),
            "{}",
            requests[2]
        );
        assert!(
            requests[2].contains("\"role\":\"editor\""),
            "{}",
            requests[2]
        );
        assert!(requests[3].starts_with("GET /ingots/echo/grants"));
        assert!(requests[4].starts_with("GET /groups"));
        assert!(requests[5].starts_with("GET /host-fns"));
    }

    #[tokio::test]
    async fn preview_methods_paths_bodies_and_validation() {
        let (base, seen) = stub_server(vec![
            (200, json!({"written": "src/main.rs"}).to_string()),
            (200, json!({"written": "a b/c.rs"}).to_string()),
            (200, json!({"errors": []}).to_string()),
            (200, json!({"published": 3}).to_string()),
            (200, json!([{"version": 3}]).to_string()),
            (200, json!({"rolled_back": 2}).to_string()),
            (503, "preview down".into()),
        ]);
        let c = client(&base);
        // Every invalid segment/empty path is rejected before any HTTP request.
        for bad_app in ["", ".", "..", "a\\b"] {
            assert!(matches!(
                c.preview_publish(bad_app).await,
                Err(FoundryError::BadRequest(_))
            ));
            assert!(c.preview_publishes(bad_app).await.is_err());
            assert!(c.preview_rollback(bad_app, 1).await.is_err());
            assert!(c.preview_errors(bad_app).await.is_err());
        }
        assert!(matches!(
            c.preview_put_source("app", "", "src").await,
            Err(FoundryError::BadRequest(_))
        ));
        assert!(c.preview_put_source("app", "ok/../x", "src").await.is_err());
        assert!(seen.lock().unwrap().is_empty());

        assert_eq!(
            c.preview_put_source("my-app", "/src/main.rs", "fn main(){}")
                .await
                .unwrap()["written"],
            "src/main.rs"
        );
        c.preview_put_source("my-app", "a b/c.rs", "// src")
            .await
            .unwrap();
        assert_eq!(
            c.preview_errors("my-app").await.unwrap()["errors"],
            json!([])
        );
        assert_eq!(c.preview_publish("my-app").await.unwrap()["published"], 3);
        assert_eq!(
            c.preview_publishes("my-app").await.unwrap()[0]["version"],
            3
        );
        assert_eq!(
            c.preview_rollback("my-app", 2).await.unwrap()["rolled_back"],
            2
        );
        assert!(matches!(
            c.preview_publish("my-app").await,
            Err(FoundryError::Unavailable(_))
        ));
        let requests = seen.lock().unwrap();
        assert_eq!(requests.len(), 7);
        assert!(requests[0].starts_with("POST /preview/my-app/source/src/main.rs"));
        assert!(requests[0].contains("fn main(){}"), "{}", requests[0]);
        assert!(requests[1].starts_with("POST /preview/my-app/source/a%20b/c.rs"));
        assert!(requests[2].starts_with("GET /preview/my-app/errors"));
        assert!(requests[3].starts_with("POST /preview/my-app/publish"));
        assert!(requests[4].starts_with("GET /preview/my-app/publishes"));
        assert!(requests[5].starts_with("POST /preview/my-app/rollback"));
        assert!(requests[5].contains("\"to_version\":2"), "{}", requests[5]);
    }

    #[tokio::test]
    async fn malformed_success_body_maps_to_decode_internal_error() {
        let (base, _) = stub_server(vec![(200, "not-json".into()), (200, "{".into())]);
        let c = client(&base);
        match c.health().await {
            Err(FoundryError::Internal(m)) => assert!(m.contains("decode response"), "{m}"),
            other => panic!("expected decode Internal, got {other:?}"),
        }
        assert!(matches!(c.whoami().await, Err(FoundryError::Internal(_))));
    }

    #[tokio::test]
    async fn transport_failure_maps_to_internal() {
        // Nothing listens on port 1.
        let c = Client::new("http://127.0.0.1:1");
        assert!(matches!(c.health().await, Err(FoundryError::Internal(_))));
    }
}
