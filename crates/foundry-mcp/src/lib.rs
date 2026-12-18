//! JSON-RPC messages and tool dispatch for the Model Context Protocol.
//!
//! [`McpServer`] registers tools and routes calls to a [`ToolHandler`].
//! The HTTP and stdio front ends choose which tools to expose.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerInfo {
    pub name: String,
    pub version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tool {
    pub name: String,
    pub description: String,
    #[serde(rename = "inputSchema")]
    pub input_schema: Value,
}

/// Keep the HTTP and stdio transports on the same publish protocol.
pub fn publish_tools() -> [(&'static str, &'static str, Value); 3] {
    let app = json!({
        "type": "object", "properties": {"app": {"type": "string", "minLength": 1}},
        "required": ["app"]
    });
    [
        (
            "preview_publish",
            "Publish a snapshot of the current preview",
            app.clone(),
        ),
        (
            "preview_publishes",
            "List the preview's publish and rollback history",
            app,
        ),
        (
            "preview_rollback",
            "Restore a previous publish as a new version",
            json!({
                "type": "object",
                "properties": {
                    "app": {"type": "string", "minLength": 1},
                    "to_version": {"type": "integer", "minimum": 1, "maximum": i32::MAX}
                },
                "required": ["app", "to_version"]
            }),
        ),
    ]
}

pub fn rollback_version(args: &Value) -> Result<i32, String> {
    args.get("to_version")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok())
        .filter(|v| *v > 0)
        .ok_or_else(|| "to_version must be a positive 32-bit integer".into())
}

#[derive(Debug, Clone, Deserialize)]
pub struct RpcRequest {
    pub jsonrpc: String,
    #[serde(default)]
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct RpcResponse {
    pub jsonrpc: &'static str,
    pub id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcError>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RpcError {
    pub code: i32,
    pub message: String,
}

#[async_trait]
pub trait ToolHandler: Send + Sync {
    async fn call(&self, args: Value) -> Result<Value, String>;
}

pub struct McpServer {
    info: ServerInfo,
    tools: Vec<Tool>,
    handlers: HashMap<String, Arc<dyn ToolHandler>>,
    plain_tool_errors: bool,
}

impl McpServer {
    pub fn new(info: ServerInfo) -> Self {
        Self {
            info,
            tools: Vec::new(),
            handlers: HashMap::new(),
            plain_tool_errors: false,
        }
    }

    pub fn with_plain_tool_errors(mut self, plain: bool) -> Self {
        self.plain_tool_errors = plain;
        self
    }

    pub fn register_tool(&mut self, tool: Tool, handler: Arc<dyn ToolHandler>) {
        self.handlers.insert(tool.name.clone(), handler);
        self.tools.push(tool);
    }

    pub async fn handle_rpc(&self, req: RpcRequest) -> Option<RpcResponse> {
        if req.jsonrpc != "2.0" {
            return Some(RpcResponse {
                jsonrpc: "2.0",
                id: req.id.unwrap_or(Value::Null),
                result: None,
                error: Some(RpcError {
                    code: -32600,
                    message: format!("invalid jsonrpc version {:?}", req.jsonrpc),
                }),
            });
        }
        let id = req.id?;
        match req.method.as_str() {
            "initialize" => Some(RpcResponse {
                jsonrpc: "2.0",
                id,
                result: Some(json!({
                    "protocolVersion": "2024-11-05",
                    "capabilities": { "tools": {} },
                    "serverInfo": self.info
                })),
                error: None,
            }),
            "tools/list" => Some(RpcResponse {
                jsonrpc: "2.0",
                id,
                result: Some(json!({ "tools": self.tools })),
                error: None,
            }),
            "tools/call" => {
                let name = req
                    .params
                    .get("name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let args = req
                    .params
                    .get("arguments")
                    .cloned()
                    .unwrap_or(Value::Object(Default::default()));
                let Some(handler) = self.handlers.get(name) else {
                    return Some(RpcResponse {
                        jsonrpc: "2.0",
                        id,
                        result: None,
                        error: Some(RpcError {
                            code: -32601,
                            message: format!("unknown tool {name:?}"),
                        }),
                    });
                };
                match handler.call(args).await {
                    Ok(out) => {
                        let text = serde_json::to_string(&out).unwrap_or_default();
                        Some(RpcResponse {
                            jsonrpc: "2.0",
                            id,
                            result: Some(json!({
                                "content": [{ "type": "text", "text": text }]
                            })),
                            error: None,
                        })
                    }
                    Err(e) => {
                        let text = if self.plain_tool_errors {
                            e
                        } else {
                            json!({ "error": e }).to_string()
                        };
                        Some(RpcResponse {
                            jsonrpc: "2.0",
                            id,
                            result: Some(json!({
                                "content": [{ "type": "text", "text": text }],
                                "isError": true
                            })),
                            error: None,
                        })
                    }
                }
            }
            "ping" => Some(RpcResponse {
                jsonrpc: "2.0",
                id,
                result: Some(json!({})),
                error: None,
            }),
            other => Some(RpcResponse {
                jsonrpc: "2.0",
                id,
                result: None,
                error: Some(RpcError {
                    code: -32601,
                    message: format!("method not found: {other}"),
                }),
            }),
        }
    }

    /// Serves newline-delimited JSON-RPC over stdio (for `foundry-mcp`).
    /// Dispatches tool handlers concurrently (bounded) while serializing stdout
    /// writes so slow tool calls do not block reading subsequent messages.
    pub async fn serve_stdio(self: Arc<Self>) -> std::io::Result<()> {
        use std::sync::atomic::{AtomicBool, Ordering};
        const MAX_IN_FLIGHT: usize = 32;
        let stdin = tokio::io::stdin();
        let stdout = Arc::new(tokio::sync::Mutex::new(tokio::io::stdout()));
        let sem = Arc::new(tokio::sync::Semaphore::new(MAX_IN_FLIGHT));
        let mut lines = BufReader::new(stdin).lines();
        let mut tasks = tokio::task::JoinSet::new();
        let stdout_failed = Arc::new(AtomicBool::new(false));
        let stdout_err: Arc<std::sync::Mutex<Option<std::io::Error>>> =
            Arc::new(std::sync::Mutex::new(None));
        let fail_notify = Arc::new(tokio::sync::Notify::new());

        loop {
            if stdout_failed.load(Ordering::Acquire) {
                break;
            }
            // Reap any already-completed handler tasks to prevent unbounded JoinSet growth.
            while tasks.try_join_next().is_some() {}

            let next_line = tokio::select! {
                _ = fail_notify.notified() => break,
                _ = tasks.join_next(), if !tasks.is_empty() => continue,
                res = lines.next_line() => res?,
            };
            let Some(line) = next_line else {
                break;
            };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            match serde_json::from_str::<RpcRequest>(trimmed) {
                Ok(req) => {
                    let permit = match sem.clone().acquire_owned().await {
                        Ok(p) => p,
                        Err(_) => break,
                    };
                    if stdout_failed.load(Ordering::Acquire) {
                        break;
                    }
                    let srv = Arc::clone(&self);
                    let out_lock = Arc::clone(&stdout);
                    let failed = Arc::clone(&stdout_failed);
                    let err_slot = Arc::clone(&stdout_err);
                    let notify = Arc::clone(&fail_notify);
                    tasks.spawn(async move {
                        let _permit = permit;
                        if let Some(resp) = srv.handle_rpc(req).await {
                            let mut out = serde_json::to_vec(&resp).unwrap_or_default();
                            out.push(b'\n');
                            let mut w = out_lock.lock().await;
                            let write_res = match w.write_all(&out).await {
                                Ok(()) => w.flush().await,
                                Err(e) => Err(e),
                            };
                            if let Err(e) = write_res {
                                if let Ok(mut slot) = err_slot.lock()
                                    && slot.is_none()
                                {
                                    *slot = Some(e);
                                }
                                failed.store(true, Ordering::Release);
                                notify.notify_waiters();
                            }
                        }
                    });
                }
                Err(e) => {
                    let resp = RpcResponse {
                        jsonrpc: "2.0",
                        id: Value::Null,
                        result: None,
                        error: Some(RpcError {
                            code: -32700,
                            message: format!("parse error: {e}"),
                        }),
                    };
                    let mut out = serde_json::to_vec(&resp).unwrap_or_default();
                    out.push(b'\n');
                    let mut w = stdout.lock().await;
                    w.write_all(&out).await?;
                    w.flush().await?;
                }
            }
        }
        while tasks.join_next().await.is_some() {}
        if let Ok(mut slot) = stdout_err.lock()
            && let Some(err) = slot.take()
        {
            return Err(err);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct StubHandler {
        mode: &'static str,
    }

    #[async_trait]
    impl ToolHandler for StubHandler {
        async fn call(&self, args: Value) -> Result<Value, String> {
            match self.mode {
                "ok" => Ok(json!({ "echo": args })),
                "err" => Err("boom".into()),
                _ => unreachable!(),
            }
        }
    }

    fn req(id: Option<Value>, method: &str, params: Value) -> RpcRequest {
        RpcRequest {
            jsonrpc: "2.0".into(),
            id,
            method: method.into(),
            params,
        }
    }

    fn server(plain: bool) -> McpServer {
        let mut srv = McpServer::new(ServerInfo {
            name: "test-srv".into(),
            version: "9.9".into(),
        })
        .with_plain_tool_errors(plain);
        srv.register_tool(
            Tool {
                name: "ok_tool".into(),
                description: "ok".into(),
                input_schema: json!({ "type": "object" }),
            },
            Arc::new(StubHandler { mode: "ok" }),
        );
        srv.register_tool(
            Tool {
                name: "err_tool".into(),
                description: "err".into(),
                input_schema: json!({ "type": "object" }),
            },
            Arc::new(StubHandler { mode: "err" }),
        );
        srv
    }

    #[test]
    fn publish_tools_shape() {
        let tools = publish_tools();
        assert_eq!(tools.len(), 3);
        assert_eq!(tools[0].0, "preview_publish");
        assert_eq!(tools[1].0, "preview_publishes");
        assert_eq!(tools[2].0, "preview_rollback");
        assert_eq!(tools[0].2, tools[1].2);
        assert_eq!(tools[0].2["required"], json!(["app"]));
        assert_eq!(tools[2].2["required"], json!(["app", "to_version"]));
        assert_eq!(tools[2].2["properties"]["to_version"]["maximum"], i32::MAX);
        for (_, desc, _) in &tools {
            assert!(!desc.is_empty());
        }
    }

    #[test]
    fn rollback_version_validation() {
        assert_eq!(rollback_version(&json!({ "to_version": 1 })).unwrap(), 1);
        assert_eq!(
            rollback_version(&json!({ "to_version": i32::MAX })).unwrap(),
            i32::MAX
        );
        for bad in [
            json!({}),
            json!({ "to_version": 0 }),
            json!({ "to_version": -1 }),
            json!({ "to_version": 1.5 }),
            json!({ "to_version": i32::MAX as i64 + 1 }),
            json!({ "to_version": "3" }),
            json!({ "to_version": null }),
            json!([]),
        ] {
            let err = rollback_version(&bad).unwrap_err();
            assert!(err.contains("positive 32-bit"), "{bad}: {err}");
        }
    }

    #[tokio::test]
    async fn initialize_tools_list_and_ping() {
        let srv = server(false);
        let init = srv
            .handle_rpc(req(Some(json!(1)), "initialize", json!({})))
            .await
            .unwrap();
        assert_eq!(init.jsonrpc, "2.0");
        assert_eq!(init.id, json!(1));
        assert!(init.error.is_none());
        let result = init.result.expect("result");
        assert_eq!(result["protocolVersion"], "2024-11-05");
        assert_eq!(result["capabilities"], json!({ "tools": {} }));
        assert_eq!(result["serverInfo"]["name"], "test-srv");
        assert_eq!(result["serverInfo"]["version"], "9.9");

        let list = srv
            .handle_rpc(req(Some(json!("abc")), "tools/list", json!({})))
            .await
            .unwrap();
        assert_eq!(list.id, json!("abc"));
        let tools = list.result.unwrap()["tools"].as_array().unwrap().clone();
        assert_eq!(tools.len(), 2);
        assert_eq!(tools[0]["name"], "ok_tool");
        assert_eq!(tools[0]["inputSchema"], json!({ "type": "object" }));

        let ping = srv
            .handle_rpc(req(Some(json!(3)), "ping", json!({})))
            .await
            .unwrap();
        assert_eq!(ping.result, Some(json!({})));
    }

    #[tokio::test]
    async fn invalid_version_and_unknown_method_and_tool() {
        let srv = server(false);
        let mut bad = req(Some(json!(1)), "ping", json!({}));
        bad.jsonrpc = "1.0".into();
        let resp = srv.handle_rpc(bad).await.unwrap();
        assert_eq!(resp.error.unwrap().code, -32600);

        let resp = srv.handle_rpc(req(None, "ping", json!({}))).await;
        assert!(resp.is_none(), "notification (no id) yields no response");

        let resp = srv
            .handle_rpc(req(Some(json!(2)), "bogus/method", json!({})))
            .await
            .unwrap();
        let err = resp.error.unwrap();
        assert_eq!(err.code, -32601);
        assert!(err.message.contains("bogus/method"), "{}", err.message);

        let resp = srv
            .handle_rpc(req(
                Some(json!(3)),
                "tools/call",
                json!({ "name": "nope", "arguments": {} }),
            ))
            .await
            .unwrap();
        let err = resp.error.unwrap();
        assert_eq!(err.code, -32601);
        assert!(err.message.contains("nope"), "{}", err.message);
    }

    #[tokio::test]
    async fn tools_call_success_and_argument_defaults() {
        let srv = server(false);
        let resp = srv
            .handle_rpc(req(
                Some(json!(1)),
                "tools/call",
                json!({ "name": "ok_tool", "arguments": { "x": 1 } }),
            ))
            .await
            .unwrap();
        assert!(resp.error.is_none());
        let text = resp.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(text, r#"{"echo":{"x":1}}"#);

        // Missing name -> "" -> unknown tool; missing arguments -> {} default.
        let resp = srv
            .handle_rpc(req(Some(json!(2)), "tools/call", json!({})))
            .await
            .unwrap();
        assert_eq!(resp.error.unwrap().code, -32601);

        let resp = srv
            .handle_rpc(req(
                Some(json!(3)),
                "tools/call",
                json!({ "name": "ok_tool" }),
            ))
            .await
            .unwrap();
        let text = resp.result.unwrap()["content"][0]["text"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(text, r#"{"echo":{}}"#);

        // Non-string name also defaults to "".
        let resp = srv
            .handle_rpc(req(
                Some(json!(4)),
                "tools/call",
                json!({ "name": 42, "arguments": {} }),
            ))
            .await
            .unwrap();
        assert_eq!(resp.error.unwrap().code, -32601);
    }

    #[tokio::test]
    async fn tools_call_error_plain_vs_wrapped() {
        let plain = server(true);
        let resp = plain
            .handle_rpc(req(
                Some(json!(1)),
                "tools/call",
                json!({ "name": "err_tool", "arguments": {} }),
            ))
            .await
            .unwrap();
        assert!(resp.error.is_none());
        let result = resp.result.unwrap();
        assert_eq!(result["isError"], true);
        assert_eq!(result["content"][0]["type"], "text");
        assert_eq!(result["content"][0]["text"], "boom");

        let wrapped = server(false);
        let resp = wrapped
            .handle_rpc(req(
                Some(json!(1)),
                "tools/call",
                json!({ "name": "err_tool", "arguments": {} }),
            ))
            .await
            .unwrap();
        let result = resp.result.unwrap();
        assert_eq!(result["isError"], true);
        assert_eq!(result["content"][0]["text"], r#"{"error":"boom"}"#);
    }

    #[test]
    fn rpc_request_defaults_and_response_serialization() {
        let parsed: RpcRequest =
            serde_json::from_str(r#"{"jsonrpc":"2.0","method":"ping"}"#).unwrap();
        assert_eq!(parsed.id, None);
        assert_eq!(parsed.params, Value::Null);

        let ok = RpcResponse {
            jsonrpc: "2.0",
            id: json!(1),
            result: Some(json!({})),
            error: None,
        };
        let v = serde_json::to_value(&ok).unwrap();
        assert!(v.get("error").is_none(), "error skipped when None: {v}");

        let err = RpcResponse {
            jsonrpc: "2.0",
            id: Value::Null,
            result: None,
            error: Some(RpcError {
                code: -32700,
                message: "parse error".into(),
            }),
        };
        let v = serde_json::to_value(&err).unwrap();
        assert!(v.get("result").is_none(), "result skipped when None: {v}");
        assert_eq!(v["error"]["code"], -32700);
    }
}
