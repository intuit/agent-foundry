//! Exposes Foundry tools over stdio and forwards requests to the gateway.

use std::sync::Arc;

use async_trait::async_trait;
use foundry_mcp::{McpServer, ServerInfo, Tool, ToolHandler};
use foundry_sdk::Client;
use serde_json::{Value, json};

struct ProxyTool {
    client: Client,
    op: &'static str,
}

fn required_str<'a>(args: &'a Value, key: &str) -> Result<&'a str, String> {
    match args.get(key) {
        Some(Value::String(s)) if !s.is_empty() => Ok(s.as_str()),
        Some(Value::String(_)) => Err(format!("argument \"{key}\" must be a non-empty string")),
        Some(_) => Err(format!("argument \"{key}\" must be a string")),
        None => Err(format!("missing required argument \"{key}\"")),
    }
}

fn required_str_allow_empty<'a>(args: &'a Value, key: &str) -> Result<&'a str, String> {
    match args.get(key) {
        Some(Value::String(s)) => Ok(s.as_str()),
        Some(_) => Err(format!("argument \"{key}\" must be a string")),
        None => Err(format!("missing required argument \"{key}\"")),
    }
}

fn optional_str<'a>(args: &'a Value, key: &str, default: &'a str) -> Result<&'a str, String> {
    match args.get(key) {
        None => Ok(default),
        Some(Value::String(s)) => Ok(s.as_str()),
        Some(_) => Err(format!("argument \"{key}\" must be a string")),
    }
}

#[async_trait]
impl ToolHandler for ProxyTool {
    async fn call(&self, args: Value) -> Result<Value, String> {
        match self.op {
            "foundry_list_ingots" => self
                .client
                .list_ingots()
                .await
                .map(|v| serde_json::to_value(v).unwrap())
                .map_err(|e| e.to_string()),
            "foundry_invoke_ingot" => {
                let name = required_str(&args, "name")?;
                let payload = args.get("input").cloned().unwrap_or(json!({}));
                let bytes = serde_json::to_vec(&payload).unwrap_or_default();
                let out = self
                    .client
                    .invoke_ingot(name, &bytes)
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(serde_json::from_slice(&out)
                    .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&out).into_owned())))
            }
            "foundry_list_workspaces" => self
                .client
                .list_workspaces()
                .await
                .map(|v| serde_json::to_value(v).unwrap())
                .map_err(|e| e.to_string()),
            "foundry_create_workspace" => {
                let display = optional_str(&args, "display", "draft")?;
                self.client
                    .create_workspace(display)
                    .await
                    .map(|v| serde_json::to_value(v).unwrap())
                    .map_err(|e| e.to_string())
            }
            "preview_put_app" => {
                let app = optional_str(&args, "app", "default")?;
                let tpl = optional_str(&args, "template", "")?;
                self.client
                    .preview_put_app(app, tpl)
                    .await
                    .map_err(|e| e.to_string())
            }
            "preview_put_source" => {
                let app = optional_str(&args, "app", "default")?;
                let path = optional_str(&args, "path", "index.js")?;
                let src = required_str_allow_empty(&args, "source")?;
                self.client
                    .preview_put_source(app, path, src)
                    .await
                    .map_err(|e| e.to_string())
            }
            "preview_errors" => {
                let app = optional_str(&args, "app", "default")?;
                self.client
                    .preview_errors(app)
                    .await
                    .map_err(|e| e.to_string())
            }
            "preview_publish" | "preview_publishes" | "preview_rollback" => {
                let app = required_str(&args, "app")?;
                match self.op {
                    "preview_publishes" => self.client.preview_publishes(app).await,
                    "preview_rollback" => {
                        self.client
                            .preview_rollback(app, foundry_mcp::rollback_version(&args)?)
                            .await
                    }
                    _ => self.client.preview_publish(app).await,
                }
                .map_err(|e| e.to_string())
            }
            _ => Err(format!("unknown tool {}", self.op)),
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("FOUNDRY_URL").unwrap_or_else(|_| "http://localhost:8080".into());
    let mut client = Client::new(url);
    if let Ok(tok) = std::env::var("FOUNDRY_TOKEN")
        && !tok.is_empty()
    {
        client = client.with_bearer_token(tok);
    }

    let mut srv = McpServer::new(ServerInfo {
        name: "foundry-mcp".into(),
        version: "0.1.0".into(),
    })
    .with_plain_tool_errors(true);

    let tool_defs = [
        (
            "foundry_list_ingots",
            "List deployed Foundry Ingots",
            json!({ "type": "object", "properties": {} }),
        ),
        (
            "foundry_invoke_ingot",
            "Invoke a Foundry Ingot by name",
            json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string", "description": "Registered Ingot name" },
                    "input": { "description": "JSON input payload", "default": {} }
                },
                "required": ["name"]
            }),
        ),
        (
            "foundry_list_workspaces",
            "List staging workspaces",
            json!({ "type": "object", "properties": {} }),
        ),
        (
            "foundry_create_workspace",
            "Create a new staging workspace",
            json!({
                "type": "object",
                "properties": {
                    "display": { "type": "string", "description": "Workspace display name", "default": "draft" }
                }
            }),
        ),
        (
            "preview_put_app",
            "Create or update a live preview app",
            json!({
                "type": "object",
                "properties": {
                    "app": { "type": "string", "description": "Preview app name", "default": "default" },
                    "template": { "type": "string", "description": "HTML page template", "default": "" }
                }
            }),
        ),
        (
            "preview_put_source",
            "Push component source code to a preview app",
            json!({
                "type": "object",
                "properties": {
                    "app": { "type": "string", "description": "Preview app name", "default": "default" },
                    "path": { "type": "string", "description": "Component path", "default": "index.js" },
                    "source": { "type": "string", "description": "Component source code" }
                },
                "required": ["source"]
            }),
        ),
        (
            "preview_errors",
            "Read build/runtime errors for a preview app",
            json!({
                "type": "object",
                "properties": {
                    "app": { "type": "string", "description": "Preview app name", "default": "default" }
                }
            }),
        ),
    ];

    for (name, desc, input_schema) in tool_defs.into_iter().chain(foundry_mcp::publish_tools()) {
        srv.register_tool(
            Tool {
                name: name.into(),
                description: desc.into(),
                input_schema,
            },
            Arc::new(ProxyTool {
                client: client.clone(),
                op: name,
            }),
        );
    }

    Arc::new(srv).serve_stdio().await?;
    Ok(())
}
