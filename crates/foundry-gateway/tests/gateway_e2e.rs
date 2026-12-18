use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use base64::Engine as _;
use foundry_auth::DisabledVerifier;
use foundry_auth::{Identity, SessionVerifier, Verifier};
use foundry_core::{
    Result as CoreResult,
    registry::{Ingot, IngotRegistry, ResourceLimits},
};
use foundry_engine::Engine;
use foundry_gateway::{GatewayState, router};
use foundry_preview::PreviewManager;
use foundry_scheduler::Scheduler;
use foundry_snapshot::MemoryStore;
use foundry_workflow::WorkflowEngine;
use foundry_workspace::WorkspaceStore;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tower::ServiceExt;

fn test_router() -> axum::Router {
    let store = Arc::new(MemoryStore::new());
    let registry = Arc::new(IngotRegistry::new());
    let engine = Arc::new(Engine::new().unwrap());
    let workflows = WorkflowEngine::new(
        engine.clone(),
        registry.clone(),
        Some(store.clone()),
        "test-pod".into(),
    );
    let scheduler = Scheduler::new(registry.clone(), engine.clone(), Some(store.clone()), false);
    let state = GatewayState::new(
        registry,
        engine,
        scheduler,
        workflows,
        store,
        PreviewManager::new(String::new()),
        Some(Arc::new(WorkspaceStore::new())),
        Some(Arc::new(DisabledVerifier)),
        false,
    );
    router(state)
}

async fn send_json(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Vec<u8>) {
    let mut builder = Request::builder().method(method).uri(uri);
    let body = if let Some(v) = body {
        builder = builder.header("content-type", "application/json");
        Body::from(serde_json::to_vec(&v).unwrap())
    } else {
        Body::empty()
    };
    let resp = app
        .clone()
        .oneshot(builder.body(body).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    (status, bytes)
}

const ECHO_WAT: &str = r#"
(module
  (memory (export "memory") 1)
  (func (export "alloc") (param $n i32) (result i32)
    i32.const 1024)
  (func (export "handle") (param $ptr i32) (param $len i32) (result i64)
    (i64.or
      (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32))
      (i64.extend_i32_u (local.get $len))))
)
"#;

#[tokio::test]
async fn full_gateway_e2e_flow() {
    let app = test_router();

    // 1. Health & whoami
    let (st, _) = send_json(&app, "GET", "/health", None).await;
    assert_eq!(st, StatusCode::OK);
    let (st, body) = send_json(&app, "GET", "/whoami", None).await;
    assert_eq!(st, StatusCode::OK);
    let me: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(me["subject"], "local-dev");

    // 2. Push & invoke an Ingot compiled via Wasmtime
    let wasm = wat::parse_str(ECHO_WAT).unwrap();
    let b64 = base64::engine::general_purpose::STANDARD.encode(&wasm);
    let (st, _) = send_json(
        &app,
        "POST",
        "/ingots",
        Some(json!({ "name": "echo", "wasm_base64": b64, "language": "wat" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, out) = send_json(
        &app,
        "POST",
        "/ingots/echo/invoke",
        Some(json!({ "hello": "rust" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let v: Value = serde_json::from_slice(&out).unwrap();
    assert_eq!(v["hello"], "rust");

    // 3. Create & run a 2-node DAG workflow
    let (st, _) = send_json(
        &app,
        "POST",
        "/workflows",
        Some(json!({
            "name": "pipe",
            "nodes": [
                { "name": "a", "ingot": "echo" },
                { "name": "b", "ingot": "echo" }
            ],
            "edges": [
                { "from": "a", "to": "b" }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, run_bytes) = send_json(
        &app,
        "POST",
        "/workflows/pipe/run",
        Some(json!({ "n": 42 })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let run: Value = serde_json::from_slice(&run_bytes).unwrap();
    let run_id = run["id"].as_str().unwrap();

    // Poll until completed
    let mut final_status = String::new();
    for _ in 0..40 {
        let (_, b) = send_json(&app, "GET", &format!("/workflows/pipe/runs/{run_id}"), None).await;
        let r: Value = serde_json::from_slice(&b).unwrap();
        final_status = r["status"].as_str().unwrap_or("").to_string();
        if final_status == "completed" {
            let steps = r["steps"].as_array().unwrap();
            assert_eq!(steps.len(), 2);
            assert_eq!(steps[1]["output"]["n"], 42);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(final_status, "completed");

    // 4. Staging workspace -> draft -> publish
    let (st, ws_b) = send_json(
        &app,
        "POST",
        "/v1/workspaces",
        Some(json!({ "display": "dev" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let ws: Value = serde_json::from_slice(&ws_b).unwrap();
    let ws_id = ws["id"].as_str().unwrap();

    let (st, _) = send_json(
        &app,
        "POST",
        &format!("/v1/ingots?stage=draft&workspace={ws_id}"),
        Some(json!({ "name": "draft_echo", "wasm_base64": b64 })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, _) = send_json(
        &app,
        "POST",
        &format!("/v1/workflows?stage=draft&workspace={ws_id}"),
        Some(json!({
            "name": "draft_wf",
            "nodes": [{ "name": "n1", "ingot": "draft_echo" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, _) = send_json(
        &app,
        "POST",
        "/v1/publish",
        Some(json!({ "workspace": ws_id, "workflow": "draft_wf" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // 5. Workspace API: project -> draft -> verify
    let (st, p_b) = send_json(
        &app,
        "POST",
        "/v1/projects",
        Some(json!({ "files": { "src/app.js": "export const x = 1;" } })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let proj: Value = serde_json::from_slice(&p_b).unwrap();
    let pid = proj["id"].as_str().unwrap();

    let (st, d_b) = send_json(&app, "POST", &format!("/v1/projects/{pid}/drafts"), None).await;
    assert_eq!(st, StatusCode::CREATED);
    let draft: Value = serde_json::from_slice(&d_b).unwrap();
    let did = draft["id"].as_str().unwrap();

    let (st, v_b) = send_json(
        &app,
        "POST",
        &format!("/v1/drafts/{did}/verifications"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let job: Value = serde_json::from_slice(&v_b).unwrap();
    assert_eq!(job["status"], "passed");

    // 6. Live Preview + Streamable HTTP MCP
    let (st, _) = send_json(&app, "PUT", "/preview/demo", Some(json!({}))).await;
    assert_eq!(st, StatusCode::OK);

    let (st, mcp_b) = send_json(
        &app,
        "POST",
        "/mcp",
        Some(json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let mcp: Value = serde_json::from_slice(&mcp_b).unwrap();
    assert!(mcp["result"]["tools"].as_array().unwrap().len() >= 5);
}

fn sign_hs256(secret: &[u8], sub: &str) -> String {
    let exp = (chrono::Utc::now() + chrono::Duration::hours(1)).timestamp();
    let claims = json!({
        "sub": sub,
        "exp": exp,
    });
    jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(secret),
    )
    .unwrap()
}

async fn send_json_auth(
    app: &axum::Router,
    method: &str,
    uri: &str,
    token: &str,
    body: Option<Value>,
) -> (StatusCode, Vec<u8>) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {token}"));
    let body = if let Some(v) = body {
        builder = builder.header("content-type", "application/json");
        Body::from(serde_json::to_vec(&v).unwrap())
    } else {
        Body::empty()
    };
    let resp = app
        .clone()
        .oneshot(builder.body(body).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    (status, bytes)
}

struct SessionClaimsVerifier;

#[async_trait]
impl Verifier for SessionClaimsVerifier {
    async fn verify(&self, raw_token: &str) -> CoreResult<Identity> {
        let (app, sid) = raw_token.split_once(':').unwrap_or(("", ""));
        let mut id = Identity::user("preview-session");
        id.raw_claims.insert("app".into(), json!(app));
        id.raw_claims.insert("sid".into(), json!(sid));
        Ok(id)
    }
}

async fn mcp_call(
    app: &axum::Router,
    token: &str,
    id: u64,
    name: &str,
    args: Value,
) -> (StatusCode, Value) {
    let (status, bytes) = send_json_auth(
        app,
        "POST",
        "/mcp",
        token,
        Some(json!({
            "jsonrpc": "2.0", "id": id, "method": "tools/call",
            "params": { "name": name, "arguments": args }
        })),
    )
    .await;
    let response: Value = serde_json::from_slice(&bytes).unwrap();
    let mut result = response["result"].clone();
    if let Some(text) = result["content"][0]["text"].as_str() {
        result["value"] = serde_json::from_str(text).unwrap_or(Value::String(text.to_owned()));
    }
    (
        status,
        json!({"rpc_error": response.get("error"), "result": result}),
    )
}

#[tokio::test]
async fn mcp_preview_publish_lifecycle_and_session_scope() {
    let store = Arc::new(MemoryStore::new());
    let registry = Arc::new(IngotRegistry::new());
    let now = chrono::Utc::now();
    registry
        .register(Ingot {
            name: "session_echo".into(),
            version: 1,
            language: "wat".into(),
            owner: "owner".into(),
            status: "active".into(),
            created_at: now,
            updated_at: now,
            resource_limits: ResourceLimits::default(),
            wasm_bytes: wat::parse_str(ECHO_WAT).unwrap(),
        })
        .unwrap();
    let engine = Arc::new(Engine::new().unwrap());
    let workflows = WorkflowEngine::new(
        engine.clone(),
        registry.clone(),
        Some(store.clone()),
        "session-test".into(),
    );
    let scheduler = Scheduler::new(registry.clone(), engine.clone(), Some(store.clone()), false);
    let verifier = Arc::new(SessionVerifier::new(Arc::new(SessionClaimsVerifier)));
    let state = GatewayState::new(
        registry,
        engine,
        scheduler,
        workflows,
        store,
        PreviewManager::new(String::new()),
        Some(Arc::new(WorkspaceStore::new())),
        Some(verifier),
        false,
    );
    let app = router(state);
    let token = "demo:session-1";

    // Initialize a preview app, then publish it through MCP.
    let (status, _) = send_json_auth(&app, "PUT", "/preview/demo", token, Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK);
    let (status, published) =
        mcp_call(&app, token, 1, "preview_publish", json!({"app":"demo"})).await;
    assert_eq!(status, StatusCode::OK);
    let first = published["result"]["value"].clone();
    assert_eq!(first["version"], 1);

    // The MCP list and rollback operations return the same JSON shapes as REST.
    let (status, listed) =
        mcp_call(&app, token, 2, "preview_publishes", json!({"app":"demo"})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed["result"]["value"][0], first);
    let (rest_status, rest_bytes) =
        send_json_auth(&app, "GET", "/preview/demo/publishes", token, None).await;
    assert_eq!(rest_status, StatusCode::OK);
    assert_eq!(
        listed["result"]["value"],
        serde_json::from_slice::<Value>(&rest_bytes).unwrap()
    );

    let (status, rolled_back) = mcp_call(
        &app,
        token,
        3,
        "preview_rollback",
        json!({"app":"demo","to_version":1}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let rollback = &rolled_back["result"]["value"];
    assert_eq!(rollback["version"], 2);
    assert_eq!(rollback["bundle_hash"], first["bundle_hash"]);
    assert_eq!(rollback["kind"], "rollback");
    for invalid in [
        json!({"app":"demo"}),
        json!({"app":"demo","to_version":0}),
        json!({"app":"demo","to_version":-1}),
        json!({"app":"demo","to_version":"1"}),
    ] {
        let (status, result) = mcp_call(&app, token, 4, "preview_rollback", invalid).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(result["result"]["isError"], true);
        assert!(
            result["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("to_version")
        );
    }

    // All three new tools enforce the app bound into the session token.
    for (name, args) in [
        ("preview_publishes", json!({"app":"other"})),
        ("preview_rollback", json!({"app":"other","to_version":1})),
        ("preview_publish", json!({"app":"other"})),
    ] {
        let (status, result) = mcp_call(&app, token, 5, name, args).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(result["result"]["isError"], true);
        assert!(
            result["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("confined")
        );
    }

    // Session tokens cannot use MCP to invoke Ingots.
    let (status, result) = mcp_call(&app, token, 6, "ingot:session_echo", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["rpc_error"]["code"], -32601);
}

#[tokio::test]
async fn sdk_push_update_create_and_run_workflow_smoke() {
    let app = test_router();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = foundry_sdk::Client::new(format!("http://{address}"));
    let wasm = wat::parse_str(ECHO_WAT).unwrap();

    let first = client
        .push_ingot("sdk_echo", &wasm, "wat", None)
        .await
        .unwrap();
    assert_eq!(first.version, 1);
    let second = client
        .push_ingot("sdk_echo", &wasm, "wat", None)
        .await
        .unwrap();
    assert_eq!(second.version, 2);

    let workflow: foundry_workflow::Workflow = serde_json::from_value(json!({
        "name": "sdk_echo_workflow",
        "nodes": [{ "name": "echo_step", "ingot": "sdk_echo" }]
    }))
    .unwrap();
    client.create_workflow(&workflow).await.unwrap();
    let run = client
        .run_workflow(&workflow.name, json!({}))
        .await
        .unwrap();
    let completed = client
        .wait_for_run(
            &workflow.name,
            &run.id,
            Duration::from_millis(20),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(completed.status, "completed");
    server.abort();
}

#[tokio::test]
async fn staging_workspace_and_draft_ingot_routes() {
    let app = test_router();
    let (status, bytes) = send_json(
        &app,
        "POST",
        "/v1/workspaces",
        Some(json!({ "display": "integration" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let workspace: Value = serde_json::from_slice(&bytes).unwrap();
    let id = workspace["id"].as_str().unwrap();

    let (status, bytes) = send_json(&app, "GET", "/v1/workspaces", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&bytes)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["id"] == id)
    );

    let (status, bytes) = send_json(
        &app,
        "PUT",
        &format!("/v1/workspaces/{id}"),
        Some(json!({ "display": "updated" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["display"],
        "updated"
    );

    let wasm = wat::parse_str(ECHO_WAT).unwrap();
    let wasm_b64 = base64::engine::general_purpose::STANDARD.encode(wasm);
    let (status, _) = send_json(
        &app,
        "POST",
        &format!("/v1/ingots?stage=draft&workspace={id}"),
        Some(json!({ "name": "draft_echo", "wasm_base64": wasm_b64, "language": "wat" })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    let (status, bytes) = send_json(
        &app,
        "GET",
        &format!("/v1/ingots?stage=draft&workspace={id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        1
    );

    for uri in [
        "/v1/ingots?stage=draft",
        "/v1/ingots?workspace=orphan",
        "/v1/ingots?stage=unknown",
    ] {
        let (status, _) = send_json(&app, "GET", uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    let (status, _) = send_json(&app, "DELETE", &format!("/v1/workspaces/{id}"), None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = send_json(&app, "GET", &format!("/v1/workspaces/{id}"), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn preview_revision_errors_and_publish_routes() {
    let app = test_router();
    let (status, _) = send_json(&app, "PUT", "/preview/route-test", Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK);

    let (status, bytes) = send_json(
        &app,
        "POST",
        "/preview/route-test/revision",
        Some(json!({"files":{"src/index.js":"export const value = 1;","src/helper.js":"export const helper = true;"}})),
    ).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["updated"],
        2
    );

    let (status, bytes) = send_json(&app, "GET", "/preview/route-test/errors", None).await;
    assert_eq!(status, StatusCode::OK);
    let errors: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(errors["build_errors"].is_array());
    assert!(errors["client_errors"].is_array());

    let (status, bytes) =
        send_json(&app, "POST", "/preview/route-test/publish", Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK);
    let published: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(published["version"], 1);
    let (status, bytes) = send_json(&app, "GET", "/preview/route-test/publishes", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()[0],
        published
    );

    let (status, bytes) = send_json(
        &app,
        "POST",
        "/preview/route-test/rollback",
        Some(json!({"to_version":1})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let rollback: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(rollback["kind"], "rollback");
    assert_eq!(rollback["version"], 2);
    let (status, _) = send_json(
        &app,
        "POST",
        "/preview/route-test/rollback",
        Some(json!({"to_version":99})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn workflow_routes_validate_and_manage_definitions() {
    let app = test_router();
    let invalid = json!({"name":"wf_reserved","nodes":[{"name":"step","ingot":"missing"}]});
    let (status, _) = send_json(&app, "POST", "/workflows", Some(invalid)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let definition =
        json!({"name":"managed_flow","nodes":[{"name":"step","ingot":"not_registered_yet"}]});
    let (status, bytes) = send_json(&app, "POST", "/workflows", Some(definition.clone())).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["name"],
        "managed_flow"
    );

    let (status, bytes) = send_json(&app, "GET", "/workflows/managed_flow", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["nodes"][0]["name"],
        "step"
    );
    let (status, bytes) = send_json(&app, "GET", "/workflows", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&bytes)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|wf| wf["name"] == "managed_flow")
    );

    let replacement =
        json!({"name":"ignored","nodes":[{"name":"new_step","ingot":"still_missing"}]});
    let (status, bytes) =
        send_json(&app, "PUT", "/workflows/managed_flow", Some(replacement)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["name"],
        "managed_flow"
    );

    let (status, _) = send_json(&app, "POST", "/workflows/managed_flow/run", Some(json!({}))).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, _) = send_json(
        &app,
        "POST",
        "/workflows/managed_flow/run?wait=true",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _) = send_json(&app, "DELETE", "/workflows/managed_flow", None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = send_json(&app, "GET", "/workflows/managed_flow", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn hs256_authz_enforces_404_over_403_across_resources() {
    let secret = b"test-hs256-secret-key-for-e2e-authz";
    let store = Arc::new(MemoryStore::new());
    let registry = Arc::new(IngotRegistry::new());
    let engine = Arc::new(Engine::new().unwrap());
    let workflows = WorkflowEngine::new(
        engine.clone(),
        registry.clone(),
        Some(store.clone()),
        "authz-pod".into(),
    );
    let scheduler = Scheduler::new(registry.clone(), engine.clone(), Some(store.clone()), false);
    let verifier = Arc::new(foundry_auth::StaticJwtVerifier::hs256(secret, None, None));
    let state = GatewayState::new(
        registry,
        engine,
        scheduler,
        workflows,
        store,
        PreviewManager::new(String::new()),
        Some(Arc::new(WorkspaceStore::new())),
        Some(verifier),
        false,
    );
    let app = router(state);

    let alice_tok = sign_hs256(secret, "alice");
    let bob_tok = sign_hs256(secret, "bob");

    // Alice pushes an ingot
    let wasm = wat::parse_str(ECHO_WAT).unwrap();
    let b64 = base64::engine::general_purpose::STANDARD.encode(&wasm);
    let (st, _) = send_json_auth(
        &app,
        "POST",
        "/ingots",
        &alice_tok,
        Some(json!({ "name": "alice_echo", "wasm_base64": b64, "language": "wat" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    // Alice creates a workflow + /v1/foundry workflow + version
    let (st, _) = send_json_auth(
        &app,
        "POST",
        "/workflows",
        &alice_tok,
        Some(json!({
            "name": "alice_wf",
            "nodes": [{ "name": "s1", "ingot": "alice_echo" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, v1_wf_b) = send_json_auth(
        &app,
        "POST",
        "/v1/foundry/workflows",
        &alice_tok,
        Some(json!({ "name": "alice_wf" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let v1_wf: Value = serde_json::from_slice(&v1_wf_b).unwrap();
    let v1_wf_id = v1_wf["id"].as_str().unwrap();

    let (st, v1_ver_b) = send_json_auth(
        &app,
        "POST",
        &format!("/v1/foundry/workflows/{v1_wf_id}/versions"),
        &alice_tok,
        Some(json!({ "workflow_name": "alice_wf" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let v1_ver: Value = serde_json::from_slice(&v1_ver_b).unwrap();
    let v1_ver_id = v1_ver["id"].as_str().unwrap();

    // Alice starts a run via /v1/foundry/workflow-versions/{id}/runs
    let (st, run_b) = send_json_auth(
        &app,
        "POST",
        &format!("/v1/foundry/workflow-versions/{v1_ver_id}/runs"),
        &alice_tok,
        Some(json!({ "x": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let run: Value = serde_json::from_slice(&run_b).unwrap();
    let run_id = run["id"].as_str().unwrap();

    // Wait for run completion and get snapshot ID
    for _ in 0..40 {
        let (_, b) = send_json_auth(
            &app,
            "GET",
            &format!("/v1/foundry/runs/{run_id}"),
            &alice_tok,
            None,
        )
        .await;
        let r: Value = serde_json::from_slice(&b).unwrap();
        if r["status"] == "completed" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (st, snaps_b) = send_json_auth(
        &app,
        "GET",
        &format!("/workflows/alice_wf/runs/{run_id}/snapshots"),
        &alice_tok,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let snaps: Vec<Value> = serde_json::from_slice(&snaps_b).unwrap();
    assert!(!snaps.is_empty());
    let snap_id = snaps[0]["snapshot_id"].as_str().unwrap();

    // Alice creates a schedule
    let (st, sched_b) = send_json_auth(
        &app,
        "POST",
        "/schedules",
        &alice_tok,
        Some(json!({
            "name": "alice_sched",
            "cron": "0 * * * *",
            "ingot": "alice_echo",
            "input": {}
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sched: Value = serde_json::from_slice(&sched_b).unwrap();
    let sched_id = sched["id"].as_str().unwrap();

    // Bob MUST receive 404 (not 403/200) on every one of Alice's resources!
    let (st, _) = send_json_auth(
        &app,
        "GET",
        &format!("/v1/foundry/workflows/{v1_wf_id}"),
        &bob_tok,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, _) = send_json_auth(
        &app,
        "POST",
        &format!("/v1/foundry/workflow-versions/{v1_ver_id}/runs"),
        &bob_tok,
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, _) = send_json_auth(
        &app,
        "GET",
        &format!("/v1/foundry/runs/{run_id}"),
        &bob_tok,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, _) = send_json_auth(
        &app,
        "GET",
        &format!("/workflows/alice_wf/runs/{run_id}/snapshots/{snap_id}"),
        &bob_tok,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, _) = send_json_auth(
        &app,
        "GET",
        &format!("/schedules/{sched_id}"),
        &bob_tok,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Bob cannot create a schedule referencing Alice's ingot either
    let (st, _) = send_json_auth(
        &app,
        "POST",
        "/schedules",
        &bob_tok,
        Some(json!({
            "name": "bob_steal",
            "cron": "0 * * * *",
            "ingot": "alice_echo",
            "input": {}
        })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Independent denial tests for v1_create_run:
    // Carol has Invoker ONLY on catalog workflow (v1_wf_id), NOT runtime workflow (alice_wf) -> denied.
    let carol_tok = sign_hs256(secret, "carol");
    let (st, _) = send_json_auth(
        &app,
        "POST",
        &format!("/workflows/{v1_wf_id}/grants"),
        &alice_tok,
        Some(json!({ "grantee_id": "carol", "role": "invoker" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, _) = send_json_auth(
        &app,
        "POST",
        &format!("/v1/foundry/workflow-versions/{v1_ver_id}/runs"),
        &carol_tok,
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Dave has Invoker ONLY on runtime workflow (alice_wf), NOT catalog workflow (v1_wf_id) -> denied.
    let dave_tok = sign_hs256(secret, "dave");
    let (st, _) = send_json_auth(
        &app,
        "POST",
        "/workflows/alice_wf/grants",
        &alice_tok,
        Some(json!({ "grantee_id": "dave", "role": "invoker" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, _) = send_json_auth(
        &app,
        "POST",
        &format!("/v1/foundry/workflow-versions/{v1_ver_id}/runs"),
        &dave_tok,
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Granting Carol Invoker on the runtime workflow as well allows starting the run.
    let (st, _) = send_json_auth(
        &app,
        "POST",
        "/workflows/alice_wf/grants",
        &alice_tok,
        Some(json!({ "grantee_id": "carol", "role": "invoker" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, carol_run_b) = send_json_auth(
        &app,
        "POST",
        &format!("/v1/foundry/workflow-versions/{v1_ver_id}/runs"),
        &carol_tok,
        Some(json!({ "x": 2 })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let carol_run: Value = serde_json::from_slice(&carol_run_b).unwrap();
    let carol_run_id = carol_run["id"].as_str().unwrap().to_string();
    let mut carol_status = String::new();
    for _ in 0..40 {
        let (st, rb) = send_json_auth(
            &app,
            "GET",
            &format!("/v1/foundry/runs/{carol_run_id}"),
            &carol_tok,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let rv: Value = serde_json::from_slice(&rb).unwrap();
        carol_status = rv["status"].as_str().unwrap_or("").to_string();
        if carol_status == "completed" || carol_status == "failed" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(
        carol_status, "completed",
        "Carol's run should complete using the derived Invoker grant on alice_echo"
    );
}

fn echo_b64() -> String {
    base64::engine::general_purpose::STANDARD.encode(wat::parse_str(ECHO_WAT).unwrap())
}

async fn create_echo(app: &axum::Router, name: &str) -> Value {
    let (st, b) = send_json(
        app,
        "POST",
        "/ingots",
        Some(json!({ "name": name, "wasm_base64": echo_b64(), "language": "wat" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create {name}");
    serde_json::from_slice(&b).unwrap()
}

async fn poll_run(app: &axum::Router, wf: &str, run_id: &str) -> Value {
    for _ in 0..60 {
        let (st, b) = send_json(app, "GET", &format!("/workflows/{wf}/runs/{run_id}"), None).await;
        assert_eq!(st, StatusCode::OK);
        let v: Value = serde_json::from_slice(&b).unwrap();
        if matches!(
            v["status"].as_str(),
            Some("completed" | "failed" | "cancelled")
        ) {
            return v;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("run {run_id} never finished");
}

#[tokio::test]
async fn ingot_error_paths_and_crud_surface() {
    let app = test_router();
    let b64 = echo_b64();
    for (body, label) in [
        (json!({ "name": "", "wasm_base64": b64 }), "empty name"),
        (json!({ "name": "a\0b", "wasm_base64": b64 }), "nul name"),
        (
            json!({ "name": "x".repeat(300), "wasm_base64": b64 }),
            "long name",
        ),
        (
            json!({ "name": "mod_foo", "wasm_base64": b64 }),
            "mod_ prefix",
        ),
        (json!({ "name": "nowasm", "wasm_base64": "" }), "empty wasm"),
        (
            json!({ "name": "badb64", "wasm_base64": "!!!" }),
            "invalid b64",
        ),
    ] {
        let (st, _) = send_json(&app, "POST", "/ingots", Some(body)).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{label}");
    }
    let junk_b64 = base64::engine::general_purpose::STANDARD.encode(b"junk");
    let (st, _) = send_json(
        &app,
        "POST",
        "/ingots",
        Some(json!({ "name": "junk", "wasm_base64": junk_b64 })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "malformed wasm fails compile");

    create_echo(&app, "echo").await;
    let (st, _) = send_json(
        &app,
        "POST",
        "/ingots",
        Some(json!({ "name": "echo", "wasm_base64": b64 })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "duplicate create");

    let (st, b) = send_json(&app, "GET", "/ingots", None).await;
    assert_eq!(st, StatusCode::OK);
    let list: Value = serde_json::from_slice(&b).unwrap();
    assert!(list.as_array().unwrap().iter().any(|i| i["name"] == "echo"));
    let (st, b) = send_json(&app, "GET", "/ingots/echo", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(serde_json::from_slice::<Value>(&b).unwrap()["name"], "echo");
    let (st, _) = send_json(&app, "GET", "/ingots/nope", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, _) = send_json(
        &app,
        "PUT",
        "/ingots/nope",
        Some(json!({ "wasm_base64": b64 })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "update missing");
    let (st, _) = send_json(&app, "PUT", "/ingots/echo", Some(json!({}))).await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "update empty wasm");
    let (st, _) = send_json(
        &app,
        "PUT",
        "/ingots/echo",
        Some(json!({ "wasm_base64": "%%%" })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "update invalid b64");
    let (st, b) = send_json(
        &app,
        "PUT",
        "/ingots/echo",
        Some(json!({ "wasm_base64": b64 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(serde_json::from_slice::<Value>(&b).unwrap()["version"], 2);

    // GET invoke serializes query params as the input body.
    let (st, out) = send_json(&app, "GET", "/ingots/echo/invoke?hello=rust", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&out).unwrap()["hello"],
        "rust"
    );
    let (st, _) = send_json(&app, "POST", "/ingots/nope/invoke", Some(json!({}))).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, _) = send_json(&app, "DELETE", "/ingots/echo", None).await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let (st, _) = send_json(&app, "DELETE", "/ingots/echo", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _) = send_json(&app, "GET", "/ingots/echo", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn schedule_routes_surface() {
    let app = test_router();
    create_echo(&app, "echo").await;

    let (st, _) = send_json(
        &app,
        "POST",
        "/schedules",
        Some(json!({ "name": "badcron", "ingot": "echo", "cron": "nope" })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let (st, _) = send_json(
        &app,
        "POST",
        "/schedules",
        Some(json!({ "name": "ghosty", "ingot": "ghost", "cron": "* * * * *" })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "unknown ingot");

    let (st, b) = send_json(
        &app,
        "POST",
        "/schedules",
        Some(json!({
            "name": "nightly", "ingot": "echo", "cron": "*/5 * * * *",
            "input": {"hello": "sched"}
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sched: Value = serde_json::from_slice(&b).unwrap();
    let id = sched["id"].as_str().unwrap().to_string();

    let (st, _) = send_json(
        &app,
        "POST",
        "/schedules",
        Some(json!({ "name": "nightly", "ingot": "echo", "cron": "* * * * *" })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "duplicate schedule name");

    let (st, b) = send_json(&app, "GET", "/schedules", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["id"] == id.as_str())
    );
    let (st, b) = send_json(&app, "GET", &format!("/schedules/{id}"), None).await;
    assert_eq!(st, StatusCode::OK);
    let got: Value = serde_json::from_slice(&b).unwrap();
    assert!(got["recent_runs"].is_array());
    let (st, _) = send_json(&app, "GET", "/schedules/nope", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, b) = send_json(
        &app,
        "PUT",
        &format!("/schedules/{id}"),
        Some(json!({ "cron": "0 0 * * *", "enabled": false })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let updated: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(updated["cron"], "0 0 * * *");
    assert_eq!(updated["enabled"], false);
    let (st, _) = send_json(
        &app,
        "PUT",
        "/schedules/nope",
        Some(json!({ "enabled": true })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, b) = send_json(&app, "POST", &format!("/schedules/{id}/trigger"), None).await;
    assert_eq!(st, StatusCode::OK);
    let run: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(run["status"], "success", "trigger run: {run}");
    let (st, _) = send_json(&app, "POST", "/schedules/nope/trigger", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, _) = send_json(&app, "DELETE", &format!("/schedules/{id}"), None).await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let (st, _) = send_json(&app, "GET", &format!("/schedules/{id}"), None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn grants_and_groups_routes_surface() {
    let app = test_router();
    create_echo(&app, "echo").await;
    let (st, _) = send_json(
        &app,
        "POST",
        "/workflows",
        Some(json!({ "name": "grantwf", "nodes": [{ "name": "n1", "ingot": "echo" }] })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, b) = send_json(
        &app,
        "POST",
        "/schedules",
        Some(json!({ "name": "grantsched", "ingot": "echo", "cron": "* * * * *" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sched_id = serde_json::from_slice::<Value>(&b).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    let (st, b) = send_json(
        &app,
        "POST",
        "/v1/workspaces",
        Some(json!({ "display": "g" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let ws_id = serde_json::from_slice::<Value>(&b).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Ingot grant CRUD (response is the grant itself).
    let (st, b) = send_json(
        &app,
        "POST",
        "/ingots/echo/grants",
        Some(json!({ "grantee_id": "bob", "role": "viewer" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let ingot_grant: Value = serde_json::from_slice(&b).unwrap();
    let ingot_grant_id = ingot_grant["id"].as_str().unwrap().to_string();
    assert_eq!(ingot_grant["grantee_id"], "bob");
    let (st, b) = send_json(&app, "GET", "/ingots/echo/grants", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|g| g["id"] == ingot_grant_id.as_str())
    );

    // Workflow grant derives ingot grants for referenced ingots.
    let (st, b) = send_json(
        &app,
        "POST",
        "/workflows/grantwf/grants",
        Some(json!({ "grantee_id": "bob", "role": "invoker" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "workflow grant: {b:?}");
    let wf_grant: Value = serde_json::from_slice(&b).unwrap();
    assert!(!wf_grant["derived"].as_array().unwrap().is_empty());
    let (st, b) = send_json(&app, "GET", "/workflows/grantwf/grants", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        !serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .is_empty()
    );

    // Schedule + workspace grants take the plain grant shape.
    for uri in [
        format!("/schedules/{sched_id}/grants"),
        format!("/v1/workspaces/{ws_id}/grants"),
    ] {
        let (st, _) = send_json(
            &app,
            "POST",
            &uri,
            Some(json!({ "grantee_id": "bob", "role": "editor" })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED, "{uri}");
        let (st, b) = send_json(&app, "GET", &uri, None).await;
        assert_eq!(st, StatusCode::OK, "{uri}");
        let grants: Value = serde_json::from_slice(&b).unwrap();
        assert!(
            grants
                .as_array()
                .unwrap()
                .iter()
                .any(|g| g["grantee_id"] == "bob"),
            "{uri}"
        );
    }

    // IDOR guard: an ingot grant cannot be deleted via the workflow route.
    let (st, _) = send_json(
        &app,
        "DELETE",
        &format!("/workflows/grantwf/grants/{ingot_grant_id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _) = send_json(
        &app,
        "DELETE",
        &format!("/ingots/echo/grants/{ingot_grant_id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let (st, _) = send_json(
        &app,
        "DELETE",
        &format!("/ingots/echo/grants/{ingot_grant_id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Groups and membership.
    let (st, b) = send_json(
        &app,
        "POST",
        "/groups",
        Some(json!({ "name": "devs", "description": "d" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let group: Value = serde_json::from_slice(&b).unwrap();
    let gid = group["id"].as_str().unwrap().to_string();
    assert!(!gid.is_empty());
    let (st, b) = send_json(&app, "GET", "/groups", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|g| g["id"] == gid.as_str())
    );
    let (st, _) = send_json(&app, "GET", &format!("/groups/{gid}"), None).await;
    assert_eq!(st, StatusCode::OK);
    let (st, b) = send_json(&app, "GET", &format!("/groups/{gid}/members"), None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .is_empty()
    );
    let (st, _) = send_json(
        &app,
        "POST",
        &format!("/groups/{gid}/members"),
        Some(json!({ "subject": "erin" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, b) = send_json(&app, "GET", &format!("/groups/{gid}/members"), None).await;
    assert_eq!(st, StatusCode::OK);
    let members: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(members.as_array().unwrap()[0]["subject"], "erin");
    let (st, _) = send_json(
        &app,
        "POST",
        "/groups/missing/members",
        Some(json!({ "subject": "erin" })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _) = send_json(&app, "DELETE", &format!("/groups/{gid}/members/erin"), None).await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let (st, b) = send_json(&app, "GET", &format!("/groups/{gid}/members"), None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .is_empty()
    );
    let (st, _) = send_json(&app, "DELETE", &format!("/groups/{gid}"), None).await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let (st, _) = send_json(&app, "GET", &format!("/groups/{gid}"), None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _) = send_json(&app, "GET", "/groups/missing", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn staging_v1_surface_and_publish_guards() {
    let app = test_router();
    let b64 = echo_b64();
    create_echo(&app, "echo").await;

    let (st, b) = send_json(
        &app,
        "POST",
        "/v1/workspaces",
        Some(json!({ "display": "dev" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let ws_id = serde_json::from_slice::<Value>(&b).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    let (st, b) = send_json(&app, "GET", &format!("/v1/workspaces/{ws_id}"), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["display"],
        "dev"
    );
    let (st, b) = send_json(
        &app,
        "PUT",
        &format!("/v1/workspaces/{ws_id}"),
        Some(json!({ "display": "renamed" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["display"],
        "renamed"
    );
    let (st, _) = send_json(
        &app,
        "PUT",
        "/v1/workspaces/nope",
        Some(json!({ "display": "x" })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Stage policies.
    let (st, b) = send_json(&app, "GET", "/v1/stages/prod", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["enable_cron"],
        true
    );
    let (st, _) = send_json(
        &app,
        "PUT",
        "/v1/stages/qa",
        Some(json!({
            "stage": "qa", "allowed_hosts": ["qa.test"], "kv_namespace": "qa-kv",
            "secrets_provider": "", "enable_cron": true
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, b) = send_json(&app, "GET", "/v1/stages/qa", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["kv_namespace"],
        "qa-kv"
    );

    // Stage-query validation.
    for uri in [
        "/v1/ingots?stage=weird",
        "/v1/ingots?stage=draft",
        "/v1/ingots?workspace=x",
    ] {
        let (st, _) = send_json(&app, "GET", uri, None).await;
        assert_eq!(st, StatusCode::BAD_REQUEST, "{uri}");
    }

    // Draft ingot CRUD + draft invoke.
    let draft_q = format!("stage=draft&workspace={ws_id}");
    let (st, _) = send_json(
        &app,
        "POST",
        &format!("/v1/ingots?{draft_q}"),
        Some(json!({ "name": "draft_echo", "wasm_base64": b64 })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, b) = send_json(&app, "GET", &format!("/v1/ingots?{draft_q}"), None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["name"] == "draft_echo")
    );
    let (st, b) = send_json(
        &app,
        "GET",
        &format!("/v1/ingots/draft_echo?{draft_q}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(serde_json::from_slice::<Value>(&b).unwrap()["version"], 1);
    let (st, b) = send_json(
        &app,
        "PUT",
        &format!("/v1/ingots/draft_echo?{draft_q}"),
        Some(json!({ "name": "draft_echo", "wasm_base64": b64 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(serde_json::from_slice::<Value>(&b).unwrap()["version"], 2);
    let (st, out) = send_json(
        &app,
        "POST",
        &format!("/v1/ingots/draft_echo/invoke?{draft_q}"),
        Some(json!({ "draft": true })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&out).unwrap()["draft"],
        true
    );

    // Draft workflow CRUD; draft execution is rejected.
    let (st, _) = send_json(
        &app,
        "POST",
        &format!("/v1/workflows?{draft_q}"),
        Some(json!({ "name": "dwf", "nodes": [{ "name": "n1", "ingot": "draft_echo" }] })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, b) = send_json(&app, "GET", &format!("/v1/workflows?{draft_q}"), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let (st, b) = send_json(&app, "GET", &format!("/v1/workflows/dwf?{draft_q}"), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(serde_json::from_slice::<Value>(&b).unwrap()["version"], 1);
    let (st, b) = send_json(
        &app,
        "PUT",
        &format!("/v1/workflows/dwf?{draft_q}"),
        Some(json!({
            "name": "dwf",
            "nodes": [{ "name": "n1", "ingot": "draft_echo" }, { "name": "n2", "ingot": "draft_echo" }],
            "edges": [{ "from": "n1", "to": "n2" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(serde_json::from_slice::<Value>(&b).unwrap()["version"], 2);
    let (st, _) = send_json(
        &app,
        "POST",
        &format!("/v1/workflows/dwf/run?{draft_q}"),
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "draft run unsupported");

    // Publish guards + rollback.
    let (st, b) = send_json(
        &app,
        "POST",
        "/v1/publish/preview",
        Some(json!({ "workspace": ws_id.as_str(), "workflow": "dwf" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let manifest: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(manifest["workflow_version"], 2);
    assert!(
        manifest["bundle_hash"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
    );
    let (st, _) = send_json(
        &app,
        "POST",
        "/v1/publish/preview",
        Some(json!({ "workspace": ws_id.as_str(), "workflow": "missing" })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _) = send_json(
        &app,
        "POST",
        "/v1/publish",
        Some(json!({ "workspace": ws_id.as_str(), "workflow": "dwf", "expect_target_version": 9 })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "stale expect_target_version");
    let (st, b) = send_json(
        &app,
        "POST",
        "/v1/publish",
        Some(json!({ "workspace": ws_id.as_str(), "workflow": "dwf" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "publish: {b:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["target_version"],
        1
    );
    let (st, b) = send_json(&app, "GET", "/v1/publishes?workflow=dwf", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let (st, b) = send_json(&app, "GET", "/v1/publishes", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["workflow"] == "dwf")
    );
    let (st, b) = send_json(
        &app,
        "POST",
        "/v1/rollback",
        Some(json!({ "workflow": "dwf", "to_version": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "rollback: {b:?}");
    let rolled: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(rolled["kind"], "rollback");
    assert_eq!(rolled["target_version"], 2);
    let (st, _) = send_json(
        &app,
        "POST",
        "/v1/rollback",
        Some(json!({ "workflow": "dwf", "to_version": 99 })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Draft deletes.
    let (st, _) = send_json(
        &app,
        "DELETE",
        &format!("/v1/workflows/dwf?{draft_q}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let (st, _) = send_json(
        &app,
        "DELETE",
        &format!("/v1/ingots/draft_echo?{draft_q}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let (st, _) = send_json(
        &app,
        "GET",
        &format!("/v1/ingots/draft_echo?{draft_q}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Prod v1 workflow CRUD + run.
    let (st, _) = send_json(
        &app,
        "POST",
        "/v1/workflows",
        Some(json!({ "name": "prodwf", "nodes": [{ "name": "n1", "ingot": "echo" }] })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, b) = send_json(&app, "GET", "/v1/workflows", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["name"] == "prodwf")
    );
    let (st, _) = send_json(&app, "GET", "/v1/workflows/prodwf", None).await;
    assert_eq!(st, StatusCode::OK);
    let (st, b) = send_json(
        &app,
        "PUT",
        "/v1/workflows/prodwf",
        Some(json!({
            "name": "ignored",
            "nodes": [{ "name": "n1", "ingot": "echo" }, { "name": "n2", "ingot": "echo" }],
            "edges": [{ "from": "n1", "to": "n2" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["name"],
        "prodwf"
    );
    let (st, b) = send_json(
        &app,
        "POST",
        "/v1/workflows/prodwf/run",
        Some(json!({ "x": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    let run_id = serde_json::from_slice::<Value>(&b).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        poll_run(&app, "prodwf", &run_id).await["status"],
        "completed"
    );
    let (st, _) = send_json(&app, "DELETE", "/v1/workflows/prodwf", None).await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let (st, _) = send_json(&app, "GET", "/v1/workflows/prodwf", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Prod v1 ingot read/invoke/delete surface. Creation via /v1/ingots is
    // draft-only (400 without stage=draft); prod ingots are created via /ingots.
    let (st, _) = send_json(
        &app,
        "POST",
        "/v1/ingots",
        Some(json!({ "name": "v1echo", "wasm_base64": b64 })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "v1 create requires draft stage"
    );
    create_echo(&app, "v1echo").await;
    let (st, _) = send_json(&app, "GET", "/v1/ingots/v1echo", None).await;
    assert_eq!(st, StatusCode::OK);
    let (st, out) = send_json(
        &app,
        "POST",
        "/v1/ingots/v1echo/invoke",
        Some(json!({ "v1": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(serde_json::from_slice::<Value>(&out).unwrap()["v1"], 1);
    // v1 PUT delegates to the draft-only create handler, so prod updates 400;
    // prod updates go through PUT /ingots/{name} (covered above).
    let (st, _) = send_json(
        &app,
        "PUT",
        "/v1/ingots/v1echo",
        Some(json!({ "name": "v1echo", "wasm_base64": b64 })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "v1 update is draft-only");
    let (st, _) = send_json(&app, "DELETE", "/v1/ingots/v1echo", None).await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let (st, _) = send_json(&app, "GET", "/v1/ingots/v1echo", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn workspace_api_surface() {
    let app = test_router();
    let (st, b) = send_json(
        &app,
        "POST",
        "/v1/projects",
        Some(json!({ "files": {
            "src/app.js": "export const x = 1;\n",
            "README.md": "# Hi\nsearchme\n"
        } })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let proj: Value = serde_json::from_slice(&b).unwrap();
    let pid = proj["id"].as_str().unwrap().to_string();

    let (st, _) = send_json(&app, "POST", "/v1/projects/nope/drafts", Some(json!({}))).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, b) = send_json(
        &app,
        "POST",
        &format!("/v1/projects/{pid}/drafts"),
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "draft: {b:?}");
    let draft: Value = serde_json::from_slice(&b).unwrap();
    let did = draft["id"].as_str().unwrap().to_string();
    let head = draft["head"].as_str().unwrap().to_string();

    let (st, b) = send_json(&app, "GET", &format!("/v1/drafts/{did}/files"), None).await;
    assert_eq!(st, StatusCode::OK);
    let page: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(page["files"].as_array().unwrap().len(), 2);
    let (st, _) = send_json(&app, "GET", "/v1/drafts/nope/files", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, b) = send_json(
        &app,
        "GET",
        &format!("/v1/drafts/{did}/files?limit=1"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let page1: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(page1["files"].as_array().unwrap().len(), 1);
    assert!(!page1["next_cursor"].as_str().unwrap_or("").is_empty());

    let (st, b) = send_json(
        &app,
        "GET",
        &format!("/v1/drafts/{did}/files/src/app.js"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&b).unwrap()["content"]
            .as_str()
            .unwrap()
            .contains("export const x")
    );
    let (st, _) = send_json(
        &app,
        "GET",
        &format!("/v1/drafts/{did}/files/nope.txt"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, b) = send_json(
        &app,
        "POST",
        &format!("/v1/drafts/{did}/search"),
        Some(json!({ "query": "searchme" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let hits: Value = serde_json::from_slice(&b).unwrap();
    assert!(
        hits["matches"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["path"] == "README.md")
    );

    // Patch: replace README, create a new file, then replay-safe second patch.
    let (st, b) = send_json(
        &app,
        "POST",
        &format!("/v1/drafts/{did}/patches"),
        Some(json!({
            "base_revision": head,
            "operations": [
                { "op": "replace", "path": "README.md", "content": "# Bye\npatched\n" },
                { "op": "create", "path": "src/new.js", "content": "export const y = 2;\n" }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "patch: {b:?}");
    let patched: Value = serde_json::from_slice(&b).unwrap();
    let new_head = patched["revision"].as_str().unwrap().to_string();
    let (st, b) = send_json(
        &app,
        "GET",
        &format!("/v1/drafts/{did}/files/README.md"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&b).unwrap()["content"]
            .as_str()
            .unwrap()
            .contains("patched")
    );
    // Stale base revision conflicts.
    let (st, _) = send_json(
        &app,
        "POST",
        &format!("/v1/drafts/{did}/patches"),
        Some(json!({
            "base_revision": head,
            "operations": [{ "op": "delete", "path": "src/new.js" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    // Delete op on the current head succeeds.
    let (st, _) = send_json(
        &app,
        "POST",
        &format!("/v1/drafts/{did}/patches"),
        Some(json!({
            "base_revision": new_head,
            "operations": [{ "op": "delete", "path": "src/new.js" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Verify + fetch job; preview from draft; publish draft.
    let (st, b) = send_json(
        &app,
        "POST",
        &format!("/v1/drafts/{did}/verifications"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let job: Value = serde_json::from_slice(&b).unwrap();
    let job_id = job["id"].as_str().unwrap().to_string();
    let (st, b) = send_json(&app, "GET", &format!("/v1/verifications/{job_id}"), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["draft_id"],
        did.as_str()
    );
    let (st, _) = send_json(&app, "GET", "/v1/verifications/nope", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, b) = send_json(&app, "POST", &format!("/v1/drafts/{did}/previews"), None).await;
    assert_eq!(st, StatusCode::OK, "draft preview: {b:?}");
    let preview: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(preview["app"], format!("draft-{did}"));
    let (st, b) = send_json(&app, "POST", &format!("/v1/drafts/{did}/publish"), None).await;
    assert_eq!(st, StatusCode::OK, "publish draft: {b:?}");
    assert!(
        serde_json::from_slice::<Value>(&b).unwrap()["head"]
            .as_str()
            .is_some()
    );

    // Workspace MCP tools.
    let (st, b) = send_json(
        &app,
        "POST",
        "/v1/workspace/mcp",
        Some(json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "ws mcp list: {b:?}");
    let listed: Value = serde_json::from_slice(&b).unwrap();
    assert!(listed["result"]["tools"].as_array().unwrap().len() >= 5);
    let (st, b) = send_json(
        &app,
        "POST",
        "/v1/workspace/mcp",
        Some(json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": { "name": "workspace_search", "arguments": { "draft": did, "query": "patched" } }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "ws mcp search: {b:?}");
}

#[tokio::test]
async fn preview_routes_surface() {
    let app = test_router();
    let (st, _) = send_json(
        &app,
        "PUT",
        "/preview/covapp",
        Some(json!({ "template": "<html>cov-hello</html>" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "put app");

    let (st, _) = send_json(&app, "GET", "/preview/covapp", None).await;
    assert_eq!(st, StatusCode::PERMANENT_REDIRECT);
    for uri in [
        "/preview/covapp/",
        "/preview/covapp/ssg",
        "/apps/covapp/anything",
    ] {
        let (st, b) = send_json(&app, "GET", uri, None).await;
        assert_eq!(st, StatusCode::OK, "{uri}");
        assert!(
            String::from_utf8_lossy(&b).contains("cov-hello"),
            "{uri} body"
        );
    }
    let (st, _) = send_json(&app, "GET", "/preview/missingapp/", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, b) = send_json(
        &app,
        "POST",
        "/preview/covapp/source/src/app.js",
        Some(json!("export const x = 1;")),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "post source: {b:?}");
    let (st, b) = send_json(
        &app,
        "POST",
        "/preview/covapp/revision",
        Some(json!({ "files": { "src/b.js": "export const y = 2;" } })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "post revision: {b:?}");
    assert_eq!(serde_json::from_slice::<Value>(&b).unwrap()["updated"], 1);
    let (st, b) = send_json(&app, "GET", "/preview/covapp/module/src/b.js", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(String::from_utf8_lossy(&b).contains("export const y"));

    let (st, _) = send_json(
        &app,
        "POST",
        "/preview/covapp/client-error",
        Some(json!({ "message": "boom", "at": "2026-01-01T00:00:00Z" })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let (st, b) = send_json(&app, "GET", "/preview/covapp/errors", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(String::from_utf8_lossy(&b).contains("boom"));

    let (st, _) = send_json(
        &app,
        "POST",
        "/preview/covapp/module-status",
        Some(json!({
            "module_id": "src/app.js", "status": "ok",
            "reported_at": "2026-01-01T00:00:00Z"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let (st, b) = send_json(&app, "GET", "/preview/covapp/module-status", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let (st, _) = send_json(&app, "GET", "/preview/covapp/vendor/nope.js", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _) = send_json(&app, "GET", "/preview/covapp/fonts/nope.woff2", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, b) = send_json(&app, "POST", "/preview/covapp/publish", Some(json!({}))).await;
    assert_eq!(st, StatusCode::OK, "preview publish: {b:?}");
    let published: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(published["version"], 1);
    let bundle_hash = published["bundle_hash"].as_str().unwrap().to_string();
    let (st, b) = send_json(&app, "GET", "/preview/covapp/publishes", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let (st, b) = send_json(
        &app,
        "GET",
        &format!("/preview/covapp/snapshot/{bundle_hash}/src/b.js"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "snapshot asset");
    assert!(String::from_utf8_lossy(&b).contains("export const y"));

    let (st, b) = send_json(
        &app,
        "POST",
        "/preview/covapp/rollback",
        Some(json!({ "to_version": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let rolled: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(rolled["kind"], "rollback");
    assert_eq!(rolled["version"], 2);
    let (st, _) = send_json(
        &app,
        "POST",
        "/preview/covapp/rollback",
        Some(json!({ "to_version": 99 })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, b) = send_json(&app, "GET", "/preview/covapp/_lifecycle/status", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["app"],
        "covapp"
    );
    let (st, _) = send_json(&app, "POST", "/preview/covapp/_lifecycle/plan", None).await;
    assert_eq!(st, StatusCode::OK);
    let (st, b) = send_json(&app, "GET", "/preview/covapp/_lifecycle/versions", None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn workflow_catalog_and_run_lifecycle_surface() {
    let app = test_router();
    create_echo(&app, "echo").await;
    let (st, _) = send_json(
        &app,
        "POST",
        "/workflows",
        Some(json!({
            "name": "life",
            "nodes": [{ "name": "a", "ingot": "echo" }, { "name": "b", "ingot": "echo" }],
            "edges": [{ "from": "a", "to": "b" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, b) = send_json(
        &app,
        "POST",
        "/workflows/life/run?wait=true",
        Some(json!({ "n": 7 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let waited: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(waited["status"], "completed");
    let run_id = waited["id"].as_str().unwrap().to_string();

    let (st, b) = send_json(&app, "GET", "/workflows/life/runs", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["id"] == run_id.as_str())
    );
    let (st, _) = send_json(
        &app,
        "GET",
        &format!("/workflows/other/runs/{run_id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "run belongs to another workflow");
    let (st, _) = send_json(&app, "GET", "/workflows/life/runs/nope", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, b) = send_json(
        &app,
        "GET",
        &format!("/workflows/life/runs/{run_id}/snapshots"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "snapshots: {b:?}");
    let snaps: Value = serde_json::from_slice(&b).unwrap();
    assert!(!snaps.as_array().unwrap().is_empty());
    let snap_id = snaps.as_array().unwrap()[0]["snapshot_id"]
        .as_str()
        .unwrap()
        .to_string();
    let (st, b) = send_json(
        &app,
        "GET",
        &format!("/workflows/life/runs/{run_id}/snapshots/{snap_id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["run"]["id"],
        run_id.as_str()
    );
    let (st, _) = send_json(
        &app,
        "GET",
        &format!("/workflows/life/runs/{run_id}/snapshots/nope"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Steering endpoints on a completed run and on a missing run.
    for action in ["pause", "resume", "cancel"] {
        let (st, _) = send_json(
            &app,
            "POST",
            &format!("/workflows/life/runs/{run_id}/{action}"),
            None,
        )
        .await;
        assert_ne!(st, StatusCode::NOT_FOUND, "{action} on completed run");
        let (st, _) = send_json(
            &app,
            "POST",
            &format!("/workflows/life/runs/nope/{action}"),
            None,
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND, "{action} on missing run");
    }

    // Fork creates a new run that completes independently.
    let (st, b) = send_json(
        &app,
        "POST",
        &format!("/workflows/life/runs/{run_id}/fork"),
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "fork: {b:?}");
    let forked: Value = serde_json::from_slice(&b).unwrap();
    let fork_id = forked["id"].as_str().unwrap().to_string();
    assert_ne!(fork_id, run_id);
    assert_eq!(
        poll_run(&app, "life", &fork_id).await["status"],
        "completed"
    );
    let (st, _) = send_json(
        &app,
        "POST",
        "/workflows/life/runs/nope/fork",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Versioned catalog: workflows, versions, modules, module versions, runs.
    let (st, _) = send_json(
        &app,
        "POST",
        "/v1/foundry/workflows",
        Some(json!(["not-an-object"])),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "non-object catalog body");
    let (st, b) = send_json(
        &app,
        "POST",
        "/v1/foundry/workflows",
        Some(json!({ "name": "catwf", "description": "catalog wf" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let cat: Value = serde_json::from_slice(&b).unwrap();
    let cat_id = cat["id"].as_str().unwrap().to_string();
    assert!(cat_id.starts_with("wf_"));
    let (st, b) = send_json(&app, "GET", "/v1/foundry/workflows", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["id"] == cat_id.as_str())
    );
    let (st, _) = send_json(
        &app,
        "GET",
        &format!("/v1/foundry/workflows/{cat_id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = send_json(&app, "GET", "/v1/foundry/workflows/wf_missing", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // A runtime workflow with the catalog name must exist to bind versions.
    let (st, _) = send_json(
        &app,
        "POST",
        "/workflows",
        Some(json!({ "name": "catwf", "nodes": [{ "name": "n1", "ingot": "echo" }] })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, b) = send_json(
        &app,
        "POST",
        &format!("/v1/foundry/workflows/{cat_id}/versions"),
        Some(json!({ "workflow_name": "catwf", "revision": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "wf version: {b:?}");
    let ver1: Value = serde_json::from_slice(&b).unwrap();
    let ver1_id = ver1["id"].as_str().unwrap().to_string();
    assert!(ver1_id.starts_with("wfv_"));
    // workflow_name falls back to the parent catalog entry's name.
    let (st, _) = send_json(
        &app,
        "POST",
        &format!("/v1/foundry/workflows/{cat_id}/versions"),
        Some(json!({ "revision": 2 })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let (st, _) = send_json(
        &app,
        "POST",
        "/v1/foundry/workflows/wf_missing/versions",
        Some(json!({ "workflow_name": "catwf" })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, b) = send_json(
        &app,
        "GET",
        &format!("/v1/foundry/workflows/{cat_id}/versions"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let (st, _) = send_json(
        &app,
        "GET",
        &format!("/v1/foundry/workflow-versions/{ver1_id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = send_json(
        &app,
        "GET",
        "/v1/foundry/workflow-versions/wfv_missing",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, b) = send_json(
        &app,
        "POST",
        &format!("/v1/foundry/workflow-versions/{ver1_id}/runs"),
        Some(json!({ "x": 3 })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "catalog run: {b:?}");
    let cat_run: Value = serde_json::from_slice(&b).unwrap();
    let cat_run_id = cat_run["id"].as_str().unwrap().to_string();
    let (st, b) = send_json(&app, "GET", &format!("/v1/foundry/runs/{cat_run_id}"), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b).unwrap()["workflow"],
        "catwf"
    );
    let (st, _) = send_json(
        &app,
        "POST",
        "/v1/foundry/workflow-versions/wfv_missing/runs",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Modules catalog.
    let (st, b) = send_json(
        &app,
        "POST",
        "/v1/foundry/modules",
        Some(json!({ "name": "m1" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let module: Value = serde_json::from_slice(&b).unwrap();
    let mod_id = module["id"].as_str().unwrap().to_string();
    assert!(mod_id.starts_with("mod_"));
    let (st, b) = send_json(&app, "GET", "/v1/foundry/modules", None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["id"] == mod_id.as_str())
    );
    let (st, _) = send_json(&app, "GET", &format!("/v1/foundry/modules/{mod_id}"), None).await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = send_json(&app, "GET", "/v1/foundry/modules/mod_missing", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, b) = send_json(
        &app,
        "POST",
        &format!("/v1/foundry/modules/{mod_id}/versions"),
        Some(json!({ "source": "export {}" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "module version: {b:?}");
    let mver: Value = serde_json::from_slice(&b).unwrap();
    let mver_id = mver["id"].as_str().unwrap().to_string();
    assert!(mver_id.starts_with("modv_"));
    let (st, b) = send_json(
        &app,
        "GET",
        &format!("/v1/foundry/modules/{mod_id}/versions"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&b)
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let (st, _) = send_json(
        &app,
        "GET",
        &format!("/v1/foundry/module-versions/{mver_id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let (st, _) = send_json(
        &app,
        "GET",
        "/v1/foundry/module-versions/modv_missing",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    let (st, _) = send_json(
        &app,
        "POST",
        "/v1/foundry/modules/mod_missing/versions",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn probe_router_and_misc_routes() {
    let app = test_router();
    let (st, b) = send_json(&app, "GET", "/metrics", None).await;
    assert_eq!(st, StatusCode::OK);
    let text = String::from_utf8_lossy(&b);
    assert!(text.contains("foundry_ingots"), "metrics body: {text}");
    assert!(text.contains("foundry_run_in_flight"));
    let (st, b) = send_json(&app, "GET", "/host-fns", None).await;
    assert_eq!(st, StatusCode::OK);
    let fns: Value = serde_json::from_slice(&b).unwrap();
    assert_eq!(fns.as_array().unwrap().len(), 6);
    assert!(
        fns.as_array()
            .unwrap()
            .iter()
            .any(|f| f["name"] == "kv_set")
    );
    for uri in ["/livez", "/healthz", "/readyz"] {
        let (st, _) = send_json(&app, "GET", uri, None).await;
        assert_eq!(st, StatusCode::OK, "{uri}");
    }

    // Probe-only router exposes just health surfaces.
    let store = Arc::new(MemoryStore::new());
    let registry = Arc::new(IngotRegistry::new());
    let engine = Arc::new(Engine::new().unwrap());
    let workflows = WorkflowEngine::new(
        engine.clone(),
        registry.clone(),
        Some(store.clone()),
        "probe-pod".into(),
    );
    let scheduler = Scheduler::new(registry.clone(), engine.clone(), Some(store.clone()), false);
    let state = GatewayState::new(
        registry,
        engine,
        scheduler,
        workflows,
        store,
        PreviewManager::new(String::new()),
        Some(Arc::new(WorkspaceStore::new())),
        Some(Arc::new(DisabledVerifier)),
        false,
    );
    let probe = foundry_gateway::probe_router(state);
    for uri in ["/healthz", "/livez", "/readyz", "/metrics"] {
        let (st, _) = send_json(&probe, "GET", uri, None).await;
        assert_eq!(st, StatusCode::OK, "probe {uri}");
    }
    let (st, _) = send_json(&probe, "GET", "/ingots", None).await;
    assert_eq!(st, StatusCode::NOT_FOUND, "probe router has no API routes");
}
