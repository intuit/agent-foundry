use std::sync::{Arc, Mutex};

use golem_core::capabilities::Registry;
use golem_core::types::{
    AppId, BlockIndex, Class, EffectId, EffectPath, EpochId, FlowLabel, Initiator, Outcome, Seq,
    SessionId, SubjectId, TenantId, Trust, TrustedScope,
};
use golem_mcp::bridge::Bridge;
use golem_mcp::client::{Post, Response};
use serde_json::json;

struct RecordingPost {
    methods: Mutex<Vec<String>>,
    headers: Mutex<Vec<(String, String)>>,
    code: u16,
    body: String,
}

impl RecordingPost {
    fn methods(&self) -> Vec<String> {
        self.methods.lock().unwrap().clone()
    }

    fn headers(&self) -> Vec<(String, String)> {
        self.headers.lock().unwrap().clone()
    }
}

impl Post for RecordingPost {
    fn post(
        &self,
        _url: &str,
        body: &str,
        headers: &[(&str, String)],
        _carry: Option<&str>,
        _timeout: std::time::Duration,
    ) -> anyhow::Result<Response> {
        let message: serde_json::Value = serde_json::from_str(body)?;
        self.methods
            .lock()
            .unwrap()
            .push(message["method"].as_str().unwrap_or_default().to_string());
        self.headers.lock().unwrap().extend(
            headers
                .iter()
                .map(|(name, value)| ((*name).to_string(), value.clone())),
        );
        Ok(Response {
            code: self.code,
            retry_after: None,
            body: self.body.clone(),
            content_type: Some("application/json".into()),
            carried_header: None,
        })
    }
}

impl Default for RecordingPost {
    fn default() -> Self {
        Self {
            methods: Mutex::new(Vec::new()),
            headers: Mutex::new(Vec::new()),
            code: 401,
            body: "SECRET_RESPONSE_BODY".into(),
        }
    }
}

fn built(post: Arc<dyn Post>) -> Bridge {
    golem_foundry::bridge("https://foundry.test/mcp", post, |_| {
        Some("test-token".to_string())
    })
    .expect("bridge config loads")
}

fn scope(with_app: bool) -> TrustedScope {
    let scope = TrustedScope::resolve(
        TenantId::from_raw(7),
        SubjectId::from_raw(8),
        SessionId::from_raw(9),
        Vec::new(),
        0,
    );
    if with_app {
        scope.with_app(AppId::parse("shop").unwrap())
    } else {
        scope
    }
}

fn request(capability: golem_core::types::CapabilityId) -> golem_core::types::DispatchRequest {
    golem_core::types::DispatchRequest {
        effect: EffectId::new(
            SessionId::from_raw(9),
            EpochId::INITIAL,
            Seq::from_raw(3),
            EffectPath::root(0),
        ),
        capability,
        args: json!({}),
        initiator_is_model: true,
        nested: false,
        pc_label: FlowLabel::operational_trusted(),
        arg_label: FlowLabel::operational_trusted(),
        classification_ceiling: Class::Operational,
        mutating: false,
        block: BlockIndex::from_raw(4),
    }
}

fn register(name: &str) -> (Registry, golem_core::types::CapabilityId) {
    let tool = built(Arc::new(RecordingPost::default()))
        .tools()
        .into_iter()
        .find(|tool| tool.id().as_str() == name)
        .unwrap_or_else(|| panic!("missing tool {name}"));
    let id = tool.id();
    let mut registry = Registry::new();
    registry.register(tool.decl.clone()).expect("register tool");
    (registry, id)
}

#[test]
fn offers_the_three_publish_tools_without_discovery() {
    let post = Arc::new(RecordingPost::default());
    let bridge = built(post.clone());
    let mut names: Vec<_> = bridge
        .tools()
        .iter()
        .map(|tool| tool.id().as_str().to_string())
        .collect();
    names.sort();
    assert_eq!(
        names,
        ["preview_publish", "preview_publishes", "preview_rollback"]
    );

    bridge.refresh();
    assert!(
        post.methods().is_empty(),
        "refresh unexpectedly made HTTP requests"
    );
}

#[test]
fn model_is_not_offered_the_bound_app() {
    for tool in built(Arc::new(RecordingPost::default())).tools() {
        let parameters = tool.spec.parameters.to_string();
        assert!(!parameters.contains("\"app\""), "{parameters}");
    }
}

#[test]
fn preview_publish_is_principal_mutating_and_untrusted_by_default() {
    let (registry, id) = register("preview_publish");
    let decl = registry.get(id).expect("registered");
    assert_eq!(decl.initiator, Initiator::Principal);
    assert!(decl.mutating);
    assert_eq!(decl.trust, Trust::Untrusted);
}

#[test]
fn preview_rollback_is_principal_mutating_and_untrusted_by_default() {
    let (registry, id) = register("preview_rollback");
    let decl = registry.get(id).expect("registered");
    assert_eq!(decl.initiator, Initiator::Principal);
    assert!(decl.mutating);
    assert_eq!(decl.trust, Trust::Untrusted);
}

#[test]
fn preview_publishes_is_either_read_only_and_untrusted_by_default() {
    let (registry, id) = register("preview_publishes");
    let decl = registry.get(id).expect("registered");
    assert_eq!(decl.initiator, Initiator::Either);
    assert!(!decl.mutating);
    assert_eq!(decl.trust, Trust::Untrusted);
}

#[test]
fn rejects_remote_plaintext_http_url() {
    let error = golem_foundry::bridge(
        "http://foundry.test/mcp",
        Arc::new(RecordingPost::default()),
        |_| Some("test-token".to_string()),
    )
    .err()
    .expect("remote plaintext HTTP must be rejected");
    assert_eq!(
        error.to_string(),
        "expected an HTTPS or loopback MCP URL without credentials, query or fragment"
    );
}

#[test]
fn preview_publishes_sends_bearer_and_hides_401_body() {
    let post = Arc::new(RecordingPost::default());
    let tool = built(post.clone())
        .tools()
        .into_iter()
        .find(|tool| tool.id().as_str() == "preview_publishes")
        .expect("preview_publishes tool");
    let result = tool.call(&request(tool.id()), &scope(true));

    assert_eq!(result.outcome, Outcome::Failed);
    assert!(!result
        .payload
        .as_text()
        .unwrap()
        .contains("SECRET_RESPONSE_BODY"));
    assert!(post
        .headers()
        .iter()
        .any(|(name, value)| name.eq_ignore_ascii_case("authorization")
            && value == "Bearer test-token"));
}

#[test]
fn missing_app_fails_without_http() {
    let post = Arc::new(RecordingPost::default());
    let tool = built(post.clone())
        .tools()
        .into_iter()
        .find(|tool| tool.id().as_str() == "preview_publishes")
        .expect("preview_publishes tool");
    let result = tool.call(&request(tool.id()), &scope(false));
    assert_eq!(result.outcome, Outcome::Failed);
    assert!(post.methods().is_empty());
}

#[test]
fn missing_credential_fails_without_http() {
    let post = Arc::new(RecordingPost::default());
    let bridge = golem_foundry::bridge("https://foundry.test/mcp", post.clone(), |_| None)
        .expect("bridge config loads");
    let tool = bridge
        .tools()
        .into_iter()
        .find(|tool| tool.id().as_str() == "preview_publishes")
        .expect("preview_publishes tool");
    let result = tool.call(&request(tool.id()), &scope(true));
    assert_eq!(result.outcome, Outcome::Failed);
    assert!(post.methods().is_empty());
}
