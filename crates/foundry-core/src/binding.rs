use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Duration;

use async_trait::async_trait;
use regex::Regex;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::error::{FoundryError, Result};

pub const ERR_DISABLED: &str = "bindings_disabled";
pub const ERR_NOT_GRANTED: &str = "binding_not_granted";
pub const ERR_UNKNOWN: &str = "unknown_binding";
pub const ERR_INVALID_REQUEST: &str = "invalid_request";
pub const ERR_RESPONSE_TOO_BIG: &str = "response_too_large";
pub const ERR_TRANSPORT: &str = "transport_error";
pub const ERR_CREDENTIALS: &str = "credentials_unavailable";
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 4 << 20;

fn name_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[a-z][a-z0-9_-]{0,31}$").expect("valid regex"))
}

pub fn valid_name(name: &str) -> bool {
    name_regex().is_match(name)
}

pub fn validate_names(names: &[String]) -> Result<()> {
    let mut seen = HashSet::with_capacity(names.len());
    for n in names {
        if !valid_name(n) {
            return Err(FoundryError::BadRequest(format!(
                "bindings: {n:?} is not a valid binding name"
            )));
        }
        if !seen.insert(n.as_str()) {
            return Err(FoundryError::BadRequest(format!(
                "bindings: {n:?} is listed twice"
            )));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BindingRequest {
    #[serde(default)]
    pub method: String,
    pub path: String,
    #[serde(default)]
    pub body: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BindingEnvelope {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl BindingEnvelope {
    pub fn failure_bytes(code: &str, message: impl Into<String>) -> Vec<u8> {
        serde_json::to_vec(&Self {
            status: None,
            body: None,
            error: Some(code.to_string()),
            message: Some(message.into()),
        })
        .unwrap_or_default()
    }

    pub fn success_bytes(status: u16, body: String) -> Vec<u8> {
        serde_json::to_vec(&Self {
            status: Some(status),
            body: Some(body),
            error: None,
            message: None,
        })
        .unwrap_or_default()
    }
}

#[derive(Debug, Clone, Default)]
pub struct BindingCaller {
    /// Authenticated subject for custom resolvers. HTTP bindings never forward user credentials.
    pub subject: Option<String>,
}

#[async_trait]
pub trait BindingResolver: Send + Sync {
    async fn call(&self, caller: &BindingCaller, name: &str, raw_req: &[u8]) -> Vec<u8>;
    fn names(&self) -> Vec<String>;
}

pub fn parse_targets(raw: &str) -> Result<HashMap<String, Url>> {
    let mut targets = HashMap::new();
    for pair in raw.split(',') {
        let pair = pair.trim();
        if pair.is_empty() {
            continue;
        }
        let Some((name, raw_url)) = pair.split_once('=') else {
            return Err(FoundryError::BadRequest(format!(
                "FOUNDRY_BINDINGS: entry {pair:?} is not name=url"
            )));
        };
        let name = name.trim();
        if !valid_name(name) {
            return Err(FoundryError::BadRequest(format!(
                "FOUNDRY_BINDINGS: invalid binding name {name:?}"
            )));
        }
        if targets.contains_key(name) {
            return Err(FoundryError::BadRequest(format!(
                "FOUNDRY_BINDINGS: binding {name:?} is listed twice"
            )));
        }
        let trimmed = raw_url.trim().trim_end_matches('/');
        let u = Url::parse(trimmed).map_err(|_| {
            FoundryError::BadRequest(format!(
                "FOUNDRY_BINDINGS: binding {name:?} needs an absolute http(s) URL"
            ))
        })?;
        if (u.scheme() != "http" && u.scheme() != "https") || u.host_str().is_none() {
            return Err(FoundryError::BadRequest(format!(
                "FOUNDRY_BINDINGS: binding {name:?} needs an absolute http(s) URL"
            )));
        }
        if !u.username().is_empty() || u.password().is_some() {
            return Err(FoundryError::BadRequest(format!(
                "FOUNDRY_BINDINGS: binding {name:?} must not carry credentials in its URL"
            )));
        }
        if u.query().is_some() || u.fragment().is_some() {
            return Err(FoundryError::BadRequest(format!(
                "FOUNDRY_BINDINGS: binding {name:?} must not carry a query or fragment"
            )));
        }
        targets.insert(name.to_string(), u);
    }
    Ok(targets)
}

pub fn resolve_path(base: &Url, path: &str) -> std::result::Result<Url, String> {
    if path.chars().any(|c| c.is_control()) {
        return Err("path must not contain control characters".into());
    }
    if !path.starts_with('/') || path.starts_with("//") {
        return Err("path must start with a single \"/\"".into());
    }
    if path.contains('\\') || path.contains('#') {
        return Err("path must not contain \"\\\" or \"#\"".into());
    }
    let (path_part, query) = match path.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (path, None),
    };
    let lower = path_part.to_ascii_lowercase();
    if lower.contains("%2f") || lower.contains("%2e") || lower.contains("%5c") {
        return Err("path must not contain encoded slashes or dots".into());
    }
    for seg in path_part.split('/') {
        if seg == "." || seg == ".." {
            return Err("path must not contain dot segments".into());
        }
    }
    let mut u = base.clone();
    let joined = format!("{}{}", base.path().trim_end_matches('/'), path_part);
    u.set_path(&joined);
    u.set_query(query);
    Ok(u)
}

pub struct HttpBindingResolver {
    targets: HashMap<String, Url>,
    token_file: Option<PathBuf>,
    client: reqwest::Client,
    max_bytes: usize,
}

impl HttpBindingResolver {
    pub fn new(
        targets: HashMap<String, Url>,
        token_file: Option<PathBuf>,
        timeout: Duration,
        max_bytes: usize,
    ) -> Result<Self> {
        if targets.is_empty() {
            return Err(FoundryError::BadRequest(
                "bindings: no targets configured".into(),
            ));
        }
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| FoundryError::Internal(format!("build binding client: {e}")))?;
        Ok(Self {
            targets,
            token_file,
            client,
            max_bytes: if max_bytes == 0 {
                DEFAULT_MAX_RESPONSE_BYTES
            } else {
                max_bytes
            },
        })
    }
}

#[async_trait]
impl BindingResolver for HttpBindingResolver {
    fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.targets.keys().cloned().collect();
        names.sort();
        names
    }

    async fn call(&self, _caller: &BindingCaller, name: &str, raw_req: &[u8]) -> Vec<u8> {
        let Some(base) = self.targets.get(name) else {
            return BindingEnvelope::failure_bytes(
                ERR_UNKNOWN,
                format!("binding {name:?} is not configured"),
            );
        };
        let req: BindingRequest = match serde_json::from_slice(raw_req) {
            Ok(r) => r,
            Err(_) => {
                return BindingEnvelope::failure_bytes(
                    ERR_INVALID_REQUEST,
                    "request is not a JSON {method?, path, body?} object",
                );
            }
        };
        let target = match resolve_path(base, &req.path) {
            Ok(u) => u,
            Err(msg) => return BindingEnvelope::failure_bytes(ERR_INVALID_REQUEST, msg),
        };
        let method_str = if req.method.trim().is_empty() {
            "POST".to_string()
        } else {
            req.method.trim().to_ascii_uppercase()
        };
        let method = match method_str.as_str() {
            "GET" => Method::GET,
            "POST" => Method::POST,
            "PUT" => Method::PUT,
            "PATCH" => Method::PATCH,
            "DELETE" => Method::DELETE,
            _ => {
                return BindingEnvelope::failure_bytes(
                    ERR_INVALID_REQUEST,
                    format!("method {method_str:?} is not allowed"),
                );
            }
        };

        let mut builder = self
            .client
            .request(method, target)
            .header("Accept", "application/json");
        if let Some(body) = req.body
            && !body.is_null()
        {
            builder = builder.json(&body);
        }
        if let Some(tf) = &self.token_file {
            match tokio::fs::read_to_string(tf).await {
                Ok(tok) => {
                    builder = builder.bearer_auth(tok.trim());
                }
                Err(_) => {
                    return BindingEnvelope::failure_bytes(
                        ERR_CREDENTIALS,
                        "the binding token could not be read",
                    );
                }
            }
        }

        let mut resp = match builder.send().await {
            Ok(r) => r,
            Err(_) => {
                return BindingEnvelope::failure_bytes(
                    ERR_TRANSPORT,
                    format!("binding {name:?} did not answer"),
                );
            }
        };
        let status = resp.status().as_u16();
        let mut bytes = Vec::new();
        loop {
            match resp.chunk().await {
                Ok(Some(chunk)) => {
                    if bytes.len().saturating_add(chunk.len()) > self.max_bytes {
                        return BindingEnvelope::failure_bytes(
                            ERR_RESPONSE_TOO_BIG,
                            format!(
                                "binding {name:?} answered more than {} bytes",
                                self.max_bytes
                            ),
                        );
                    }
                    bytes.extend_from_slice(&chunk);
                }
                Ok(None) => break,
                Err(_) => {
                    return BindingEnvelope::failure_bytes(
                        ERR_TRANSPORT,
                        format!("binding {name:?} response could not be read"),
                    );
                }
            }
        }
        BindingEnvelope::success_bytes(status, String::from_utf8_lossy(&bytes).into_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_safety() {
        let base = Url::parse("https://api.example.test/service").unwrap();
        assert_eq!(
            resolve_path(&base, "/v1/items?limit=70").unwrap().as_str(),
            "https://api.example.test/service/v1/items?limit=70"
        );
        assert!(resolve_path(&base, "//evil.com/x").is_err());
        assert!(resolve_path(&base, "/../secret").is_err());
        assert!(resolve_path(&base, "/%2e%2e/secret").is_err());
        assert!(resolve_path(&base, "/.\n./secret").is_err());
        assert!(resolve_path(&base, "/a\tb").is_err());
        assert!(resolve_path(&base, "/a\rb").is_err());
    }

    #[test]
    fn name_validation() {
        for ok in ["a", "billing-api", "svc_2", "a-b_c9"] {
            assert!(valid_name(ok), "{ok}");
        }
        for bad in [
            "",
            "A",
            "1abc",
            "-lead",
            "has space",
            "a.b",
            &"a".repeat(33),
        ] {
            assert!(!valid_name(bad), "{bad}");
        }
        validate_names(&["a".into(), "b".into()]).unwrap();
        assert!(validate_names(&["a".into(), "a".into()]).is_err());
        assert!(validate_names(&["Bad".into()]).is_err());
    }

    #[test]
    fn parse_targets_accepts_and_rejects() {
        let targets =
            parse_targets(" api = https://api.example.test/v1/ , db=http://127.0.0.1:9 ").unwrap();
        assert_eq!(targets.len(), 2);
        assert_eq!(targets["api"].as_str(), "https://api.example.test/v1");
        assert!(parse_targets("").unwrap().is_empty());
        assert!(parse_targets(" , ,").unwrap().is_empty());
        for bad in [
            "noequals",
            "Bad=https://x.test",
            "api=https://x.test,api=https://y.test",
            "api=ftp://x.test",
            "api=/relative",
            "api=https://user@x.test",
            "api=https://user:pw@x.test",
            "api=https://x.test/?q=1",
            "api=https://x.test/#frag",
        ] {
            assert!(parse_targets(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn resolve_path_rejects_traversal_variants() {
        let base = Url::parse("https://api.example.test/service/").unwrap();
        assert!(resolve_path(&base, "no-leading-slash").is_err());
        assert!(resolve_path(&base, "/a/./b").is_err());
        assert!(resolve_path(&base, "/a\\b").is_err());
        assert!(resolve_path(&base, "/a#b").is_err());
        assert!(resolve_path(&base, "/%2Fevil").is_err());
        assert!(resolve_path(&base, "/%5cevil").is_err());
        assert_eq!(
            resolve_path(&base, "/").unwrap().as_str(),
            "https://api.example.test/service/"
        );
    }

    #[test]
    fn envelope_roundtrip() {
        let ok: serde_json::Value =
            serde_json::from_slice(&BindingEnvelope::success_bytes(201, "hi".into())).unwrap();
        assert_eq!(ok, serde_json::json!({"status": 201, "body": "hi"}));
        let fail: serde_json::Value =
            serde_json::from_slice(&BindingEnvelope::failure_bytes(ERR_UNKNOWN, "nope")).unwrap();
        assert_eq!(
            fail,
            serde_json::json!({"error": ERR_UNKNOWN, "message": "nope"})
        );
    }

    #[tokio::test]
    async fn resolver_rejects_empty_targets_and_short_circuits_bad_calls() {
        assert!(HttpBindingResolver::new(HashMap::new(), None, Duration::from_secs(1), 0).is_err());
        let targets = parse_targets("api=https://api.example.test").unwrap();
        let resolver = HttpBindingResolver::new(targets, None, Duration::from_secs(1), 0).unwrap();
        assert_eq!(resolver.names(), vec!["api".to_string()]);
        let caller = BindingCaller::default();
        let decode = |bytes: Vec<u8>| serde_json::from_slice::<serde_json::Value>(&bytes).unwrap();

        let unknown = decode(resolver.call(&caller, "nope", b"{}").await);
        assert_eq!(unknown["error"], ERR_UNKNOWN);
        let bad_json = decode(resolver.call(&caller, "api", b"not-json").await);
        assert_eq!(bad_json["error"], ERR_INVALID_REQUEST);
        let bad_path = decode(
            resolver
                .call(&caller, "api", br#"{"path":"//evil.test/x"}"#)
                .await,
        );
        assert_eq!(bad_path["error"], ERR_INVALID_REQUEST);
        let bad_method = decode(
            resolver
                .call(&caller, "api", br#"{"method":"TRACE","path":"/x"}"#)
                .await,
        );
        assert_eq!(bad_method["error"], ERR_INVALID_REQUEST);
    }

    #[tokio::test]
    async fn resolver_reports_unreadable_token_file() {
        let targets = parse_targets("api=https://api.example.test").unwrap();
        let resolver = HttpBindingResolver::new(
            targets,
            Some(PathBuf::from("/nonexistent/foundry-binding-token")),
            Duration::from_secs(1),
            1024,
        )
        .unwrap();
        let out = resolver
            .call(
                &BindingCaller::default(),
                "api",
                br#"{"method":"GET","path":"/x"}"#,
            )
            .await;
        let v: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(v["error"], ERR_CREDENTIALS);
    }
}
