use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, TimeZone, Utc};
use foundry_core::{FoundryError, Result};
use http::HeaderMap;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const SYSTEM_SUBJECT: &str = "local-dev";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionScope {
    pub app: String,
    pub session_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Identity {
    pub subject: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub display_name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub email: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub claim_groups: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issued_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub raw_claims: HashMap<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionScope>,
    /// True ONLY for identities synthesized by `DisabledVerifier`. Never serialized or
    /// set from verified JWT claims / proxy headers so a caller with `sub = "local-dev"`
    /// cannot bypass ACL checks.
    #[serde(skip)]
    pub is_system: bool,
}

impl Identity {
    pub fn system() -> Self {
        Self {
            subject: SYSTEM_SUBJECT.to_string(),
            display_name: "Local Dev".to_string(),
            email: String::new(),
            claim_groups: Vec::new(),
            issued_at: None,
            expires_at: None,
            raw_claims: HashMap::new(),
            session: None,
            is_system: true,
        }
    }

    pub fn user(subject: impl Into<String>) -> Self {
        Self {
            subject: subject.into(),
            display_name: String::new(),
            email: String::new(),
            claim_groups: Vec::new(),
            issued_at: None,
            expires_at: None,
            raw_claims: HashMap::new(),
            session: None,
            is_system: false,
        }
    }
}

#[async_trait]
pub trait Verifier: Send + Sync {
    async fn verify(&self, raw_token: &str) -> Result<Identity>;

    fn is_disabled(&self) -> bool {
        false
    }

    async fn verify_request(&self, headers: &HeaderMap) -> Result<Identity> {
        let authz = headers
            .get(http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| FoundryError::Unauthorized("missing Authorization header".into()))?;
        let token = authz
            .strip_prefix("Bearer ")
            .or_else(|| authz.strip_prefix("bearer "))
            .ok_or_else(|| FoundryError::Unauthorized("expected Bearer token".into()))?
            .trim();
        if token.is_empty() {
            return Err(FoundryError::Unauthorized("empty bearer token".into()));
        }
        self.verify(token).await
    }
}

/// Disabled verifier synthesizes `local-dev` on every request.
pub struct DisabledVerifier;

#[async_trait]
impl Verifier for DisabledVerifier {
    fn is_disabled(&self) -> bool {
        true
    }

    async fn verify(&self, _raw_token: &str) -> Result<Identity> {
        Ok(Identity::system())
    }

    async fn verify_request(&self, _headers: &HeaderMap) -> Result<Identity> {
        Ok(Identity::system())
    }
}

fn build_validation(alg: Algorithm, issuer: Option<&str>, audience: Option<&str>) -> Validation {
    let mut validation = Validation::new(alg);
    let mut required: Vec<&str> = vec!["exp"];
    if let Some(iss) = issuer {
        validation.set_issuer(&[iss]);
        required.push("iss");
    }
    if let Some(aud) = audience {
        validation.set_audience(&[aud]);
        required.push("aud");
    } else {
        validation.validate_aud = false;
    }
    validation.set_required_spec_claims(&required);
    validation
}

/// Static key verifier supporting HS256, RS256, and ES256.
pub struct StaticJwtVerifier {
    key: DecodingKey,
    validation: Validation,
}

impl StaticJwtVerifier {
    pub fn hs256(secret: &[u8], issuer: Option<&str>, audience: Option<&str>) -> Self {
        Self {
            key: DecodingKey::from_secret(secret),
            validation: build_validation(Algorithm::HS256, issuer, audience),
        }
    }

    pub fn rs256_pem(pem: &[u8], issuer: Option<&str>, audience: Option<&str>) -> Result<Self> {
        let key = DecodingKey::from_rsa_pem(pem)
            .map_err(|e| FoundryError::BadRequest(format!("invalid RSA PEM: {e}")))?;
        Ok(Self {
            key,
            validation: build_validation(Algorithm::RS256, issuer, audience),
        })
    }
}

#[async_trait]
impl Verifier for StaticJwtVerifier {
    async fn verify(&self, raw_token: &str) -> Result<Identity> {
        let data = decode::<HashMap<String, Value>>(raw_token, &self.key, &self.validation)
            .map_err(|e| FoundryError::Unauthorized(format!("invalid token: {e}")))?;
        claims_to_identity(data.claims, None)
    }
}

/// Proxy-header verifier trusting identity headers from an in-cluster sidecar.
pub struct ProxyHeaderVerifier {
    pub subject_header: String,
    pub email_header: String,
    pub name_header: String,
}

impl Default for ProxyHeaderVerifier {
    fn default() -> Self {
        Self {
            subject_header: "X-Auth-Request-User".into(),
            email_header: "X-Auth-Request-Email".into(),
            name_header: "X-Auth-Request-Name".into(),
        }
    }
}

#[async_trait]
impl Verifier for ProxyHeaderVerifier {
    async fn verify(&self, _raw_token: &str) -> Result<Identity> {
        Err(FoundryError::Unauthorized(
            "proxy verifier requires request headers".into(),
        ))
    }

    async fn verify_request(&self, headers: &HeaderMap) -> Result<Identity> {
        let sub = headers
            .get(&self.subject_header)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                FoundryError::Unauthorized(format!("missing header {}", self.subject_header))
            })?;
        let email = headers
            .get(&self.email_header)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let name = headers
            .get(&self.name_header)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        Ok(Identity {
            subject: sub.to_string(),
            display_name: name,
            email,
            claim_groups: Vec::new(),
            issued_at: None,
            expires_at: None,
            raw_claims: HashMap::new(),
            session: None,
            is_system: false,
        })
    }
}

#[derive(Debug, Deserialize)]
struct JwkSet {
    keys: Vec<Jwk>,
}

#[derive(Debug, Deserialize, Clone)]
struct Jwk {
    #[serde(default)]
    kid: Option<String>,
    kty: String,
    #[serde(default)]
    n: Option<String>,
    #[serde(default)]
    e: Option<String>,
    #[serde(default)]
    x: Option<String>,
    #[serde(default)]
    y: Option<String>,
}

/// OIDC / JWKS verifier with cached key refresh and rate-limited unknown-`kid` refresh.
pub struct OidcVerifier {
    jwks_url: String,
    issuer: Option<String>,
    audience: Option<String>,
    client: reqwest::Client,
    cache: RwLock<Option<(Instant, Vec<Jwk>)>>,
    /// Tracks the last refresh attempt timestamp and outcome so concurrent and
    /// subsequent callers within the cooldown window reuse failed refresh errors
    /// (503) instead of hammering JWKS or returning misleading 401 unknown-key errors.
    last_refresh: RwLock<Option<(Instant, std::result::Result<(), String>)>>,
    refresh_lock: tokio::sync::Mutex<()>,
}

impl OidcVerifier {
    pub fn new(jwks_url: String, issuer: Option<String>, audience: Option<String>) -> Self {
        Self {
            jwks_url,
            issuer,
            audience,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("jwks http client"),
            cache: RwLock::new(None),
            last_refresh: RwLock::new(None),
            refresh_lock: tokio::sync::Mutex::new(()),
        }
    }

    async fn get_keys(&self, force_refresh: bool, wanted_kid: Option<&str>) -> Result<Vec<Jwk>> {
        if !force_refresh
            && let Ok(g) = self.cache.read()
            && let Some((ts, keys)) = g.as_ref()
            && ts.elapsed() < Duration::from_secs(300)
        {
            return Ok(keys.clone());
        }

        // Serialize refreshes so concurrent callers coalesce onto a single in-flight
        // fetch, recheck the updated cache, and cannot overwrite newer JWKS with stale data.
        let _guard = self.refresh_lock.lock().await;

        if !force_refresh {
            if let Ok(g) = self.cache.read()
                && let Some((ts, keys)) = g.as_ref()
                && ts.elapsed() < Duration::from_secs(300)
            {
                return Ok(keys.clone());
            }
            // Coalesce waiting callers onto a recent failed refresh during a short
            // backoff interval instead of serializing redundant failing fetches.
            if let Ok(lr) = self.last_refresh.read()
                && let Some((ts, Err(msg))) = lr.as_ref()
                && ts.elapsed() < Duration::from_secs(5)
            {
                return Err(FoundryError::Unavailable(msg.clone()));
            }
        } else {
            // If another task just refreshed while we waited for the lock and the
            // requested `kid` is now present, reuse the refreshed keys immediately.
            if let Some(kid) = wanted_kid
                && let Ok(g) = self.cache.read()
                && let Some((_, keys)) = g.as_ref()
                && keys.iter().any(|k| k.kid.as_deref() == Some(kid))
            {
                return Ok(keys.clone());
            }

            if let Ok(lr) = self.last_refresh.read()
                && let Some((ts, outcome)) = lr.as_ref()
                && ts.elapsed() < Duration::from_secs(10)
            {
                match outcome {
                    Err(msg) => return Err(FoundryError::Unavailable(msg.clone())),
                    Ok(()) => {
                        if let Ok(g) = self.cache.read()
                            && let Some((_, keys)) = g.as_ref()
                        {
                            return Ok(keys.clone());
                        }
                    }
                }
            }
        }

        let fetch_res: Result<Vec<Jwk>> = async {
            let resp = self
                .client
                .get(&self.jwks_url)
                .send()
                .await
                .map_err(|e| FoundryError::Unavailable(format!("jwks fetch: {e}")))?
                .error_for_status()
                .map_err(|e| FoundryError::Unavailable(format!("jwks status: {e}")))?;
            let set: JwkSet = resp
                .json()
                .await
                .map_err(|e| FoundryError::Unavailable(format!("jwks parse: {e}")))?;
            Ok(set.keys)
        }
        .await;

        let now = Instant::now();
        match fetch_res {
            Ok(keys) => {
                if let Ok(mut g) = self.cache.write() {
                    *g = Some((now, keys.clone()));
                }
                if let Ok(mut lr) = self.last_refresh.write() {
                    *lr = Some((now, Ok(())));
                }
                Ok(keys)
            }
            Err(e) => {
                if let Ok(mut lr) = self.last_refresh.write() {
                    *lr = Some((now, Err(e.to_string())));
                }
                Err(e)
            }
        }
    }
}

#[async_trait]
impl Verifier for OidcVerifier {
    async fn verify(&self, raw_token: &str) -> Result<Identity> {
        let header = decode_header(raw_token)
            .map_err(|e| FoundryError::Unauthorized(format!("bad jwt header: {e}")))?;
        let mut keys = self.get_keys(false, header.kid.as_deref()).await?;
        let mut jwk = keys
            .iter()
            .find(|k| header.kid.is_none() || k.kid == header.kid)
            .cloned();
        if jwk.is_none() && header.kid.is_some() {
            keys = self.get_keys(true, header.kid.as_deref()).await?;
            jwk = keys.into_iter().find(|k| k.kid == header.kid);
        }
        let jwk =
            jwk.ok_or_else(|| FoundryError::Unauthorized("signing key not found in JWKS".into()))?;
        let decoding_key = match jwk.kty.as_str() {
            "RSA" => DecodingKey::from_rsa_components(
                jwk.n.as_deref().unwrap_or(""),
                jwk.e.as_deref().unwrap_or(""),
            )
            .map_err(|e| FoundryError::Unauthorized(format!("bad RSA JWK: {e}")))?,
            "EC" => DecodingKey::from_ec_components(
                jwk.x.as_deref().unwrap_or(""),
                jwk.y.as_deref().unwrap_or(""),
            )
            .map_err(|e| FoundryError::Unauthorized(format!("bad EC JWK: {e}")))?,
            other => {
                return Err(FoundryError::Unauthorized(format!(
                    "unsupported JWK kty {other:?}"
                )));
            }
        };
        let validation =
            build_validation(header.alg, self.issuer.as_deref(), self.audience.as_deref());
        let data = decode::<HashMap<String, Value>>(raw_token, &decoding_key, &validation)
            .map_err(|e| FoundryError::Unauthorized(format!("jwt verify: {e}")))?;
        claims_to_identity(data.claims, None)
    }
}

/// Confine an authenticated JWT to the preview named by its `app` claim.
pub struct SessionVerifier {
    inner: Arc<dyn Verifier>,
}

impl SessionVerifier {
    pub fn new(inner: Arc<dyn Verifier>) -> Self {
        Self { inner }
    }
}

#[async_trait]
impl Verifier for SessionVerifier {
    async fn verify(&self, raw_token: &str) -> Result<Identity> {
        let mut id = self.inner.verify(raw_token).await?;
        let app = id
            .raw_claims
            .get("app")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let session_id = id
            .raw_claims
            .get("sid")
            .or_else(|| id.raw_claims.get("session_id"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if app.trim().is_empty()
            || app.contains(['/', '%', '?', '#'])
            || matches!(app.as_str(), "." | "..")
        {
            return Err(FoundryError::Unauthorized(
                "session token requires a valid app claim".into(),
            ));
        }
        id.session = Some(SessionScope { app, session_id });
        Ok(id)
    }
}

fn claims_to_identity(
    claims: HashMap<String, Value>,
    session: Option<SessionScope>,
) -> Result<Identity> {
    let sub = claims
        .get("sub")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| FoundryError::Unauthorized("JWT missing sub claim".into()))?
        .to_string();
    let display_name = claims
        .get("name")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let email = claims
        .get("email")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let claim_groups = claims
        .get("groups")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_str().map(ToString::to_string))
                .collect()
        })
        .unwrap_or_default();
    let issued_at = claims
        .get("iat")
        .and_then(|v| v.as_i64())
        .and_then(|s| Utc.timestamp_opt(s, 0).single());
    let expires_at = claims
        .get("exp")
        .and_then(|v| v.as_i64())
        .and_then(|s| Utc.timestamp_opt(s, 0).single());
    Ok(Identity {
        subject: sub,
        display_name,
        email,
        claim_groups,
        issued_at,
        expires_at,
        raw_claims: claims,
        session,
        is_system: false,
    })
}

/// Structured auth decision auditor (`foundry.auth.v1`).
#[derive(Debug, Default)]
pub struct Auditor;

impl Auditor {
    pub fn record(&self, subject: &str, method: &str, path: &str, allowed: bool, reason: &str) {
        tracing::info!(
            schema = "foundry.auth.v1",
            subject,
            method,
            path,
            allowed,
            reason,
            "auth decision"
        );
    }
}

/// Builds a verifier from `FOUNDRY_AUTH_MODE` (`disabled` | `static` | `oidc` | `proxy` | `session`).
pub fn verifier_from_env() -> Result<Arc<dyn Verifier>> {
    let mode = std::env::var("FOUNDRY_AUTH_MODE")
        .unwrap_or_else(|_| "disabled".into())
        .trim()
        .to_ascii_lowercase();
    match mode.as_str() {
        "" | "disabled" => Ok(Arc::new(DisabledVerifier)),
        "static" => static_verifier(),
        "oidc" => oidc_verifier(),
        "proxy" => Ok(Arc::new(ProxyHeaderVerifier::default())),
        "session" => {
            let inner = if std::env::var_os("FOUNDRY_AUTH_JWKS_URL").is_some() {
                oidc_verifier()?
            } else {
                static_verifier()?
            };
            Ok(Arc::new(SessionVerifier::new(inner)))
        }
        other => Err(FoundryError::BadRequest(format!(
            "unknown FOUNDRY_AUTH_MODE {other:?}"
        ))),
    }
}

fn static_verifier() -> Result<Arc<dyn Verifier>> {
    let secret = std::env::var("FOUNDRY_AUTH_HMAC_SECRET").unwrap_or_default();
    let iss = std::env::var("FOUNDRY_AUTH_ISSUER").ok();
    let aud = std::env::var("FOUNDRY_AUTH_AUDIENCE").ok();
    if !secret.is_empty() {
        return Ok(Arc::new(StaticJwtVerifier::hs256(
            secret.as_bytes(),
            iss.as_deref(),
            aud.as_deref(),
        )));
    }
    let pem = std::env::var("FOUNDRY_AUTH_PUBLIC_KEY_PEM").map_err(|_| {
        FoundryError::BadRequest(
            "static auth requires FOUNDRY_AUTH_HMAC_SECRET or FOUNDRY_AUTH_PUBLIC_KEY_PEM".into(),
        )
    })?;
    Ok(Arc::new(StaticJwtVerifier::rs256_pem(
        pem.as_bytes(),
        iss.as_deref(),
        aud.as_deref(),
    )?))
}

fn oidc_verifier() -> Result<Arc<dyn Verifier>> {
    let jwks = std::env::var("FOUNDRY_AUTH_JWKS_URL")
        .map_err(|_| FoundryError::BadRequest("oidc auth requires FOUNDRY_AUTH_JWKS_URL".into()))?;
    let iss = std::env::var("FOUNDRY_AUTH_ISSUER").ok();
    let aud = std::env::var("FOUNDRY_AUTH_AUDIENCE").ok();
    Ok(Arc::new(OidcVerifier::new(jwks, iss, aud)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{HeaderMap, HeaderValue};
    use jsonwebtoken::{EncodingKey, Header, encode};
    use serde_json::{Value, json};

    const SECRET: &[u8] = b"coverage-test-secret";

    fn token(claims: Value) -> String {
        encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(SECRET),
        )
        .unwrap()
    }

    fn future_exp() -> i64 {
        Utc::now().timestamp() + 3600
    }

    fn bearer(map: &mut HeaderMap, value: &str) {
        map.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(value).unwrap(),
        );
    }

    #[tokio::test]
    async fn hs256_roundtrip_populates_identity_fields() {
        let v = StaticJwtVerifier::hs256(SECRET, None, None);
        let iat = Utc::now().timestamp() - 10;
        let tok = token(json!({
            "sub": " user-1 ", "name": "Ada", "email": "ada@example.test",
            "groups": ["dev", 42, "ops"], "iat": iat, "exp": future_exp(),
            "custom": true
        }));
        let id = v.verify(&tok).await.unwrap();
        assert_eq!(id.subject, "user-1");
        assert_eq!(id.display_name, "Ada");
        assert_eq!(id.email, "ada@example.test");
        assert_eq!(id.claim_groups, vec!["dev", "ops"]);
        assert_eq!(id.issued_at.unwrap().timestamp(), iat);
        assert!(id.expires_at.unwrap() > Utc::now());
        assert_eq!(id.raw_claims["custom"], json!(true));
        assert!(!id.is_system);
        assert!(!v.is_disabled());
    }

    #[tokio::test]
    async fn hs256_rejects_expired_wrong_secret_and_missing_sub() {
        let v = StaticJwtVerifier::hs256(SECRET, None, None);
        let expired = token(json!({"sub": "u", "exp": Utc::now().timestamp() - 3600}));
        assert!(matches!(
            v.verify(&expired).await,
            Err(FoundryError::Unauthorized(_))
        ));
        let other = StaticJwtVerifier::hs256(b"other-secret", None, None);
        let tok = token(json!({"sub": "u", "exp": future_exp()}));
        assert!(other.verify(&tok).await.is_err());
        let no_sub = token(json!({"exp": future_exp()}));
        assert!(matches!(
            v.verify(&no_sub).await,
            Err(FoundryError::Unauthorized(_))
        ));
        let blank_sub = token(json!({"sub": "  ", "exp": future_exp()}));
        assert!(v.verify(&blank_sub).await.is_err());
        assert!(v.verify("not-a-jwt").await.is_err());
    }

    #[tokio::test]
    async fn hs256_enforces_issuer_and_audience_when_configured() {
        let v = StaticJwtVerifier::hs256(SECRET, Some("https://issuer.test"), Some("foundry"));
        let good = token(json!({
            "sub": "u", "exp": future_exp(),
            "iss": "https://issuer.test", "aud": "foundry"
        }));
        assert!(v.verify(&good).await.is_ok());
        let bad_iss = token(json!({
            "sub": "u", "exp": future_exp(),
            "iss": "https://evil.test", "aud": "foundry"
        }));
        assert!(v.verify(&bad_iss).await.is_err());
        let bad_aud = token(json!({
            "sub": "u", "exp": future_exp(),
            "iss": "https://issuer.test", "aud": "other"
        }));
        assert!(v.verify(&bad_aud).await.is_err());
    }

    #[test]
    fn rs256_rejects_invalid_pem() {
        assert!(matches!(
            StaticJwtVerifier::rs256_pem(b"not a pem", None, None),
            Err(FoundryError::BadRequest(_))
        ));
    }

    #[tokio::test]
    async fn bearer_parsing_variants() {
        let dwarf = StaticJwtVerifier::hs256(SECRET, None, None);
        let tok = token(json!({"sub": "u2", "exp": future_exp()}));
        let mut headers = HeaderMap::new();
        assert!(matches!(
            dwarf.verify_request(&headers).await,
            Err(FoundryError::Unauthorized(_))
        ));
        bearer(&mut headers, "Basic abc");
        assert!(dwarf.verify_request(&headers).await.is_err());
        bearer(&mut headers, "Bearer ");
        assert!(dwarf.verify_request(&headers).await.is_err());
        bearer(&mut headers, &format!("Bearer {tok}"));
        assert_eq!(dwarf.verify_request(&headers).await.unwrap().subject, "u2");
        bearer(&mut headers, &format!("bearer {tok}"));
        assert_eq!(dwarf.verify_request(&headers).await.unwrap().subject, "u2");
    }

    #[tokio::test]
    async fn disabled_and_proxy_and_system_identities() {
        let disabled = DisabledVerifier;
        assert!(disabled.is_disabled());
        let sys = disabled.verify("anything").await.unwrap();
        assert!(sys.is_system);
        assert_eq!(sys.subject, SYSTEM_SUBJECT);
        assert!(
            disabled
                .verify_request(&HeaderMap::new())
                .await
                .unwrap()
                .is_system
        );
        // is_system is never serialized, so a forged claim cannot leak it.
        assert!(
            serde_json::to_value(&sys)
                .unwrap()
                .get("is_system")
                .is_none()
        );
        assert!(!Identity::user("x").is_system);

        let proxy = ProxyHeaderVerifier::default();
        assert!(proxy.verify("x").await.is_err());
        assert!(proxy.verify_request(&HeaderMap::new()).await.is_err());
        let mut headers = HeaderMap::new();
        headers.insert(
            "X-Auth-Request-User",
            HeaderValue::from_str("  bob ").unwrap(),
        );
        headers.insert(
            "X-Auth-Request-Email",
            HeaderValue::from_str("bob@example.test").unwrap(),
        );
        headers.insert("X-Auth-Request-Name", HeaderValue::from_str("Bob").unwrap());
        let id = proxy.verify_request(&headers).await.unwrap();
        assert_eq!(id.subject, "bob");
        assert_eq!(id.email, "bob@example.test");
        assert_eq!(id.display_name, "Bob");
        assert!(!id.is_system);
    }

    #[tokio::test]
    async fn session_verifier_scopes_valid_app_and_rejects_bad_claims() {
        let inner: Arc<dyn Verifier> = Arc::new(StaticJwtVerifier::hs256(SECRET, None, None));
        let session = SessionVerifier::new(inner);
        let good = token(json!({
            "sub": "u", "exp": future_exp(), "app": "my-app", "sid": "s-1"
        }));
        let id = session.verify(&good).await.unwrap();
        let scope = id.session.expect("session scope set");
        assert_eq!(scope.app, "my-app");
        assert_eq!(scope.session_id, "s-1");
        for claims in [
            json!({"sub": "u", "exp": future_exp()}),
            json!({"sub": "u", "exp": future_exp(), "app": "../escape"}),
            json!({"sub": "u", "exp": future_exp(), "app": ".."}),
            json!({"sub": "u", "exp": future_exp(), "app": "a%2fb"}),
            json!({"sub": "u", "exp": future_exp(), "app": "   "}),
        ] {
            assert!(
                session.verify(&token(claims)).await.is_err(),
                "accepted bad session claims"
            );
        }
        Auditor.record("u", "GET", "/ingots", true, "ok");
    }

    /// Minimal one-shot-per-connection HTTP responder for JWKS fetches.
    async fn serve_bodies(bodies: Vec<String>) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut bodies = bodies.into_iter();
            while let Ok((mut sock, _)) = listener.accept().await {
                let Some(body) = bodies.next() else { break };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let status = if body.starts_with("ERR:") { 500 } else { 200 };
                    let payload = body.strip_prefix("ERR:").unwrap_or(&body);
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
                        payload.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}/jwks")
    }

    fn kid_token() -> String {
        let mut header = Header::new(Algorithm::HS256);
        header.kid = Some("k1".into());
        encode(
            &header,
            &json!({"sub": "u", "exp": future_exp()}),
            &EncodingKey::from_secret(SECRET),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn oidc_rejects_unsupported_and_malformed_jwk_components() {
        let url = serve_bodies(vec![r#"{"keys":[{"kid":"k1","kty":"oct"}]}"#.to_string()]).await;
        let v = OidcVerifier::new(url, None, None);
        assert!(matches!(
            v.verify(&kid_token()).await,
            Err(FoundryError::Unauthorized(_))
        ));

        let url = serve_bodies(vec![
            r#"{"keys":[{"kid":"k1","kty":"RSA","n":"%%bad%%","e":"AQAB"}]}"#.to_string(),
        ])
        .await;
        let v = OidcVerifier::new(url, None, None);
        assert!(v.verify(&kid_token()).await.is_err());

        let url = serve_bodies(vec![
            r#"{"keys":[{"kid":"k1","kty":"EC","x":"%%","y":"%%"}]}"#.to_string(),
        ])
        .await;
        let v = OidcVerifier::new(url, None, None);
        assert!(v.verify(&kid_token()).await.is_err());
    }

    #[tokio::test]
    async fn oidc_unknown_kid_and_fetch_failures() {
        // Unknown kid: first fetch caches keys, forced refresh reuses the
        // recent successful refresh, then the key is reported missing.
        let url = serve_bodies(vec![
            r#"{"keys":[{"kid":"other","kty":"oct"}]}"#.to_string(),
        ])
        .await;
        let v = OidcVerifier::new(url, None, None);
        assert!(matches!(
            v.verify(&kid_token()).await,
            Err(FoundryError::Unauthorized(_))
        ));

        let url = serve_bodies(vec!["ERR:boom".to_string()]).await;
        let v = OidcVerifier::new(url, None, None);
        assert!(matches!(
            v.verify(&kid_token()).await,
            Err(FoundryError::Unavailable(_))
        ));

        // Bad JWT header never reaches the network.
        let v = OidcVerifier::new("http://127.0.0.1:1/jwks".into(), None, None);
        assert!(matches!(
            v.verify("garbage").await,
            Err(FoundryError::Unauthorized(_))
        ));
        assert!(matches!(
            v.verify(&kid_token()).await,
            Err(FoundryError::Unavailable(_))
        ));
    }
}
