//! App-scoped Agent Foundry tools for Golem hosts.
//!
//! All calls require a session, so the bridge declares its tools locally.
//! Only the session supplies the app and its current credential.

#![forbid(unsafe_code)]

use std::sync::Arc;

use anyhow::{ensure, Context};
use golem_core::types::{SessionKey, TrustedScope};
use golem_mcp::bridge::auth::SendAttempt;
use golem_mcp::bridge::config::HookSpec;
use golem_mcp::bridge::hook::HookPort;
use golem_mcp::bridge::{AuthSpec, Authenticator, Bridge, Config};
use golem_mcp::client::{CallError, Post};
use url::Url;

struct SessionAuth<F>(F);

impl<F> Authenticator for SessionAuth<F>
where
    F: Fn(SessionKey) -> Option<String> + Send + Sync,
{
    fn account(&self) -> Result<String, String> {
        Ok("session".into())
    }

    fn send(
        &self,
        _label: &str,
        scope: Option<&TrustedScope>,
        attempt: &SendAttempt<'_>,
    ) -> Result<(), String> {
        let scope = scope.ok_or("no session")?;
        let token = (self.0)(scope.key())
            .filter(|t| !t.is_empty() && t.bytes().all(|b| b.is_ascii_graphic()))
            .ok_or("session authentication required")?;
        // Neither error bodies nor transport diagnostics may reach the model.
        attempt(&[("Authorization", format!("Bearer {token}"))]).map_err(|err| match err {
            CallError::Status { code: 401, .. } => "session authentication required".into(),
            CallError::Status { code: 403, .. } => "preview access denied".into(),
            CallError::Status { code, .. } => format!("preview request failed (HTTP {code})"),
            CallError::Transport(_) => "preview transport failed".into(),
        })
    }
}

/// Construct a bridge for a host-selected Foundry MCP endpoint.
///
/// Supply a transport that refuses redirects and a lookup that returns the
/// raw, unexpired bearer token for the exact session key, or `None`.
/// Register the returned bridge's tools via the host's normal policy checks.
///
/// # Errors
///
/// Rejects insecure remote endpoints, embedded credentials, or invalid tool settings.
pub fn bridge(
    url: &str,
    post: Arc<dyn Post>,
    token: impl Fn(SessionKey) -> Option<String> + Send + Sync + 'static,
) -> anyhow::Result<Bridge> {
    let endpoint = Url::parse(url)?;
    let local = match endpoint.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain("localhost")) => true,
        _ => false,
    };
    ensure!(
        (endpoint.scheme() == "https" || (endpoint.scheme() == "http" && local))
            && endpoint.username().is_empty()
            && endpoint.password().is_none()
            && endpoint.query().is_none()
            && endpoint.fragment().is_none(),
        "expected an HTTPS or loopback MCP URL without credentials, query or fragment"
    );
    let mut config = Config::parse(include_str!("preview.toml"))?;
    config
        .servers
        .get_mut("foundry")
        .context("missing foundry server")?
        .url = endpoint.to_string();
    let session: Arc<dyn Authenticator> = Arc::new(SessionAuth(token));
    let auth = move |spec: &AuthSpec| {
        ensure!(
            spec.kind == "session" && spec.settings.is_empty(),
            "unsupported auth"
        );
        Ok(Arc::clone(&session))
    };
    let hooks = |_: &HookSpec| -> anyhow::Result<Arc<dyn HookPort>> {
        anyhow::bail!("preview tools do not accept hooks")
    };
    Bridge::new(config, post, &hooks, &auth, Arc::new(|_| None))
}
