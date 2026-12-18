use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use chrono::Utc;
use foundry_core::registry::{Ingot, IngotRegistry, ResourceLimits, sha256_hex};
use foundry_core::{FoundryError, Result};
use foundry_snapshot::FullStore;

use crate::model::Node;

/// Maximum allowed size of a remote WASM module fetched via `wasm_url` (32 MiB).
const MAX_REMOTE_WASM_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct ResolvedModule {
    pub ingot: Ingot,
    pub hash: String,
    pub bytes: Vec<u8>,
}

/// Resolves a node from a registered ingot, a remote URL with a pinned
/// SHA-256 digest, or inline base64. Each node selects one source.
pub struct ModuleResolver {
    registry: Arc<IngotRegistry>,
    store: Option<Arc<dyn FullStore>>,
}

impl ModuleResolver {
    pub fn new(registry: Arc<IngotRegistry>, store: Option<Arc<dyn FullStore>>) -> Self {
        Self { registry, store }
    }

    /// Returns module bytes and their digest. Set `allow_deleted` only when
    /// resuming, recovering or forking a run that may reference a deleted ingot.
    pub async fn resolve(
        &self,
        workflow_scope: &str,
        node: &Node,
        allow_deleted: bool,
    ) -> Result<(ResolvedModule, Option<String>)> {
        if let Some(ref ing_ref) = node.ingot {
            if let Ok(ingot) = self.registry.get(&ing_ref.name) {
                if ing_ref.version > 0 && ingot.version != ing_ref.version {
                    return Err(FoundryError::NotFound(format!(
                        "ingot {:?} version {} not found (current {})",
                        ing_ref.name, ing_ref.version, ingot.version
                    )));
                }
                let hash = sha256_hex(&ingot.wasm_bytes);
                let bytes = ingot.wasm_bytes.clone();
                return Ok((ResolvedModule { ingot, hash, bytes }, None));
            }
            // Fallback to snapshot store: allow non-deleted ingots always, and
            // allow soft-deleted ingots only for resumed/recovered/forked runs.
            // Propagate non-NotFound storage errors instead of masking them as NotFound.
            if let Some(store) = &self.store {
                match store.load_ingot(&ing_ref.name).await {
                    Ok(rec) => {
                        if rec.status == "deleted" && !allow_deleted {
                            return Err(FoundryError::NotFound(format!(
                                "ingot {:?} has been deleted",
                                ing_ref.name
                            )));
                        }
                        if ing_ref.version > 0 && rec.version != ing_ref.version {
                            return Err(FoundryError::NotFound(format!(
                                "ingot {:?} version {} not found (stored {})",
                                ing_ref.name, ing_ref.version, rec.version
                            )));
                        }
                        let bytes = store.load_blob(&rec.blob_hash).await?;
                        let mut ingot: Ingot =
                            serde_json::from_value(rec.body.clone()).map_err(|e| {
                                FoundryError::Storage(format!(
                                    "failed to decode stored ingot {:?} metadata: {e}",
                                    ing_ref.name
                                ))
                            })?;
                        ingot.resource_limits.resolve_defaults();
                        ingot.resource_limits.validate()?;
                        ingot.wasm_bytes = bytes.clone();
                        return Ok((
                            ResolvedModule {
                                ingot,
                                hash: rec.blob_hash,
                                bytes,
                            },
                            None,
                        ));
                    }
                    Err(FoundryError::NotFound(_)) => {}
                    Err(e) => return Err(e),
                }
            }
            return Err(FoundryError::NotFound(format!(
                "ingot {:?} not found",
                ing_ref.name
            )));
        }

        // Pin the validated addresses and share one deadline across DNS and download.
        if !node.wasm_url.is_empty() {
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            let (host, pinned_addrs) = validate_remote_wasm_url(&node.wasm_url, deadline).await?;
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Err(FoundryError::Timeout(
                    "remote wasm_url fetch timed out during DNS resolution".into(),
                ));
            }
            let mut builder = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(remaining)
                .no_proxy();
            if !pinned_addrs.is_empty() {
                builder = builder.resolve_to_addrs(&host, &pinned_addrs);
            }
            let client = builder
                .build()
                .map_err(|e| FoundryError::Execution(format!("build wasm_url client: {e}")))?;
            let mut resp = client
                .get(&node.wasm_url)
                .send()
                .await
                .map_err(|e| FoundryError::Execution(format!("fetch wasm_url: {e}")))?;
            if resp.status().is_redirection() {
                return Err(FoundryError::Forbidden(
                    "wasm_url redirects are not allowed".into(),
                ));
            }
            if !resp.status().is_success() {
                return Err(FoundryError::Execution(format!(
                    "fetch wasm_url HTTP {}",
                    resp.status()
                )));
            }
            if let Some(cl) = resp.content_length()
                && cl > MAX_REMOTE_WASM_BYTES as u64
            {
                return Err(FoundryError::BadRequest(format!(
                    "wasm_url payload exceeds maximum size of {MAX_REMOTE_WASM_BYTES} bytes"
                )));
            }
            let mut bytes = Vec::new();
            while let Some(chunk) = resp
                .chunk()
                .await
                .map_err(|e| FoundryError::Execution(format!("read wasm_url: {e}")))?
            {
                if bytes.len() + chunk.len() > MAX_REMOTE_WASM_BYTES {
                    return Err(FoundryError::BadRequest(format!(
                        "wasm_url payload exceeds maximum size of {MAX_REMOTE_WASM_BYTES} bytes"
                    )));
                }
                bytes.extend_from_slice(&chunk);
            }
            let actual = sha256_hex(&bytes);
            if !actual.eq_ignore_ascii_case(&node.wasm_sha256) {
                return Ok((
                    ResolvedModule {
                        ingot: synthetic_ingot(workflow_scope, &node.name, Vec::new()),
                        hash: actual,
                        bytes: Vec::new(),
                    },
                    Some("hash_mismatch".into()),
                ));
            }
            let ingot = synthetic_ingot(workflow_scope, &node.name, bytes.clone());
            return Ok((
                ResolvedModule {
                    ingot,
                    hash: actual,
                    bytes,
                },
                None,
            ));
        }

        // Scope inline modules to their workflow to avoid name collisions.
        if !node.wasm_inline.is_empty() {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(&node.wasm_inline)
                .map_err(|e| {
                    FoundryError::BadRequest(format!("invalid wasm_inline base64: {e}"))
                })?;
            let hash = sha256_hex(&bytes);
            let ingot = synthetic_ingot(workflow_scope, &node.name, bytes.clone());
            return Ok((ResolvedModule { ingot, hash, bytes }, None));
        }

        Err(FoundryError::BadRequest(format!(
            "node {:?} has no module source",
            node.name
        )))
    }
}

async fn validate_remote_wasm_url(
    raw: &str,
    deadline: std::time::Instant,
) -> Result<(String, Vec<SocketAddr>)> {
    let parsed = url::Url::parse(raw)
        .map_err(|e| FoundryError::BadRequest(format!("invalid wasm_url: {e}")))?;
    match parsed.scheme() {
        "https" => {}
        "http" if std::env::var("FOUNDRY_WASM_URL_ALLOW_HTTP").as_deref() == Ok("1") => {}
        other => {
            return Err(FoundryError::Forbidden(format!(
                "wasm_url scheme {other:?} is not allowed (require https)"
            )));
        }
    }
    let host = parsed
        .host_str()
        .ok_or_else(|| FoundryError::BadRequest("wasm_url missing host".into()))?
        .to_string();
    let port = parsed.port_or_known_default().unwrap_or(443);

    // Optional deployment host allowlist.
    if let Ok(allowed_raw) = std::env::var("FOUNDRY_WASM_URL_ALLOWED_HOSTS") {
        let allowed: Vec<String> = allowed_raw
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if !allowed.is_empty() && !foundry_engine::is_host_allowed(&host, &allowed) {
            return Err(FoundryError::Forbidden(format!(
                "wasm_url host {host:?} is not in FOUNDRY_WASM_URL_ALLOWED_HOSTS"
            )));
        }
    }

    // Resolve destination and block private/loopback/link-local/metadata addresses
    // unless explicitly permitted for local testing. Returning the validated
    // socket addresses lets reqwest pin the actual connection to them.
    let allow_private = std::env::var("FOUNDRY_WASM_URL_ALLOW_PRIVATE").as_deref() == Ok("1");
    let mut validated_addrs = Vec::new();
    if !allow_private {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return Err(FoundryError::Timeout(format!(
                "resolve wasm_url host {host:?} timed out"
            )));
        }
        // `Url::host_str()` keeps brackets around IPv6 literals; strip them for lookup.
        let lookup_name = host.trim_start_matches('[').trim_end_matches(']');
        let addrs = tokio::time::timeout(remaining, tokio::net::lookup_host((lookup_name, port)))
            .await
            .map_err(|_| {
                FoundryError::Timeout(format!("resolve wasm_url host {host:?} timed out"))
            })?
            .map_err(|e| FoundryError::Execution(format!("resolve wasm_url host {host:?}: {e}")))?;
        for sa in addrs {
            if is_disallowed_ip(sa.ip()) {
                return Err(FoundryError::Forbidden(format!(
                    "wasm_url host {host:?} resolved to disallowed address {}",
                    sa.ip()
                )));
            }
            validated_addrs.push(sa);
        }
        if validated_addrs.is_empty() {
            return Err(FoundryError::Execution(format!(
                "wasm_url host {host:?} resolved to no addresses"
            )));
        }
    }
    Ok((host, validated_addrs))
}

fn is_disallowed_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_unspecified()
                || v4.is_multicast()
                || (v4.octets()[0] == 100 && (v4.octets()[1] & 0b1100_0000) == 64)
        }
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || (v6.segments()[0] & 0xfe00) == 0xfc00
                || (v6.segments()[0] & 0xffc0) == 0xfe80
                || v6
                    .to_ipv4_mapped()
                    .is_some_and(|v4| is_disallowed_ip(IpAddr::V4(v4)))
        }
    }
}

fn synthetic_ingot(workflow_scope: &str, name: &str, wasm_bytes: Vec<u8>) -> Ingot {
    let now = Utc::now();
    Ingot {
        name: format!("_inline.{workflow_scope}.{name}"),
        version: 1,
        language: "wasm".into(),
        owner: String::new(),
        status: "active".into(),
        created_at: now,
        updated_at: now,
        resource_limits: ResourceLimits::default(),
        wasm_bytes,
    }
}

#[cfg(test)]
mod resolver_tests {
    use super::*;
    use crate::model::IngotRef;
    use foundry_core::registry::ResourceLimits;

    fn node(ingot: Option<IngotRef>, inline: &str, url: &str) -> Node {
        Node {
            name: "step".into(),
            ingot,
            wasm_url: url.into(),
            wasm_sha256: String::new(),
            wasm_inline: inline.into(),
            input: None,
            input_from: String::new(),
            condition: String::new(),
            parallel: false,
            trigger: String::new(),
            idempotency_key: String::new(),
        }
    }

    #[tokio::test]
    async fn inline_modules_are_decoded_namespaced_and_hashed() {
        let resolver = ModuleResolver::new(Arc::new(IngotRegistry::new()), None);
        let (module, warning) = resolver
            .resolve("run-1", &node(None, "AQID", ""), false)
            .await
            .unwrap();
        assert_eq!(module.bytes, [1, 2, 3]);
        assert_eq!(module.hash, sha256_hex(&[1, 2, 3]));
        assert_eq!(module.ingot.name, "_inline.run-1.step");
        assert!(warning.is_none());
        assert!(
            resolver
                .resolve("run-1", &node(None, "!!!", ""), false)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn registry_resolution_checks_versions_and_missing_sources() {
        let registry = Arc::new(IngotRegistry::new());
        registry
            .register(Ingot {
                name: "echo".into(),
                version: 1,
                language: "wasm".into(),
                owner: "test".into(),
                status: "active".into(),
                created_at: Utc::now(),
                updated_at: Utc::now(),
                resource_limits: ResourceLimits::default(),
                wasm_bytes: vec![0, 97, 115, 109],
            })
            .unwrap();
        let resolver = ModuleResolver::new(registry, None);
        let (resolved, _) = resolver
            .resolve(
                "scope",
                &node(
                    Some(IngotRef {
                        name: "echo".into(),
                        version: 0,
                    }),
                    "",
                    "",
                ),
                false,
            )
            .await
            .unwrap();
        assert_eq!(resolved.bytes, [0, 97, 115, 109]);
        assert!(
            resolver
                .resolve(
                    "scope",
                    &node(
                        Some(IngotRef {
                            name: "echo".into(),
                            version: 2
                        }),
                        "",
                        ""
                    ),
                    false
                )
                .await
                .is_err()
        );
        assert!(
            resolver
                .resolve(
                    "scope",
                    &node(
                        Some(IngotRef {
                            name: "missing".into(),
                            version: 0
                        }),
                        "",
                        ""
                    ),
                    false
                )
                .await
                .is_err()
        );
        assert!(
            resolver
                .resolve("scope", &node(None, "", ""), false)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn remote_urls_reject_unsafe_schemes_and_loopback_destinations() {
        let resolver = ModuleResolver::new(Arc::new(IngotRegistry::new()), None);
        let http = node(None, "", "http://example.com/module.wasm");
        assert!(matches!(
            resolver.resolve("scope", &http, false).await.unwrap_err(),
            FoundryError::Forbidden(message) if message.contains("require https")
        ));
        let private = node(None, "", "https://127.0.0.1/module.wasm");
        assert!(matches!(
            resolver.resolve("scope", &private, false).await.unwrap_err(),
            FoundryError::Forbidden(message) if message.contains("disallowed address")
        ));
    }
}

#[cfg(test)]
mod resolver_extra_tests {
    use super::*;
    use crate::model::IngotRef;
    use foundry_snapshot::{FullStore, IngotRecord, MemoryStore};

    fn xnode(name: &str, ingot: Option<IngotRef>, inline: &str, url: &str, sha: &str) -> Node {
        Node {
            name: name.into(),
            ingot,
            wasm_url: url.into(),
            wasm_sha256: sha.into(),
            wasm_inline: inline.into(),
            input: None,
            input_from: String::new(),
            condition: String::new(),
            parallel: false,
            trigger: String::new(),
            idempotency_key: String::new(),
        }
    }

    fn ing_ref(name: &str, version: i32) -> Option<IngotRef> {
        Some(IngotRef {
            name: name.into(),
            version,
        })
    }

    fn sample_ingot(name: &str, version: i32, bytes: &[u8]) -> Ingot {
        Ingot {
            name: name.into(),
            version,
            language: "wasm".into(),
            owner: "test".into(),
            status: "active".into(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
            resource_limits: ResourceLimits::default(),
            wasm_bytes: bytes.to_vec(),
        }
    }

    #[tokio::test]
    async fn inline_variants_and_error_messages() {
        let resolver = ModuleResolver::new(Arc::new(IngotRegistry::new()), None);
        let (m, w) = resolver
            .resolve("wf", &xnode("n1", None, "AA==", "", ""), false)
            .await
            .unwrap();
        assert_eq!(m.bytes, [0]);
        assert_eq!(m.hash, sha256_hex(&[0]));
        assert_eq!(m.ingot.name, "_inline.wf.n1");
        assert_eq!(m.ingot.version, 1);
        assert_eq!(m.ingot.language, "wasm");
        assert_eq!(m.ingot.status, "active");
        assert!(w.is_none());
        let (m2, _) = resolver
            .resolve("wf", &xnode("n2", None, "aGVsbG8=", "", ""), false)
            .await
            .unwrap();
        assert_eq!(m2.bytes, b"hello");
        for bad in ["!!!", "AQI", "AQID=", "aGVs bG8=", "===="] {
            let e = resolver
                .resolve("wf", &xnode("bad", None, bad, "", ""), false)
                .await
                .unwrap_err();
            assert!(
                matches!(&e, FoundryError::BadRequest(msg) if msg.contains("invalid wasm_inline base64")),
                "input {bad:?} got {e:?}"
            );
        }
    }

    #[tokio::test]
    async fn no_source_error_and_registry_ingot_precedence() {
        let registry = Arc::new(IngotRegistry::new());
        registry
            .register(sample_ingot("echo", 1, &[9, 8, 7]))
            .unwrap();
        let resolver = ModuleResolver::new(registry, None);
        // Registry ingot wins over inline/url fields on the same node.
        let n = xnode(
            "step",
            ing_ref("echo", 1),
            "AQID",
            "ftp://example.com/m.wasm",
            "",
        );
        let (m, w) = resolver.resolve("scope", &n, false).await.unwrap();
        assert_eq!(m.bytes, [9, 8, 7]);
        assert!(w.is_none());
        // Exact pinned version matches; version 0 matches any.
        assert!(
            resolver
                .resolve("s", &xnode("s", ing_ref("echo", 1), "", "", ""), false)
                .await
                .is_ok()
        );
        let e = resolver
            .resolve("s", &xnode("s", ing_ref("echo", 2), "", "", ""), false)
            .await
            .unwrap_err();
        assert!(
            matches!(&e, FoundryError::NotFound(msg) if msg.contains("version 2 not found (current 1)")),
            "{e:?}"
        );
        // No source at all.
        let e = resolver
            .resolve("s", &xnode("lonely", None, "", "", ""), false)
            .await
            .unwrap_err();
        assert!(
            matches!(&e, FoundryError::BadRequest(msg) if msg.contains("has no module source") && msg.contains("lonely")),
            "{e:?}"
        );
        // Missing ingot name does not fall through to inline.
        let e = resolver
            .resolve("s", &xnode("s", ing_ref("ghost", 0), "AQID", "", ""), false)
            .await
            .unwrap_err();
        assert!(
            matches!(&e, FoundryError::NotFound(msg) if msg.contains("ghost")),
            "{e:?}"
        );
    }

    async fn store_with_ingot(
        status: &str,
        version: i32,
        body_limits_memory_mb: u32,
        bad_body: bool,
        save_blob: bool,
    ) -> (Arc<dyn FullStore>, Vec<u8>) {
        let store = Arc::new(MemoryStore::default());
        let bytes = vec![0u8, 97, 115, 109, 42];
        let hash = store.save_blob(&bytes).await.unwrap();
        let blob_hash = if save_blob { hash } else { "deadbeef".into() };
        let body = if bad_body {
            serde_json::json!({"name": 123})
        } else {
            let mut ing = sample_ingot("stored", version, &[]);
            ing.resource_limits.memory_mb = body_limits_memory_mb;
            serde_json::to_value(&ing).unwrap()
        };
        store
            .save_ingot(IngotRecord {
                name: "stored".into(),
                version,
                status: status.into(),
                blob_hash,
                body,
                updated_at: Utc::now(),
            })
            .await
            .unwrap();
        (store, bytes)
    }

    #[tokio::test]
    async fn snapshot_fallback_active_deleted_and_version_rules() {
        // Active ingot in store, absent from registry: resolves (fresh run ok).
        let (store, bytes) = store_with_ingot("active", 3, 64, false, true).await;
        let r = ModuleResolver::new(Arc::new(IngotRegistry::new()), Some(store));
        let (m, _) = r
            .resolve("s", &xnode("s", ing_ref("stored", 3), "", "", ""), false)
            .await
            .unwrap();
        assert_eq!(m.bytes, bytes);
        assert_eq!(m.hash, sha256_hex(&bytes));
        assert_eq!(m.ingot.name, "stored");
        assert_eq!(m.ingot.resource_limits.memory_mb, 64);
        // Stored version mismatch.
        let e = r
            .resolve("s", &xnode("s", ing_ref("stored", 9), "", "", ""), false)
            .await
            .unwrap_err();
        assert!(
            matches!(&e, FoundryError::NotFound(msg) if msg.contains("version 9 not found (stored 3)")),
            "{e:?}"
        );

        // Soft-deleted: rejected on fresh runs, allowed on resumed runs.
        let (store, bytes) = store_with_ingot("deleted", 1, 0, false, true).await;
        let r = ModuleResolver::new(Arc::new(IngotRegistry::new()), Some(store));
        let e = r
            .resolve("s", &xnode("s", ing_ref("stored", 0), "", "", ""), false)
            .await
            .unwrap_err();
        assert!(
            matches!(&e, FoundryError::NotFound(msg) if msg.contains("has been deleted")),
            "{e:?}"
        );
        let (m, _) = r
            .resolve("s", &xnode("s", ing_ref("stored", 0), "", "", ""), true)
            .await
            .unwrap();
        assert_eq!(m.bytes, bytes);
        // resolve_defaults repaired the zero memory limit from the stored body.
        assert_eq!(m.ingot.resource_limits.memory_mb, 64);
    }

    #[tokio::test]
    async fn snapshot_fallback_bad_body_bad_limits_missing_blob_missing_ingot() {
        // Undecodable stored metadata.
        let (store, _) = store_with_ingot("active", 1, 64, true, true).await;
        let r = ModuleResolver::new(Arc::new(IngotRegistry::new()), Some(store));
        let e = r
            .resolve("s", &xnode("s", ing_ref("stored", 0), "", "", ""), false)
            .await
            .unwrap_err();
        assert!(
            matches!(&e, FoundryError::Storage(msg) if msg.contains("failed to decode stored ingot")),
            "{e:?}"
        );
        // Stored limits exceed the ceiling.
        let (store, _) = store_with_ingot("active", 1, 1_000_000, false, true).await;
        let r = ModuleResolver::new(Arc::new(IngotRegistry::new()), Some(store));
        let e = r
            .resolve("s", &xnode("s", ing_ref("stored", 0), "", "", ""), false)
            .await
            .unwrap_err();
        assert!(
            matches!(&e, FoundryError::BadRequest(msg) if msg.contains("memory_mb")),
            "{e:?}"
        );
        // Blob missing from the store propagates the storage error.
        let (store, _) = store_with_ingot("active", 1, 64, false, false).await;
        let r = ModuleResolver::new(Arc::new(IngotRegistry::new()), Some(store));
        assert!(
            r.resolve("s", &xnode("s", ing_ref("stored", 0), "", "", ""), false)
                .await
                .is_err()
        );
        // Ingot absent from both registry and store.
        let r = ModuleResolver::new(
            Arc::new(IngotRegistry::new()),
            Some(Arc::new(MemoryStore::default())),
        );
        let e = r
            .resolve("s", &xnode("s", ing_ref("absent", 0), "", "", ""), false)
            .await
            .unwrap_err();
        assert!(
            matches!(&e, FoundryError::NotFound(msg) if msg.contains("absent") && msg.contains("not found")),
            "{e:?}"
        );
    }

    #[tokio::test]
    async fn url_parse_and_scheme_errors() {
        let resolver = ModuleResolver::new(Arc::new(IngotRegistry::new()), None);
        for bad in ["://missing", "https://[::1", "not a url", "https://", ""] {
            if bad.is_empty() {
                continue; // empty url means "no url source", covered elsewhere
            }
            let e = resolver
                .resolve("s", &xnode("s", None, "", bad, "abc"), false)
                .await
                .unwrap_err();
            assert!(e.to_string().contains("wasm_url"), "url {bad:?} got {e:?}");
        }
        for scheme_url in [
            "ftp://example.com/m.wasm",
            "file:///tmp/m.wasm",
            "ws://example.com/m.wasm",
            "gopher://example.com/m.wasm",
        ] {
            let e = resolver
                .resolve("s", &xnode("s", None, "", scheme_url, "abc"), false)
                .await
                .unwrap_err();
            assert!(
                matches!(&e, FoundryError::Forbidden(msg) if msg.contains("require https")),
                "{scheme_url} got {e:?}"
            );
        }
        // Plain http is rejected unless the (process-global, not flipped here)
        // FOUNDRY_WASM_URL_ALLOW_HTTP=1 escape hatch is set by the deployment.
        if std::env::var("FOUNDRY_WASM_URL_ALLOW_HTTP").as_deref() != Ok("1") {
            let e = resolver
                .resolve(
                    "s",
                    &xnode("s", None, "", "http://example.com/m.wasm", "abc"),
                    false,
                )
                .await
                .unwrap_err();
            assert!(
                matches!(&e, FoundryError::Forbidden(msg) if msg.contains("http")),
                "{e:?}"
            );
        }
        // Empty wasm_sha256 with a URL: the resolver itself performs no
        // emptiness check (workflow validation does); this URL is rejected
        // on scheme grounds before any checksum comparison can happen.
        let e = resolver
            .resolve(
                "s",
                &xnode("s", None, "", "ftp://example.com/m.wasm", ""),
                false,
            )
            .await
            .unwrap_err();
        assert!(matches!(e, FoundryError::Forbidden(_)));
    }

    #[test]
    fn disallowed_ip_table() {
        use std::net::Ipv6Addr;
        let v4 = |s: &str| s.parse::<IpAddr>().unwrap();
        for ip in [
            "127.0.0.1",
            "127.255.0.1",
            "10.0.0.1",
            "10.255.255.255",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.1.1",
            "169.254.169.254",
            "169.254.0.1",
            "100.64.0.1",
            "100.127.255.255",
            "0.0.0.0",
            "224.0.0.1",
            "239.255.255.255",
            "255.255.255.255",
        ] {
            assert!(is_disallowed_ip(v4(ip)), "{ip} should be disallowed");
        }
        for ip in [
            "8.8.8.8",
            "93.184.215.14",
            "172.32.0.1",
            "172.15.0.1",
            "100.63.0.1",
            "100.128.0.1",
            "169.253.0.1",
            "192.167.1.1",
            "11.0.0.1",
            "223.255.255.255",
        ] {
            assert!(!is_disallowed_ip(v4(ip)), "{ip} should be allowed");
        }
        let v6 = |s: &str| s.parse::<Ipv6Addr>().unwrap();
        for ip in [
            "::1", "::", "ff02::1", "fe80::1", "febf::1", "fc00::1", "fd12::1",
        ] {
            assert!(
                is_disallowed_ip(IpAddr::V6(v6(ip))),
                "{ip} should be disallowed"
            );
        }
        for ip in ["2606:4700:4700::1111", "2001:4860:4860::8888", "fe70::1"] {
            assert!(
                !is_disallowed_ip(IpAddr::V6(v6(ip))),
                "{ip} should be allowed"
            );
        }
        // IPv4-mapped IPv6 loopback / private / metadata forms.
        assert!(is_disallowed_ip(IpAddr::V6(v6("::ffff:127.0.0.1"))));
        assert!(is_disallowed_ip(IpAddr::V6(v6("::ffff:10.0.0.1"))));
        assert!(is_disallowed_ip(IpAddr::V6(v6("::ffff:169.254.169.254"))));
        assert!(!is_disallowed_ip(IpAddr::V6(v6("::ffff:8.8.8.8"))));
    }

    #[tokio::test]
    async fn url_private_ip_literals_rejected_and_expired_deadline() {
        if std::env::var("FOUNDRY_WASM_URL_ALLOW_PRIVATE").as_deref() == Ok("1") {
            return; // deployment explicitly permits private destinations
        }
        let resolver = ModuleResolver::new(Arc::new(IngotRegistry::new()), None);
        // Closed-port loopback URLs never reach the fetch stage: egress
        // policy rejects the resolved address first.
        for u in [
            "https://127.0.0.1:9/m.wasm",
            "https://10.0.0.5/m.wasm",
            "https://192.168.0.1/m.wasm",
            "https://172.16.0.9/m.wasm",
            "https://169.254.169.254/latest/meta-data",
            "https://100.64.0.1/m.wasm",
            "https://0.0.0.0/m.wasm",
            "https://[::1]/m.wasm",
            "https://[fe80::1]/m.wasm",
            "https://[fd00::1]/m.wasm",
            "https://[::ffff:127.0.0.1]/m.wasm",
        ] {
            let e = resolver
                .resolve("s", &xnode("s", None, "", u, "abc"), false)
                .await
                .unwrap_err();
            assert!(
                matches!(&e, FoundryError::Forbidden(msg) if msg.contains("disallowed address")),
                "{u} got {e:?}"
            );
        }
        // An already-expired deadline times out before any DNS lookup.
        let past = std::time::Instant::now() - Duration::from_secs(1);
        let e = validate_remote_wasm_url("https://127.0.0.1/m.wasm", past)
            .await
            .unwrap_err();
        assert!(
            matches!(&e, FoundryError::Timeout(msg) if msg.contains("timed out")),
            "{e:?}"
        );
    }

    #[tokio::test]
    async fn validate_public_ip_literals_pins_addresses_without_network() {
        if std::env::var("FOUNDRY_WASM_URL_ALLOW_PRIVATE").as_deref() == Ok("1") {
            return;
        }
        let future = std::time::Instant::now() + Duration::from_secs(30);
        let (host, addrs) = validate_remote_wasm_url("https://8.8.8.8:8443/m.wasm", future)
            .await
            .unwrap();
        assert_eq!(host, "8.8.8.8");
        assert_eq!(addrs, vec!["8.8.8.8:8443".parse::<SocketAddr>().unwrap()]);
        let future = std::time::Instant::now() + Duration::from_secs(30);
        let (host, addrs) =
            validate_remote_wasm_url("https://[2606:4700:4700::1111]/m.wasm", future)
                .await
                .unwrap();
        assert_eq!(host, "[2606:4700:4700::1111]");
        assert_eq!(addrs.len(), 1);
        assert_eq!(addrs[0].port(), 443);
        // Default https port applies when none is given.
        let future = std::time::Instant::now() + Duration::from_secs(30);
        let (_, addrs) = validate_remote_wasm_url("https://8.8.4.4/m.wasm", future)
            .await
            .unwrap();
        assert_eq!(addrs[0].port(), 443);
    }

    #[test]
    fn synthetic_ingot_namespacing() {
        let ing = synthetic_ingot("run-9", "step-a", vec![1, 2]);
        assert_eq!(ing.name, "_inline.run-9.step-a");
        assert_eq!(ing.version, 1);
        assert_eq!(ing.language, "wasm");
        assert_eq!(ing.status, "active");
        assert!(ing.owner.is_empty());
        assert_eq!(ing.wasm_bytes, [1, 2]);
    }
}
