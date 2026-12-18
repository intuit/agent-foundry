//! In-memory source, artifacts and publication history for live previews.
//!
//! [`PreviewManager`] groups files by app. Publishing records a bundle hash.
//! Rolling back appends another version that references an earlier bundle.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use foundry_core::registry::sha256_hex;
use foundry_core::{FoundryError, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::broadcast;
use uuid::Uuid;

#[async_trait]
pub trait TransformInvoker: Send + Sync {
    async fn invoke(&self, input: &[u8]) -> Result<Vec<u8>>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BuildError {
    pub error: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub file: String,
    #[serde(default)]
    pub line: usize,
    #[serde(default)]
    pub column: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientError {
    pub message: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stack: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source: String,
    pub at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Component {
    pub path: String,
    pub source_sha: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub artifact_sha: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub build_error: Option<BuildError>,
    pub updated_at: DateTime<Utc>,
    #[serde(skip)]
    pub source: String,
    #[serde(skip)]
    pub artifact: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreviewEvent {
    #[serde(rename = "type")]
    pub kind: String, // reload | island-update | error | hello
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModuleStatus {
    pub module_id: String,
    pub status: String, // ok | error
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    pub reported_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreviewPublishRecord {
    pub id: String,
    pub version: i32,
    pub bundle_hash: String,
    pub created_at: DateTime<Utc>,
    pub kind: String, // publish | rollback
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecurityFinding {
    pub rule: String,
    pub path: String,
    pub message: String,
}

struct AppState {
    name: String,
    template: String,
    import_map: HashMap<String, String>,
    components: HashMap<String, Component>,
    errors: Vec<ClientError>,
    module_status: HashMap<String, ModuleStatus>,
    publishes: Vec<PreviewPublishRecord>,
    artifacts: HashMap<String, HashMap<String, Vec<u8>>>,
    source_rev: i64,
    build: i64,
    events_tx: broadcast::Sender<PreviewEvent>,
}

/// Live Preview Manager serving `/preview/{app}/*` and `/apps/*`.
pub struct PreviewManager {
    apps: RwLock<HashMap<String, AppState>>,
    vendors: RwLock<HashMap<String, Vec<u8>>>,
    fonts: RwLock<HashMap<String, Vec<u8>>>,
    transformer: RwLock<Option<Arc<dyn TransformInvoker>>>,
    base_path: String,
}

impl PreviewManager {
    pub fn new(base_path: String) -> Arc<Self> {
        Arc::new(Self {
            apps: RwLock::new(HashMap::new()),
            vendors: RwLock::new(HashMap::new()),
            fonts: RwLock::new(HashMap::new()),
            transformer: RwLock::new(None),
            base_path,
        })
    }

    pub fn set_transformer(&self, invoker: Arc<dyn TransformInvoker>) {
        *self.transformer.write().unwrap() = Some(invoker);
    }

    pub fn set_vendors(&self, blobs: HashMap<String, Vec<u8>>) {
        *self.vendors.write().unwrap() = blobs;
    }

    pub fn get_vendor(&self, name: &str) -> Option<Vec<u8>> {
        self.vendors.read().unwrap().get(name).cloned()
    }

    pub fn get_font(&self, name: &str) -> Option<Vec<u8>> {
        self.fonts.read().unwrap().get(name).cloned()
    }

    pub fn put_app(
        &self,
        name: &str,
        template: String,
        import_map: HashMap<String, String>,
    ) -> Value {
        let mut apps = self.apps.write().unwrap();
        let entry = apps.entry(name.to_string()).or_insert_with(|| {
            let (tx, _) = broadcast::channel(64);
            AppState {
                name: name.to_string(),
                template: String::new(),
                import_map: HashMap::new(),
                components: HashMap::new(),
                errors: Vec::new(),
                module_status: HashMap::new(),
                publishes: Vec::new(),
                artifacts: HashMap::new(),
                source_rev: 0,
                build: 0,
                events_tx: tx,
            }
        });
        entry.template = template;
        if !import_map.is_empty() {
            entry.import_map = import_map;
        }
        entry.build += 1;
        let _ = entry.events_tx.send(PreviewEvent {
            kind: "reload".into(),
            data: Some(serde_json::json!({ "build": entry.build })),
        });
        serde_json::json!({
            "app": entry.name,
            "build": entry.build,
            "preview_url": format!("{}/preview/{}/", self.base_path, entry.name)
        })
    }

    pub async fn put_source(
        &self,
        app_name: &str,
        path: &str,
        source: String,
        source_rev: Option<i64>,
    ) -> Result<Component> {
        let findings = scan_source_security(path, &source);
        if !findings.is_empty() {
            return Err(FoundryError::BadRequest(format!(
                "security scan blocked {}: {}",
                path, findings[0].message
            )));
        }

        let source_sha = sha256_hex(source.as_bytes());
        let (artifact, build_err) = self.transform_source(path, &source).await;
        let artifact_sha = if artifact.is_empty() {
            String::new()
        } else {
            sha256_hex(&artifact)
        };
        let comp = Component {
            path: path.to_string(),
            source_sha,
            artifact_sha,
            build_error: build_err.clone(),
            updated_at: Utc::now(),
            source,
            artifact,
        };

        let mut apps = self.apps.write().unwrap();
        let app = apps.entry(app_name.to_string()).or_insert_with(|| {
            let (tx, _) = broadcast::channel(64);
            AppState {
                name: app_name.to_string(),
                template: "<!doctype html><html><body><div id=\"root\"></div></body></html>".into(),
                import_map: HashMap::new(),
                components: HashMap::new(),
                errors: Vec::new(),
                module_status: HashMap::new(),
                publishes: Vec::new(),
                artifacts: HashMap::new(),
                source_rev: 0,
                build: 0,
                events_tx: tx,
            }
        });
        if let Some(rev) = source_rev
            && rev > app.source_rev
        {
            app.source_rev = rev;
        }
        app.components.insert(path.to_string(), comp.clone());
        app.build += 1;
        let ev = if let Some(err) = build_err {
            PreviewEvent {
                kind: "error".into(),
                data: serde_json::to_value(err).ok(),
            }
        } else {
            PreviewEvent {
                kind: "reload".into(),
                data: Some(serde_json::json!({ "path": path, "build": app.build })),
            }
        };
        let _ = app.events_tx.send(ev);
        Ok(comp)
    }

    /// Atomically scans, transforms, and replaces a batch of source files for a
    /// preview app. If any file fails the security scan, the preview app is left
    /// completely untouched.
    pub async fn replace_sources(
        &self,
        app_name: &str,
        files: &[(String, String)],
        source_rev: Option<i64>,
    ) -> Result<usize> {
        for (path, source) in files {
            let findings = scan_source_security(path, source);
            if !findings.is_empty() {
                return Err(FoundryError::BadRequest(format!(
                    "security scan blocked {}: {}",
                    path, findings[0].message
                )));
            }
        }

        let mut built = Vec::with_capacity(files.len());
        for (path, source) in files {
            let source_sha = sha256_hex(source.as_bytes());
            let (artifact, build_err) = self.transform_source(path, source).await;
            let artifact_sha = if artifact.is_empty() {
                String::new()
            } else {
                sha256_hex(&artifact)
            };
            built.push((
                path.clone(),
                Component {
                    path: path.clone(),
                    source_sha,
                    artifact_sha,
                    build_error: build_err,
                    updated_at: Utc::now(),
                    source: source.clone(),
                    artifact,
                },
            ));
        }

        let count = built.len();
        let mut apps = self.apps.write().unwrap();
        let app = apps.entry(app_name.to_string()).or_insert_with(|| {
            let (tx, _) = broadcast::channel(64);
            AppState {
                name: app_name.to_string(),
                template: "<!doctype html><html><body><div id=\"root\"></div></body></html>".into(),
                import_map: HashMap::new(),
                components: HashMap::new(),
                errors: Vec::new(),
                module_status: HashMap::new(),
                publishes: Vec::new(),
                artifacts: HashMap::new(),
                source_rev: 0,
                build: 0,
                events_tx: tx,
            }
        });
        if let Some(rev) = source_rev
            && rev > app.source_rev
        {
            app.source_rev = rev;
        }
        app.components.clear();
        for (path, comp) in built {
            app.components.insert(path, comp);
        }
        app.build += 1;
        let _ = app.events_tx.send(PreviewEvent {
            kind: "reload".into(),
            data: Some(serde_json::json!({ "build": app.build })),
        });
        Ok(count)
    }

    async fn transform_source(&self, path: &str, source: &str) -> (Vec<u8>, Option<BuildError>) {
        let invoker = self.transformer.read().unwrap().clone();
        if let Some(inv) = invoker {
            let req = serde_json::json!({ "source": source, "path": path });
            if let Ok(raw) = inv
                .invoke(&serde_json::to_vec(&req).unwrap_or_default())
                .await
                && let Ok(v) = serde_json::from_slice::<Value>(&raw)
            {
                if v.get("ok").and_then(|x| x.as_bool()).unwrap_or(false) {
                    let js = v.get("js").and_then(|x| x.as_str()).unwrap_or("");
                    return (js.as_bytes().to_vec(), None);
                }
                let msg = v
                    .get("error")
                    .and_then(|x| x.as_str())
                    .unwrap_or("transform error")
                    .to_string();
                return (
                    Vec::new(),
                    Some(BuildError {
                        error: msg,
                        file: path.to_string(),
                        line: v.get("line").and_then(|x| x.as_u64()).unwrap_or(0) as usize,
                        column: v.get("column").and_then(|x| x.as_u64()).unwrap_or(0) as usize,
                    }),
                );
            }
        }
        // Built-in fallback transformer: serves ESM source directly.
        (source.as_bytes().to_vec(), None)
    }

    pub fn render_page(&self, app_name: &str) -> Result<String> {
        let apps = self.apps.read().unwrap();
        let app = apps
            .get(app_name)
            .ok_or_else(|| FoundryError::NotFound(format!("preview app {app_name:?} not found")))?;
        let import_map_json = serde_json::to_string(&serde_json::json!({
            "imports": app.import_map
        }))
        .unwrap_or_else(|_| "{}".into());
        let sse_script = format!(
            r#"<script type="importmap">{import_map_json}</script>
<script>
(() => {{
  const renderedBuild = {build};
  const es = new EventSource("{base}/preview/{name}/events");
  es.onmessage = (e) => {{
    const msg = JSON.parse(e.data);
    if (msg.type === "reload") location.reload();
    if (msg.type === "hello" && msg.data && msg.data.build !== undefined && msg.data.build !== renderedBuild) {{
      location.reload();
    }}
  }};
}})();
</script>"#,
            build = app.build,
            base = self.base_path,
            name = app.name
        );
        if app.template.contains("</head>") {
            Ok(app
                .template
                .replace("</head>", &format!("{sse_script}</head>")))
        } else {
            Ok(format!(
                "<!doctype html><html><head>{sse_script}</head><body>{}</body></html>",
                app.template
            ))
        }
    }

    pub fn get_module(&self, app_name: &str, path: &str) -> Result<Vec<u8>> {
        let apps = self.apps.read().unwrap();
        let app = apps
            .get(app_name)
            .ok_or_else(|| FoundryError::NotFound(format!("preview app {app_name:?} not found")))?;
        let comp = app
            .components
            .get(path)
            .ok_or_else(|| FoundryError::NotFound(format!("module {path:?} not found")))?;
        Ok(comp.artifact.clone())
    }

    pub fn get_snapshot_asset(&self, app_name: &str, hash: &str, path: &str) -> Result<Vec<u8>> {
        let apps = self.apps.read().unwrap();
        let app = apps
            .get(app_name)
            .ok_or_else(|| FoundryError::NotFound(format!("preview app {app_name:?} not found")))?;
        app.artifacts
            .get(hash)
            .and_then(|m| m.get(path))
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("snapshot {hash}/{path} not found")))
    }

    pub fn subscribe(&self, app_name: &str) -> Result<broadcast::Receiver<PreviewEvent>> {
        let apps = self.apps.read().unwrap();
        let app = apps
            .get(app_name)
            .ok_or_else(|| FoundryError::NotFound(format!("preview app {app_name:?} not found")))?;
        Ok(app.events_tx.subscribe())
    }

    /// Subscribes to live preview events and returns the current build counter
    /// captured atomically under the same lock so newly connected SSE clients
    /// can detect missed reloads without unconditionally reloading.
    pub fn subscribe_with_build(
        &self,
        app_name: &str,
    ) -> Result<(i64, broadcast::Receiver<PreviewEvent>)> {
        let apps = self.apps.read().unwrap();
        let app = apps
            .get(app_name)
            .ok_or_else(|| FoundryError::NotFound(format!("preview app {app_name:?} not found")))?;
        Ok((app.build, app.events_tx.subscribe()))
    }

    pub fn report_client_error(&self, app_name: &str, mut err: ClientError) -> Result<()> {
        let mut apps = self.apps.write().unwrap();
        let app = apps
            .get_mut(app_name)
            .ok_or_else(|| FoundryError::NotFound(format!("preview app {app_name:?} not found")))?;
        err.at = Utc::now();
        if app.errors.len() >= 50 {
            app.errors.remove(0);
        }
        app.errors.push(err);
        Ok(())
    }

    pub fn list_errors(&self, app_name: &str) -> Result<Value> {
        let apps = self.apps.read().unwrap();
        let app = apps
            .get(app_name)
            .ok_or_else(|| FoundryError::NotFound(format!("preview app {app_name:?} not found")))?;
        let build_errors: Vec<&BuildError> = app
            .components
            .values()
            .filter_map(|c| c.build_error.as_ref())
            .collect();
        Ok(serde_json::json!({
            "build_errors": build_errors,
            "client_errors": app.errors
        }))
    }

    pub fn report_module_status(&self, app_name: &str, mut st: ModuleStatus) -> Result<()> {
        let mut apps = self.apps.write().unwrap();
        let app = apps
            .get_mut(app_name)
            .ok_or_else(|| FoundryError::NotFound(format!("preview app {app_name:?} not found")))?;
        st.reported_at = Utc::now();
        app.module_status.insert(st.module_id.clone(), st);
        Ok(())
    }

    pub fn get_module_status(&self, app_name: &str) -> Result<Vec<ModuleStatus>> {
        let apps = self.apps.read().unwrap();
        let app = apps
            .get(app_name)
            .ok_or_else(|| FoundryError::NotFound(format!("preview app {app_name:?} not found")))?;
        Ok(app.module_status.values().cloned().collect())
    }

    pub fn publish_app(&self, app_name: &str) -> Result<PreviewPublishRecord> {
        let mut apps = self.apps.write().unwrap();
        let app = apps
            .get_mut(app_name)
            .ok_or_else(|| FoundryError::NotFound(format!("preview app {app_name:?} not found")))?;
        let mut bundle = HashMap::new();
        let mut hash_input = String::new();
        let mut keys: Vec<String> = app.components.keys().cloned().collect();
        keys.sort();
        for k in keys {
            let c = &app.components[&k];
            if let Some(err) = &c.build_error {
                return Err(FoundryError::BadRequest(format!(
                    "cannot publish app with build error in {}: {}",
                    k, err.error
                )));
            }
            bundle.insert(k.clone(), c.artifact.clone());
            hash_input.push_str(&k);
            hash_input.push(':');
            hash_input.push_str(&c.artifact_sha);
            hash_input.push('\n');
        }
        let bundle_hash = sha256_hex(hash_input.as_bytes());
        app.artifacts.insert(bundle_hash.clone(), bundle);
        let version = app.publishes.len() as i32 + 1;
        let rec = PreviewPublishRecord {
            id: format!("ppub-{}", &Uuid::new_v4().simple().to_string()[..12]),
            version,
            bundle_hash,
            created_at: Utc::now(),
            kind: "publish".into(),
        };
        app.publishes.push(rec.clone());
        Ok(rec)
    }

    pub fn list_publishes(&self, app_name: &str) -> Result<Vec<PreviewPublishRecord>> {
        let apps = self.apps.read().unwrap();
        let app = apps
            .get(app_name)
            .ok_or_else(|| FoundryError::NotFound(format!("preview app {app_name:?} not found")))?;
        Ok(app.publishes.clone())
    }

    pub fn rollback_app(&self, app_name: &str, to_version: i32) -> Result<PreviewPublishRecord> {
        let mut apps = self.apps.write().unwrap();
        let app = apps
            .get_mut(app_name)
            .ok_or_else(|| FoundryError::NotFound(format!("preview app {app_name:?} not found")))?;
        let target = app
            .publishes
            .iter()
            .find(|p| p.version == to_version)
            .cloned()
            .ok_or_else(|| {
                FoundryError::NotFound(format!("publish version {to_version} not found"))
            })?;
        let rec = PreviewPublishRecord {
            id: format!("ppub-{}", &Uuid::new_v4().simple().to_string()[..12]),
            version: app.publishes.len() as i32 + 1,
            bundle_hash: target.bundle_hash,
            created_at: Utc::now(),
            kind: "rollback".into(),
        };
        app.publishes.push(rec.clone());
        Ok(rec)
    }

    pub fn lifecycle_status(&self, app_name: &str) -> Result<Value> {
        let apps = self.apps.read().unwrap();
        let app = apps
            .get(app_name)
            .ok_or_else(|| FoundryError::NotFound(format!("preview app {app_name:?} not found")))?;
        Ok(serde_json::json!({
            "app": app.name,
            "build": app.build,
            "source_revision": app.source_rev,
            "components": app.components.len(),
            "publishes": app.publishes.len(),
            "latest_publish": app.publishes.last()
        }))
    }
}

/// Static syntax-aware security scanner blocking dangerous primitives in preview
/// components, including bracket-notation (`document["cookie"]`, `window['top']`)
/// and dynamic constructor access across whitespace and comments.
pub fn scan_source_security(path: &str, source: &str) -> Vec<SecurityFinding> {
    let mut findings = Vec::new();
    let (tokens, depth_exceeded) = tokenize_js_lite(source);
    if depth_exceeded {
        findings.push(SecurityFinding {
            rule: "max_nesting_depth".into(),
            path: path.into(),
            message: "template literal interpolation nesting exceeds maximum allowed depth".into(),
        });
        return findings;
    }

    let mut has_cookie = false;
    let mut has_top = false;
    let mut has_func = false;

    for i in 0..tokens.len() {
        match &tokens[i] {
            JsTok::Ident(id) if id == "document" => {
                if member_access_matches(&tokens[i + 1..], "cookie") {
                    has_cookie = true;
                }
            }
            JsTok::Ident(id) if id == "window" || id == "self" || id == "globalThis" => {
                if member_access_matches(&tokens[i + 1..], "top") {
                    has_top = true;
                }
            }
            JsTok::Ident(id) if id == "Function" => {
                if matches!(tokens.get(i + 1), Some(JsTok::Punct('('))) {
                    has_func = true;
                }
            }
            _ => {}
        }
    }

    if has_cookie {
        findings.push(SecurityFinding {
            rule: "no_document_cookie".into(),
            path: path.into(),
            message: "reading document.cookie is disallowed in preview components".into(),
        });
    }
    if has_top {
        findings.push(SecurityFinding {
            rule: "no_parent_window".into(),
            path: path.into(),
            message: "accessing window.top is disallowed in preview components".into(),
        });
    }
    if has_func {
        findings.push(SecurityFinding {
            rule: "no_eval".into(),
            path: path.into(),
            message: "dynamic Function constructor is disallowed in preview components".into(),
        });
    }
    findings
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum JsTok {
    Ident(String),
    Str(String),
    Number,
    Regex,
    Punct(char),
    /// Closing `)` of a control-statement header (`if (...)`, `while (...)`,
    /// `for (...)`, `with (...)`), after which `/` starts a regex literal.
    ControlHeaderClose,
}

fn member_access_matches(rest: &[JsTok], prop: &str) -> bool {
    let mut idx = 0;
    // Skip optional chaining `?.`
    if matches!(rest.get(idx), Some(JsTok::Punct('?')))
        && matches!(rest.get(idx + 1), Some(JsTok::Punct('.')))
    {
        idx += 2;
        // `obj?.prop`
        if matches!(rest.get(idx), Some(JsTok::Ident(s)) if s == prop) {
            return true;
        }
    }
    match rest.get(idx) {
        // Dot notation: `.prop`
        Some(JsTok::Punct('.')) => matches!(rest.get(idx + 1), Some(JsTok::Ident(s)) if s == prop),
        // Bracket notation: `["prop"]`, `['prop']`, `[`prop`]`, or `?.["prop"]`
        Some(JsTok::Punct('[')) => {
            let mut j = idx + 1;
            let mut combined = String::new();
            let mut saw_str = false;
            while j < rest.len() {
                match &rest[j] {
                    JsTok::Str(s) => {
                        combined.push_str(s);
                        saw_str = true;
                        j += 1;
                    }
                    JsTok::Punct('+') => j += 1,
                    JsTok::Punct(']') => return saw_str && combined == prop,
                    _ => return false,
                }
            }
            false
        }
        _ => false,
    }
}

fn decode_hex_digits(chars: &[char], start: usize, len: usize) -> Option<u32> {
    if start + len > chars.len() {
        return None;
    }
    let mut val = 0u32;
    for &ch in &chars[start..start + len] {
        val = val * 16 + ch.to_digit(16)?;
    }
    Some(val)
}

fn decode_js_escape(chars: &[char], i: &mut usize, buf: &mut String) {
    // Expects chars[*i] == '\\' and *i + 1 < chars.len().
    let next = chars[*i + 1];
    match next {
        'n' => {
            buf.push('\n');
            *i += 2;
        }
        'r' => {
            buf.push('\r');
            *i += 2;
        }
        't' => {
            buf.push('\t');
            *i += 2;
        }
        'b' => {
            buf.push('\u{0008}');
            *i += 2;
        }
        'f' => {
            buf.push('\u{000C}');
            *i += 2;
        }
        'v' => {
            buf.push('\u{000B}');
            *i += 2;
        }
        '0' => {
            buf.push('\0');
            *i += 2;
        }
        '\n' => {
            // Line continuation.
            *i += 2;
        }
        '\r' => {
            *i += if *i + 2 < chars.len() && chars[*i + 2] == '\n' {
                3
            } else {
                2
            };
        }
        'x' => {
            if let Some(code) = decode_hex_digits(chars, *i + 2, 2)
                && let Some(ch) = char::from_u32(code)
            {
                buf.push(ch);
                *i += 4;
            } else {
                buf.push('x');
                *i += 2;
            }
        }
        'u' => {
            if *i + 2 < chars.len() && chars[*i + 2] == '{' {
                let mut end = *i + 3;
                while end < chars.len() && chars[end] != '}' && end - (*i + 3) <= 6 {
                    end += 1;
                }
                let hex_len = end.saturating_sub(*i + 3);
                if end < chars.len()
                    && chars[end] == '}'
                    && hex_len >= 1
                    && let Some(code) = decode_hex_digits(chars, *i + 3, hex_len)
                    && let Some(ch) = char::from_u32(code)
                {
                    buf.push(ch);
                    *i = end + 1;
                } else {
                    buf.push('u');
                    *i += 2;
                }
            } else if let Some(code) = decode_hex_digits(chars, *i + 2, 4)
                && let Some(ch) = char::from_u32(code)
            {
                buf.push(ch);
                *i += 6;
            } else {
                buf.push('u');
                *i += 2;
            }
        }
        other => {
            buf.push(other);
            *i += 2;
        }
    }
}

const MAX_TEMPLATE_INTERP_DEPTH: usize = 64;

fn is_ecmascript_line_terminator(c: char) -> bool {
    matches!(c, '\n' | '\r' | '\u{2028}' | '\u{2029}')
}

fn prev_allows_regex(prev: Option<&JsTok>) -> bool {
    match prev {
        None | Some(JsTok::ControlHeaderClose) => true,
        Some(JsTok::Punct(p)) => !matches!(p, ')' | ']' | '}'),
        Some(JsTok::Ident(kw)) => matches!(
            kw.as_str(),
            "return"
                | "case"
                | "throw"
                | "in"
                | "of"
                | "typeof"
                | "void"
                | "delete"
                | "new"
                | "else"
                | "do"
                | "yield"
                | "await"
                | "instanceof"
        ),
        Some(JsTok::Str(_)) | Some(JsTok::Number) | Some(JsTok::Regex) => false,
    }
}

fn tokenize_js_lite(src: &str) -> (Vec<JsTok>, bool) {
    let chars: Vec<char> = src.chars().collect();
    let mut i = 0;
    let mut out = Vec::new();
    let exceeded = tokenize_js_range(&chars, &mut i, false, 0, &mut out);
    (out, exceeded)
}

fn tokenize_js_range(
    chars: &[char],
    i: &mut usize,
    stop_on_rbrace: bool,
    interp_depth: usize,
    out: &mut Vec<JsTok>,
) -> bool {
    let mut brace_depth = 0usize;
    let mut paren_is_ctrl: Vec<bool> = Vec::new();
    while *i < chars.len() {
        let c = chars[*i];
        if c.is_whitespace() {
            *i += 1;
            continue;
        }
        // Line comment: terminate at any ECMAScript LineTerminator (LF, CR, LS, PS)
        if c == '/' && *i + 1 < chars.len() && chars[*i + 1] == '/' {
            *i += 2;
            while *i < chars.len() && !is_ecmascript_line_terminator(chars[*i]) {
                *i += 1;
            }
            continue;
        }
        // Block comment
        if c == '/' && *i + 1 < chars.len() && chars[*i + 1] == '*' {
            *i += 2;
            while *i + 1 < chars.len() && !(chars[*i] == '*' && chars[*i + 1] == '/') {
                *i += 1;
            }
            *i = (*i + 2).min(chars.len());
            continue;
        }
        // Regex literal when `/` appears in expression-start position
        if c == '/' && prev_allows_regex(out.last()) {
            *i += 1;
            let mut in_class = false;
            while *i < chars.len() {
                let rc = chars[*i];
                if rc == '\\' && *i + 1 < chars.len() {
                    *i += 2;
                    continue;
                }
                if rc == '[' {
                    in_class = true;
                } else if rc == ']' {
                    in_class = false;
                } else if rc == '/' && !in_class {
                    *i += 1;
                    break;
                } else if is_ecmascript_line_terminator(rc) {
                    break;
                }
                *i += 1;
            }
            while *i < chars.len() && chars[*i].is_ascii_alphabetic() {
                *i += 1;
            }
            out.push(JsTok::Regex);
            continue;
        }
        // Single- or double-quoted string literal
        if c == '"' || c == '\'' {
            let quote = c;
            *i += 1;
            let mut buf = String::new();
            while *i < chars.len() && chars[*i] != quote {
                if chars[*i] == '\\' && *i + 1 < chars.len() {
                    decode_js_escape(chars, i, &mut buf);
                } else {
                    buf.push(chars[*i]);
                    *i += 1;
                }
            }
            if *i < chars.len() {
                *i += 1;
            }
            out.push(JsTok::Str(buf));
            continue;
        }
        // Template literal: emit Str for plain template literals; tokenize `${...}` interpolations
        if c == '`' {
            *i += 1;
            let mut buf = String::new();
            let mut has_interp = false;
            while *i < chars.len() && chars[*i] != '`' {
                if chars[*i] == '\\' && *i + 1 < chars.len() {
                    decode_js_escape(chars, i, &mut buf);
                } else if chars[*i] == '$' && *i + 1 < chars.len() && chars[*i + 1] == '{' {
                    if interp_depth >= MAX_TEMPLATE_INTERP_DEPTH {
                        return true;
                    }
                    has_interp = true;
                    *i += 2;
                    // Emit punctuation boundary so adjacent interpolations don't merge tokens.
                    out.push(JsTok::Punct(';'));
                    if tokenize_js_range(chars, i, true, interp_depth + 1, out) {
                        return true;
                    }
                    out.push(JsTok::Punct(';'));
                } else {
                    buf.push(chars[*i]);
                    *i += 1;
                }
            }
            if *i < chars.len() {
                *i += 1;
            }
            if !has_interp {
                out.push(JsTok::Str(buf));
            }
            continue;
        }
        if c.is_ascii_digit() {
            *i += 1;
            while *i < chars.len()
                && (chars[*i].is_ascii_alphanumeric() || chars[*i] == '.' || chars[*i] == '_')
            {
                *i += 1;
            }
            out.push(JsTok::Number);
            continue;
        }
        if c.is_ascii_alphabetic() || c == '_' || c == '$' {
            let start = *i;
            *i += 1;
            while *i < chars.len()
                && (chars[*i].is_ascii_alphanumeric() || chars[*i] == '_' || chars[*i] == '$')
            {
                *i += 1;
            }
            out.push(JsTok::Ident(chars[start..*i].iter().collect()));
            continue;
        }
        if stop_on_rbrace {
            if c == '{' {
                brace_depth += 1;
            } else if c == '}' {
                if brace_depth == 0 {
                    *i += 1;
                    return false;
                }
                brace_depth -= 1;
            }
        }
        if c == '(' {
            let is_ctrl = matches!(
                out.last(),
                Some(JsTok::Ident(kw)) if matches!(kw.as_str(), "if" | "while" | "for" | "with")
            );
            paren_is_ctrl.push(is_ctrl);
            out.push(JsTok::Punct('('));
        } else if c == ')' {
            if paren_is_ctrl.pop().unwrap_or(false) {
                out.push(JsTok::ControlHeaderClose);
            } else {
                out.push(JsTok::Punct(')'));
            }
        } else {
            out.push(JsTok::Punct(c));
        }
        *i += 1;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn security_scan_catches_bracket_and_concat_notation() {
        assert!(!scan_source_security("a.js", "const c = document['cookie'];").is_empty());
        assert!(!scan_source_security("a.js", "const c = document[\"coo\" + \"kie\"];").is_empty());
        assert!(!scan_source_security("a.js", "const t = window?.[`top`];").is_empty());
        assert!(!scan_source_security("a.js", "const f = Function('return 1');").is_empty());
        assert!(scan_source_security("a.js", "// document.cookie\nexport const x = 1;").is_empty());
    }

    #[test]
    fn security_scan_handles_regex_templates_and_escapes() {
        // Regex literal containing forbidden text is inert; division expression is still scanned.
        assert!(scan_source_security("a.js", "const re = /document.cookie/g;").is_empty());
        assert!(!scan_source_security("a.js", "const x = 1 / document.cookie.length;").is_empty());
        // Template literal interpolation is scanned while plain template text stays inert.
        assert!(scan_source_security("a.js", "const s = `document.cookie`;").is_empty());
        assert!(!scan_source_security("a.js", "const s = `${document.cookie}`;").is_empty());
        assert!(!scan_source_security("a.js", "const s = `${{ a: window.top }.a}`;").is_empty());
        // Hex and Unicode escapes in bracket property names are decoded.
        assert!(!scan_source_security("a.js", r#"const c = document["\x63ookie"];"#).is_empty());
        assert!(!scan_source_security("a.js", r#"const c = document["\u0063ookie"];"#).is_empty());
        assert!(!scan_source_security("a.js", r#"const c = document["\u{63}ookie"];"#).is_empty());
    }

    fn run_blocking<F: std::future::Future>(fut: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(fut)
    }

    struct FixedInvoker(Vec<u8>);
    struct ErrInvoker;

    #[async_trait::async_trait]
    impl TransformInvoker for FixedInvoker {
        async fn invoke(&self, _input: &[u8]) -> Result<Vec<u8>> {
            Ok(self.0.clone())
        }
    }

    #[async_trait::async_trait]
    impl TransformInvoker for ErrInvoker {
        async fn invoke(&self, _input: &[u8]) -> Result<Vec<u8>> {
            Err(FoundryError::Unavailable("down".into()))
        }
    }

    fn mgr_with_transformer(resp: Vec<u8>) -> Arc<PreviewManager> {
        let m = PreviewManager::new(String::new());
        m.set_transformer(Arc::new(FixedInvoker(resp)));
        m
    }

    #[test]
    fn put_app_lifecycle_import_map_retention_and_render_branches() {
        let m = PreviewManager::new("/base".into());
        let mut im = HashMap::new();
        im.insert("react".into(), "/vendor/react.js".into());
        let v = m.put_app(
            "app1",
            "<html><head><title>t</title></head><body>hi</body></html>".into(),
            im.clone(),
        );
        assert_eq!(v["app"], "app1");
        assert_eq!(v["build"], 1);
        assert_eq!(v["preview_url"], "/base/preview/app1/");
        // Empty import_map keeps previous; non-empty replaces.
        let v2 = m.put_app("app1", "<html><head></head></html>".into(), HashMap::new());
        assert_eq!(v2["build"], 2);
        let page = m.render_page("app1").unwrap();
        assert!(page.contains("/vendor/react.js"), "{page}");
        assert!(
            page.contains("EventSource(\"/base/preview/app1/events\")"),
            "{page}"
        );
        assert!(page.contains("renderedBuild = 2"), "{page}");
        let mut im2 = HashMap::new();
        im2.insert("vue".into(), "/v.js".into());
        m.put_app("app1", "no-head-template".into(), im2);
        let page2 = m.render_page("app1").unwrap();
        assert!(page2.starts_with("<!doctype html><html><head>"), "{page2}");
        assert!(page2.contains("no-head-template"));
        assert!(page2.contains("/v.js"));
        assert!(m.render_page("missing").is_err());
    }

    #[test]
    fn vendors_fonts_and_all_missing_app_errors() {
        let m = PreviewManager::new(String::new());
        assert!(m.get_vendor("x").is_none());
        assert!(m.get_font("x").is_none());
        let mut blobs = HashMap::new();
        blobs.insert("a.js".to_string(), b"AA".to_vec());
        m.set_vendors(blobs);
        assert_eq!(m.get_vendor("a.js"), Some(b"AA".to_vec()));
        assert!(m.get_vendor("b.js").is_none());
        // Every app-scoped method errors NotFound for unknown app.
        assert!(matches!(
            m.get_module("no", "p"),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            m.get_snapshot_asset("no", "h", "p"),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(m.subscribe("no"), Err(FoundryError::NotFound(_))));
        assert!(matches!(
            m.subscribe_with_build("no"),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            m.list_errors("no"),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            m.get_module_status("no"),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            m.list_publishes("no"),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            m.lifecycle_status("no"),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            m.publish_app("no"),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            m.rollback_app("no", 1),
            Err(FoundryError::NotFound(_))
        ));
        let client = ClientError {
            message: "boom".into(),
            stack: String::new(),
            source: String::new(),
            at: Utc::now(),
        };
        assert!(matches!(
            m.report_client_error("no", client),
            Err(FoundryError::NotFound(_))
        ));
        let st = ModuleStatus {
            module_id: "m".into(),
            status: "ok".into(),
            error: String::new(),
            reported_at: Utc::now(),
        };
        assert!(matches!(
            m.report_module_status("no", st),
            Err(FoundryError::NotFound(_))
        ));
    }

    #[test]
    fn put_source_creates_app_tracks_rev_and_module_errors() {
        let m = PreviewManager::new(String::new());
        let comp =
            run_blocking(m.put_source("app", "src/a.js", "export const a=1;".into(), Some(5)))
                .unwrap();
        assert_eq!(comp.path, "src/a.js");
        assert!(!comp.source_sha.is_empty());
        assert_eq!(comp.artifact, b"export const a=1;");
        assert!(!comp.artifact_sha.is_empty());
        assert!(comp.build_error.is_none());
        assert_eq!(
            m.get_module("app", "src/a.js").unwrap(),
            b"export const a=1;"
        );
        assert!(matches!(
            m.get_module("app", "nope"),
            Err(FoundryError::NotFound(_))
        ));
        // Default template has no </head>; lower rev must not regress source_rev.
        let page = m.render_page("app").unwrap();
        assert!(page.contains("<div id=\"root\">"));
        run_blocking(m.put_source("app", "src/b.js", "export const b=2;".into(), Some(3))).unwrap();
        run_blocking(m.put_source("app", "src/b.js", "export const b=3;".into(), None)).unwrap();
        let lc = m.lifecycle_status("app").unwrap();
        assert_eq!(lc["source_revision"], 5);
        assert_eq!(lc["components"], 2);
        assert_eq!(lc["build"], 3);
        // Security block does not create/overwrite.
        let err = run_blocking(m.put_source("app", "src/a.js", "document.cookie".into(), Some(99)));
        assert!(matches!(err, Err(FoundryError::BadRequest(_))));
        assert_eq!(
            m.get_module("app", "src/a.js").unwrap(),
            b"export const a=1;"
        );
        assert_eq!(m.lifecycle_status("app").unwrap()["source_revision"], 5);
        assert!(run_blocking(m.put_source("newapp", "x.js", "window.top".into(), None)).is_err());
        assert!(m.lifecycle_status("newapp").is_err());
    }

    #[test]
    fn put_source_reload_and_error_events_via_subscribe() {
        let m = mgr_with_transformer(
            br#"{"ok":false,"error":"bad syntax","line":3,"column":7}"#.to_vec(),
        );
        m.put_app("eapp", "tpl".into(), HashMap::new());
        let (build_at_sub, mut rx) = m.subscribe_with_build("eapp").unwrap();
        assert_eq!(build_at_sub, 1);
        // Failing transform -> error event + stored build_error.
        let comp = run_blocking(m.put_source("eapp", "a.js", "broken".into(), None)).unwrap();
        assert!(comp.artifact.is_empty());
        assert!(comp.artifact_sha.is_empty());
        let be = comp.build_error.clone().unwrap();
        assert_eq!(
            (be.error.as_str(), be.file.as_str(), be.line, be.column),
            ("bad syntax", "a.js", 3, 7)
        );
        let ev = rx.try_recv().unwrap();
        assert_eq!(ev.kind, "error");
        assert_eq!(ev.data.unwrap()["error"], "bad syntax");
        // put_app sends reload with build.
        m.put_app("eapp", "tpl2".into(), HashMap::new());
        let ev2 = rx.try_recv().unwrap();
        assert_eq!(ev2.kind, "reload");
        assert_eq!(ev2.data.unwrap()["build"], 3); // put_app(1)+put_source(1)+put_app(1)
        let mut rx2 = m.subscribe("eapp").unwrap();
        let ok_mgr = mgr_with_transformer(br#"{"ok":true,"js":"TRANSFORMED"}"#.to_vec());
        ok_mgr.put_app("z", "t".into(), HashMap::new());
        let mut rx3 = ok_mgr.subscribe("z").unwrap();
        let c = run_blocking(ok_mgr.put_source("z", "a.js", "src".into(), None)).unwrap();
        assert_eq!(c.artifact, b"TRANSFORMED");
        let ev3 = rx3.try_recv().unwrap();
        assert_eq!(ev3.kind, "reload");
        assert_eq!(ev3.data.unwrap()["path"], "a.js");
        let _ = &mut rx2;
    }

    #[test]
    fn transform_fallbacks_error_defaults_and_empty_js() {
        // ok:false without error/line/column -> defaults.
        let m = mgr_with_transformer(br#"{"ok":false}"#.to_vec());
        let c = run_blocking(m.put_source("a", "f.js", "src".into(), None)).unwrap();
        let be = c.build_error.unwrap();
        assert_eq!(
            (be.error.as_str(), be.line, be.column),
            ("transform error", 0, 0)
        );
        // ok:true without js -> empty artifact, no error.
        let m2 = mgr_with_transformer(br#"{"ok":true}"#.to_vec());
        let c2 = run_blocking(m2.put_source("a", "f.js", "src".into(), None)).unwrap();
        assert!(c2.artifact.is_empty() && c2.artifact_sha.is_empty() && c2.build_error.is_none());
        // Invoker error -> built-in fallback serves source.
        let m3 = PreviewManager::new(String::new());
        m3.set_transformer(Arc::new(ErrInvoker));
        let c3 = run_blocking(m3.put_source("a", "f.js", "raw".into(), None)).unwrap();
        assert_eq!(c3.artifact, b"raw");
        // Non-JSON response -> fallback.
        let m4 = mgr_with_transformer(b"not json".to_vec());
        let c4 = run_blocking(m4.put_source("a", "f.js", "raw2".into(), None)).unwrap();
        assert_eq!(c4.artifact, b"raw2");
    }

    #[test]
    fn replace_sources_atomicity_rev_and_clearing() {
        let m = PreviewManager::new(String::new());
        let files = vec![
            ("a.js".to_string(), "A".to_string()),
            ("b.js".to_string(), "B".to_string()),
        ];
        assert_eq!(
            run_blocking(m.replace_sources("app", &files, Some(10))).unwrap(),
            2
        );
        assert_eq!(m.get_module("app", "a.js").unwrap(), b"A");
        // One bad file -> whole batch rejected, old tree untouched.
        let bad = vec![
            ("a.js".to_string(), "A2".to_string()),
            ("c.js".to_string(), "Function('x')".to_string()),
        ];
        assert!(run_blocking(m.replace_sources("app", &bad, Some(99))).is_err());
        assert_eq!(m.get_module("app", "a.js").unwrap(), b"A");
        assert!(m.get_module("app", "c.js").is_err());
        assert_eq!(m.lifecycle_status("app").unwrap()["source_revision"], 10);
        // Success clears previous components; lower rev ignored.
        let files2 = vec![("only.js".to_string(), "ONLY".to_string())];
        assert_eq!(
            run_blocking(m.replace_sources("app", &files2, Some(4))).unwrap(),
            1
        );
        assert!(m.get_module("app", "a.js").is_err());
        assert_eq!(m.lifecycle_status("app").unwrap()["components"], 1);
        // Empty batch creates app with zero components.
        assert_eq!(
            run_blocking(m.replace_sources("empty", &[], None)).unwrap(),
            0
        );
        assert_eq!(m.lifecycle_status("empty").unwrap()["components"], 0);
    }

    #[test]
    fn client_errors_capped_at_50_and_module_status() {
        let m = PreviewManager::new(String::new());
        m.put_app("app", "t".into(), HashMap::new());
        for i in 0..55 {
            m.report_client_error(
                "app",
                ClientError {
                    message: format!("e{i}"),
                    stack: "s".into(),
                    source: String::new(),
                    at: Utc::now(),
                },
            )
            .unwrap();
        }
        let listed = m.list_errors("app").unwrap();
        let errs = listed["client_errors"].as_array().unwrap();
        assert_eq!(errs.len(), 50);
        assert_eq!(errs[0]["message"], "e5");
        assert_eq!(errs[49]["message"], "e54");
        assert!(listed["build_errors"].as_array().unwrap().is_empty());
        // Module status insert + overwrite by module_id.
        let mk = |status: &str| ModuleStatus {
            module_id: "mod1".into(),
            status: status.into(),
            error: if status == "error" {
                "bad".into()
            } else {
                String::new()
            },
            reported_at: Utc::now(),
        };
        m.report_module_status("app", mk("ok")).unwrap();
        m.report_module_status("app", mk("error")).unwrap();
        m.report_module_status(
            "app",
            ModuleStatus {
                module_id: "mod2".into(),
                status: "ok".into(),
                error: String::new(),
                reported_at: Utc::now(),
            },
        )
        .unwrap();
        let sts = m.get_module_status("app").unwrap();
        assert_eq!(sts.len(), 2);
        assert!(
            sts.iter()
                .any(|s| s.module_id == "mod1" && s.status == "error" && s.error == "bad")
        );
    }

    #[test]
    fn publish_rollback_snapshot_and_build_error_gate() {
        let m = PreviewManager::new(String::new());
        run_blocking(m.put_source("app", "a.js", "A".into(), None)).unwrap();
        run_blocking(m.put_source("app", "b.js", "B".into(), None)).unwrap();
        let rec = m.publish_app("app").unwrap();
        assert!(rec.id.starts_with("ppub-") && rec.id.len() == 17);
        assert_eq!((rec.version, rec.kind.as_str()), (1, "publish"));
        assert!(!rec.bundle_hash.is_empty());
        assert_eq!(
            m.get_snapshot_asset("app", &rec.bundle_hash, "a.js")
                .unwrap(),
            b"A"
        );
        assert_eq!(
            m.get_snapshot_asset("app", &rec.bundle_hash, "b.js")
                .unwrap(),
            b"B"
        );
        assert!(matches!(
            m.get_snapshot_asset("app", &rec.bundle_hash, "nope"),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            m.get_snapshot_asset("app", "deadbeef", "a.js"),
            Err(FoundryError::NotFound(_))
        ));
        // Second publish after change -> version 2, different hash.
        run_blocking(m.put_source("app", "a.js", "A2".into(), None)).unwrap();
        let rec2 = m.publish_app("app").unwrap();
        assert_eq!(rec2.version, 2);
        assert_ne!(rec2.bundle_hash, rec.bundle_hash);
        let pubs = m.list_publishes("app").unwrap();
        assert_eq!(pubs.len(), 2);
        assert_eq!(pubs[1].id, rec2.id);
        // Rollback to v1 creates new record kind=rollback reusing v1 hash.
        let rb = m.rollback_app("app", 1).unwrap();
        assert_eq!((rb.version, rb.kind.as_str()), (3, "rollback"));
        assert_eq!(rb.bundle_hash, rec.bundle_hash);
        assert_eq!(m.list_publishes("app").unwrap().len(), 3);
        assert!(matches!(
            m.rollback_app("app", 99),
            Err(FoundryError::NotFound(_))
        ));
        let lc = m.lifecycle_status("app").unwrap();
        assert_eq!(lc["publishes"], 3);
        assert_eq!(lc["latest_publish"]["version"], 3);
        assert_eq!(lc["app"], "app");
        // Build-error component blocks publish.
        let bad = mgr_with_transformer(br#"{"ok":false,"error":"nope"}"#.to_vec());
        run_blocking(bad.put_source("x", "a.js", "src".into(), None)).unwrap();
        assert!(matches!(
            bad.publish_app("x"),
            Err(FoundryError::BadRequest(_))
        ));
        let le = bad.list_errors("x").unwrap();
        assert_eq!(le["build_errors"].as_array().unwrap().len(), 1);
        assert_eq!(le["build_errors"][0]["error"], "nope");
        // Empty app publishes (hash of empty input).
        let m2 = PreviewManager::new(String::new());
        m2.put_app("empty", "t".into(), HashMap::new());
        let r = m2.publish_app("empty").unwrap();
        assert_eq!(r.bundle_hash, sha256_hex(b""));
    }

    #[test]
    fn structs_serde_roundtrip_and_skips() {
        let be = BuildError {
            error: "e".into(),
            file: String::new(),
            line: 0,
            column: 0,
        };
        let j = serde_json::to_value(&be).unwrap();
        assert!(
            j.get("file").is_none() && j["line"] == 0 && j["column"] == 0,
            "{j}"
        );
        let be2: BuildError = serde_json::from_value(serde_json::json!({"error":"x"})).unwrap();
        assert_eq!((be2.file.as_str(), be2.line, be2.column), ("", 0, 0));
        let ce = ClientError {
            message: "m".into(),
            stack: String::new(),
            source: String::new(),
            at: Utc::now(),
        };
        let cj = serde_json::to_value(&ce).unwrap();
        assert!(cj.get("stack").is_none() && cj.get("source").is_none());
        let comp = Component {
            path: "p".into(),
            source_sha: "s".into(),
            artifact_sha: String::new(),
            build_error: None,
            updated_at: Utc::now(),
            source: "SECRET_SRC".into(),
            artifact: b"SECRET_ART".to_vec(),
        };
        let compj = serde_json::to_value(&comp).unwrap().to_string();
        assert!(
            !compj.contains("SECRET_SRC")
                && !compj.contains("SECRET_ART")
                && !compj.contains("artifact_sha")
        );
        let ev = PreviewEvent {
            kind: "reload".into(),
            data: None,
        };
        let evj = serde_json::to_value(&ev).unwrap();
        assert_eq!(evj["type"], "reload");
        assert!(evj.get("data").is_none());
        let ev2: PreviewEvent =
            serde_json::from_value(serde_json::json!({"type":"hello"})).unwrap();
        assert_eq!(ev2.kind, "hello");
        let ms = ModuleStatus {
            module_id: "m".into(),
            status: "ok".into(),
            error: String::new(),
            reported_at: Utc::now(),
        };
        assert!(serde_json::to_value(&ms).unwrap().get("error").is_none());
        let pr = PreviewPublishRecord {
            id: "ppub-x".into(),
            version: 1,
            bundle_hash: "h".into(),
            created_at: Utc::now(),
            kind: "publish".into(),
        };
        let pr2: PreviewPublishRecord =
            serde_json::from_value(serde_json::to_value(&pr).unwrap()).unwrap();
        assert_eq!(pr2.bundle_hash, "h");
        let sf = SecurityFinding {
            rule: "r".into(),
            path: "p".into(),
            message: "m".into(),
        };
        assert_eq!(
            serde_json::from_value::<SecurityFinding>(serde_json::to_value(&sf).unwrap())
                .unwrap()
                .rule,
            "r"
        );
    }

    #[test]
    fn scanner_member_access_variants() {
        let bad = [
            "document.cookie",
            "document?.cookie",
            "document?.[\"cookie\"]",
            "document['cookie']",
            "document[`cookie`]",
            "document[\"coo\"+\"kie\"]",
            "document /*c*/ . cookie",
            "window.top",
            "window?.top",
            "self.top",
            "globalThis.top",
            "window['top']",
            "window[`to`+`p`]",
            "new Function('x')",
            "Function ('x')",
            "const f = Function\n('x')",
            "${document.cookie}",
            "`${window.top}`",
            "`a${`b${document.cookie}`}`",
        ];
        for src in bad {
            assert!(
                !scan_source_security("a.js", src).is_empty(),
                "expected finding: {src}"
            );
        }
        let good = [
            "document.other",
            "document[\"cook\"]",
            "document[\"cookie2\"]",
            "document[0]",
            "document",
            "document.",
            "document[\"cookie\"",
            "window.topmost",
            "self.other",
            "mywindow.top",
            "windowpane.top",
            "Function",
            "Function.name",
            "myFunction('x')",
            "function('x')",
            "const s = 'document.cookie'",
            "const s = \"window.top\"",
            "/* document.cookie */ 1",
            "// window.top\n1",
            "obj.cookie",
            "document[\"cookie\" + suffix]",
            "document[prefix + \"cookie\"]",
        ];
        for src in good {
            assert!(
                scan_source_security("a.js", src).is_empty(),
                "expected clean: {src}"
            );
        }
        // Rule names / aggregation: all three rules can fire together.
        let all = scan_source_security("a.js", "document.cookie; window.top; Function('x')")
            .iter()
            .map(|f| f.rule.clone())
            .collect::<Vec<_>>();
        assert_eq!(
            all,
            vec!["no_document_cookie", "no_parent_window", "no_eval"]
        );
        // Current scanner also flags member `x.Function(` (no receiver exclusion).
        assert!(!scan_source_security("a.js", "x.Function('y')").is_empty());
        let f = &scan_source_security("my/path.js", "window.top")[0];
        assert_eq!(f.path, "my/path.js");
    }

    #[test]
    fn scanner_regex_string_template_and_control_contexts() {
        // Regex literal in expression-start positions hides its contents.
        for src in [
            "const r = /window.top/;",
            "return /document.cookie/",
            "const r = x ? /Function(/ : 1;",
            "if (/document/.test(s)) {}",
            "while (/x/.test(y)) {}",
            "const r = [/document.cookie/];",
            "const r = !/a\\/b document.cookie/;",
            "const r = /[/] document.cookie/;",
            "const r = /unterminated",
            "throw /document.cookie/",
            "typeof /document.cookie/",
            "const r = /a/g; const s=1;",
            "do {} while (x); /document.cookie/",
        ] {
            assert!(
                scan_source_security("a.js", src).is_empty(),
                "regex inert: {src}"
            );
        }
        // `/` after a value token is division, so following accesses are scanned.
        for src in [
            "x = a / b / c; document.cookie;",
            "const y = (a+b) / c; window.top;",
            "const o = {}; const z = o / 1; document.cookie",
            "delete /x/; document.cookie",
            "new /x/; Function('a')",
            "case /x/: document.cookie;",
            "const r = /a\n document.cookie;",
        ] {
            assert!(
                !scan_source_security("a.js", src).is_empty(),
                "scanned: {src}"
            );
        }
        // Division after value tokens still scans the following member access.
        assert!(
            !scan_source_security("a.js", "const v = arr[i] / document.cookie.length").is_empty()
        );
        assert!(!scan_source_security("a.js", "const v = (a) / window.top").is_empty());
        // Keyword-then-regex: contents inert.
        assert!(
            scan_source_security("a.js", "return /document.cookie/").is_empty(),
            "kw regex"
        );
        // Control-header close enables regex; normal paren close does not.
        assert!(scan_source_security("a.js", "if (x) /document.cookie/.test(y);").is_empty());
        // '}' then '/' is punct not regex-start per prev_allows_regex.
        assert!(!scan_source_security("a.js", "const o={}; o / document.cookie").is_empty());
        // Strings (unterminated / escaped quotes) stay inert; following code scanned.
        assert!(scan_source_security("a.js", "const s='it\\'s document.cookie';").is_empty());
        assert!(scan_source_security("a.js", "const s='unterminated document.cookie").is_empty());
        assert!(!scan_source_security("a.js", "const s='x'; document.cookie").is_empty());
        // Numbers and $-identifiers tokenize without hiding following code.
        assert!(!scan_source_security("a.js", "const n=1_000.5e3; document.cookie").is_empty());
        assert!(!scan_source_security("a.js", "const $_x1=1; window.top").is_empty());
        // Line comment ends at LS/PS too.
        assert!(!scan_source_security("a.js", "// hidden\u{2028}document.cookie").is_empty());
        assert!(!scan_source_security("a.js", "// hidden\u{2029}window.top").is_empty());
        // Unterminated block comment / template swallow rest harmlessly.
        assert!(scan_source_security("a.js", "/* document.cookie").is_empty());
        assert!(scan_source_security("a.js", "const s=`unterminated document.cookie").is_empty());
        assert!(scan_source_security("a.js", "const s=`esc\\` document.cookie`;").is_empty());
    }

    #[test]
    fn scanner_escapes_decoding_and_depth_limit() {
        // Every simple escape inside a string token (no findings, tokenizer survives).
        let src = r#"const s = "a\nb\rc\td\be\ff\vg\0h\a\\"; document.cookie;"#;
        assert!(!scan_source_security("a.js", src).is_empty());
        // Line continuations LF and CRLF inside bracket string.
        assert!(!scan_source_security("a.js", "const c=document[\"cook\\\nie\"];").is_empty());
        assert!(!scan_source_security("a.js", "const c=document[\"cook\\\r\nie\"];").is_empty());
        // Invalid/short escapes fall back without panicking and do not match.
        for expr in [
            r#"document["\xZZookie"]"#,
            r#"document["\x6"]"#,
            r#"document["\u12"]"#,
            r#"document["\uD800x"]"#,
            r#"document["\u{110000}"]"#,
            r#"document["\u{}"]"#,
            r#"document["\u{63"]"#,
            r#"document["\u{1234567}"]"#,
        ] {
            assert!(
                scan_source_security("a.js", expr).is_empty(),
                "expected clean {expr}"
            );
        }
        // Valid escapes decode to prop name.
        assert!(
            !scan_source_security("a.js", r#"document["\x63\x6f\x6f\x6b\x69\x65"]"#).is_empty()
        );
        assert!(!scan_source_security("a.js", r#"document["\u0063\u006fokie"]"#).is_empty());
        assert!(!scan_source_security("a.js", "const s=`\\x63ook`; document.cookie").is_empty());
        // Deeply nested template interpolation trips depth guard as sole finding.
        let mut nested = "document.cookie".to_string();
        for _ in 0..70 {
            nested = format!("`${{{nested}}}`");
        }
        let findings = scan_source_security("deep.js", &nested);
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].rule, "max_nesting_depth");
        assert_eq!(findings[0].path, "deep.js");
        // Shallow nesting still scans interpolation contents.
        let mut shallow = "window.top".to_string();
        for _ in 0..5 {
            shallow = format!("`${{{shallow}}}`");
        }
        assert!(!scan_source_security("a.js", &shallow).is_empty());
        // Direct tokenizer/decode helpers (private fallbacks).
        assert!(prev_allows_regex(None));
        assert!(prev_allows_regex(Some(&JsTok::Punct('('))));
        assert!(!prev_allows_regex(Some(&JsTok::Punct(')'))));
        assert!(!prev_allows_regex(Some(&JsTok::Punct(']'))));
        assert!(!prev_allows_regex(Some(&JsTok::Punct('}'))));
        assert!(prev_allows_regex(Some(&JsTok::ControlHeaderClose)));
        assert!(prev_allows_regex(Some(&JsTok::Ident("return".into()))));
        assert!(!prev_allows_regex(Some(&JsTok::Ident("foo".into()))));
        assert!(!prev_allows_regex(Some(&JsTok::Str("s".into()))));
        assert!(!prev_allows_regex(Some(&JsTok::Number)));
        assert!(!prev_allows_regex(Some(&JsTok::Regex)));
        assert_eq!(decode_hex_digits(&['g'], 0, 1), None);
        assert_eq!(decode_hex_digits(&['a'], 0, 5), None);
        assert_eq!(decode_hex_digits(&['f', 'f'], 0, 2), Some(255));
        assert!(member_access_matches(
            &[JsTok::Punct('.'), JsTok::Ident("cookie".into())],
            "cookie"
        ));
        assert!(!member_access_matches(&[], "cookie"));
        assert!(!member_access_matches(
            &[JsTok::Punct('['), JsTok::Str("cookie".into())],
            "cookie"
        ));
        assert!(!member_access_matches(
            &[JsTok::Punct('['), JsTok::Number, JsTok::Punct(']')],
            "cookie"
        ));
        assert!(!member_access_matches(&[JsTok::Punct('?')], "cookie"));
    }
}
