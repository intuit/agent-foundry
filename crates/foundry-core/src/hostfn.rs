use std::collections::HashMap;
use std::sync::RwLock;

use serde::{Deserialize, Serialize};

const KV_KEY_SEP: char = '\0';
pub const DEFAULT_MAX_KV_ENTRIES_PER_INGOT: usize = 1024;
pub const DEFAULT_MAX_KV_BYTES_PER_INGOT: usize = 4 * 1024 * 1024;

#[derive(Debug, Default)]
struct IngotKvUsage {
    entries: usize,
    bytes: usize,
}

/// Runtime-side state for Foundry's curated host function set: per-Ingot KV
/// store (isolated with `\0` separator), per-Ingot static config fallback, and
/// a log sink.
#[derive(Debug)]
pub struct HostFnProvider {
    kv: RwLock<HashMap<String, Vec<u8>>>,
    kv_usage: RwLock<HashMap<String, IngotKvUsage>>,
    /// Per-ingot generation bumped on `delete_ingot_data` so in-flight
    /// invocations of a deleted ingot can never leak KV writes into a
    /// subsequently registered ingot with the same name.
    kv_generations: RwLock<HashMap<String, u64>>,
    max_kv_entries: usize,
    max_kv_bytes: usize,
    config: RwLock<HashMap<String, HashMap<String, String>>>,
    logs: RwLock<Vec<LogEntry>>,
}

impl Default for HostFnProvider {
    fn default() -> Self {
        Self {
            kv: RwLock::new(HashMap::new()),
            kv_usage: RwLock::new(HashMap::new()),
            kv_generations: RwLock::new(HashMap::new()),
            max_kv_entries: DEFAULT_MAX_KV_ENTRIES_PER_INGOT,
            max_kv_bytes: DEFAULT_MAX_KV_BYTES_PER_INGOT,
            config: RwLock::new(HashMap::new()),
            logs: RwLock::new(Vec::new()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    pub ingot: String,
    pub level: String,
    pub message: String,
}

impl HostFnProvider {
    pub fn new() -> Self {
        Self::default()
    }

    fn scoped_key(ingot_name: &str, key: &str) -> Option<String> {
        if ingot_name.contains('\0') {
            return None;
        }
        Some(format!("{ingot_name}{KV_KEY_SEP}{key}"))
    }

    pub fn log(&self, ingot_name: &str, level: &str, message: &str) {
        tracing::info!(ingot = ingot_name, level = level, "{message}");
        if let Ok(mut logs) = self.logs.write() {
            if logs.len() >= 1000 {
                logs.remove(0);
            }
            logs.push(LogEntry {
                ingot: ingot_name.to_string(),
                level: level.to_string(),
                message: message.to_string(),
            });
        }
    }

    pub fn recent_logs(&self) -> Vec<LogEntry> {
        self.logs.read().map(|g| g.clone()).unwrap_or_default()
    }

    pub fn kv_set(&self, ingot_name: &str, key: &str, value: Vec<u8>) -> bool {
        let Some(sk) = Self::scoped_key(ingot_name, key) else {
            return false;
        };
        let mut guard = self.kv.write().expect("kv lock poisoned");
        let mut usage_guard = self.kv_usage.write().expect("kv_usage lock poisoned");
        let usage = usage_guard.entry(ingot_name.to_string()).or_default();

        let new_entry_bytes = key.len().saturating_add(value.len());
        let (next_entries, next_bytes) = if let Some(prev) = guard.get(&sk) {
            let prev_entry_bytes = key.len().saturating_add(prev.len());
            (
                usage.entries,
                usage
                    .bytes
                    .saturating_sub(prev_entry_bytes)
                    .saturating_add(new_entry_bytes),
            )
        } else {
            (
                usage.entries.saturating_add(1),
                usage.bytes.saturating_add(new_entry_bytes),
            )
        };

        if next_entries > self.max_kv_entries || next_bytes > self.max_kv_bytes {
            return false;
        }
        usage.entries = next_entries;
        usage.bytes = next_bytes;
        guard.insert(sk, value);
        true
    }

    pub fn current_kv_generation(&self, ingot_name: &str) -> u64 {
        let gens = self
            .kv_generations
            .read()
            .expect("kv_generations lock poisoned");
        gens.get(ingot_name).copied().unwrap_or(0)
    }

    /// Generation-scoped KV write. Returns `Ok(true)` on success, `Ok(false)` if
    /// per-ingot KV quota is exceeded, or `Err("ingot deleted")` if the ingot was
    /// deleted after this invocation started.
    pub fn kv_set_for_gen(
        &self,
        ingot_name: &str,
        expected_gen: u64,
        key: &str,
        value: Vec<u8>,
    ) -> std::result::Result<bool, &'static str> {
        let Some(sk) = Self::scoped_key(ingot_name, key) else {
            return Ok(false);
        };
        let new_entry_bytes = key.len().saturating_add(value.len());
        let mut guard = self.kv.write().expect("kv lock poisoned");
        let mut usage_map = self.kv_usage.write().expect("kv_usage lock poisoned");
        let gens = self
            .kv_generations
            .read()
            .expect("kv_generations lock poisoned");
        let cur_gen = gens.get(ingot_name).copied().unwrap_or(0);
        if cur_gen != expected_gen {
            return Err("ingot deleted");
        }
        let usage = usage_map.entry(ingot_name.to_string()).or_default();

        let (next_entries, next_bytes) = if let Some(prev) = guard.get(&sk) {
            let prev_entry_bytes = key.len().saturating_add(prev.len());
            (
                usage.entries,
                usage
                    .bytes
                    .saturating_sub(prev_entry_bytes)
                    .saturating_add(new_entry_bytes),
            )
        } else {
            (
                usage.entries.saturating_add(1),
                usage.bytes.saturating_add(new_entry_bytes),
            )
        };

        if next_entries > self.max_kv_entries || next_bytes > self.max_kv_bytes {
            return Ok(false);
        }
        usage.entries = next_entries;
        usage.bytes = next_bytes;
        guard.insert(sk, value);
        Ok(true)
    }

    pub fn kv_get(&self, ingot_name: &str, key: &str) -> Option<Vec<u8>> {
        let sk = Self::scoped_key(ingot_name, key)?;
        let guard = self.kv.read().expect("kv lock poisoned");
        guard.get(&sk).cloned()
    }

    pub fn kv_get_for_gen(
        &self,
        ingot_name: &str,
        expected_gen: u64,
        key: &str,
    ) -> Option<Vec<u8>> {
        let sk = Self::scoped_key(ingot_name, key)?;
        let guard = self.kv.read().expect("kv lock poisoned");
        let gens = self
            .kv_generations
            .read()
            .expect("kv_generations lock poisoned");
        let cur_gen = gens.get(ingot_name).copied().unwrap_or(0);
        if cur_gen != expected_gen {
            return None;
        }
        guard.get(&sk).cloned()
    }

    pub fn set_config(&self, ingot_name: &str, key: &str, value: &str) {
        let mut guard = self.config.write().expect("config lock poisoned");
        guard
            .entry(ingot_name.to_string())
            .or_default()
            .insert(key.to_string(), value.to_string());
    }

    /// Atomically replaces the entire static config map for `ingot_name`,
    /// removing any keys omitted from `cfg`.
    pub fn replace_config(&self, ingot_name: &str, cfg: &HashMap<String, String>) {
        let mut guard = self.config.write().expect("config lock poisoned");
        if cfg.is_empty() {
            guard.remove(ingot_name);
        } else {
            guard.insert(ingot_name.to_string(), cfg.clone());
        }
    }

    pub fn get_config(&self, ingot_name: &str, key: &str) -> Option<String> {
        let guard = self.config.read().expect("config lock poisoned");
        guard.get(ingot_name).and_then(|m| m.get(key)).cloned()
    }

    pub fn delete_ingot_data(&self, ingot_name: &str) {
        let prefix = format!("{ingot_name}{KV_KEY_SEP}");
        // Acquire locks in canonical order (`kv` -> `kv_usage` -> `kv_generations`)
        // and bump the generation so in-flight invocations of the deleted ingot
        // cannot leak writes into a later ingot registered under the same name.
        {
            let mut kv_guard = self.kv.write().expect("kv lock poisoned");
            let mut usage_guard = self.kv_usage.write().expect("kv_usage lock poisoned");
            let mut gen_guard = self
                .kv_generations
                .write()
                .expect("kv_generations lock poisoned");
            kv_guard.retain(|k, _| !k.starts_with(&prefix));
            usage_guard.remove(ingot_name);
            let entry = gen_guard.entry(ingot_name.to_string()).or_insert(0);
            *entry = entry.wrapping_add(1);
        }
        if let Ok(mut guard) = self.config.write() {
            guard.remove(ingot_name);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ParamKind {
    String,
    Bytes,
    Json,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostFnParam {
    pub name: &'static str,
    pub kind: ParamKind,
    pub doc: &'static str,
}

#[derive(Debug, Clone, Serialize)]
pub struct HostFnSpec {
    pub name: &'static str,
    pub summary: &'static str,
    pub params: &'static [HostFnParam],
    pub ret: Option<HostFnParam>,
    pub notes: &'static str,
    pub resource_limits: &'static [&'static str],
}

/// Canonical single-source-of-truth catalog of Foundry host functions exposed
/// under the `"foundry"` WASM import namespace.
pub const CATALOG: &[HostFnSpec] = &[
    HostFnSpec {
        name: "log_msg",
        summary: "Emit a log line tagged with the calling Ingot's name.",
        params: &[HostFnParam {
            name: "msg",
            kind: ParamKind::String,
            doc: "UTF-8 log message body.",
        }],
        ret: None,
        notes: "Free of side effects in the WASM sandbox; persistence is host-controlled.",
        resource_limits: &[],
    },
    HostFnSpec {
        name: "kv_set",
        summary: "Persist a value in the runtime's per-Ingot key/value store.",
        params: &[
            HostFnParam {
                name: "key",
                kind: ParamKind::String,
                doc: "UTF-8 key namespaced internally per Ingot.",
            },
            HostFnParam {
                name: "value",
                kind: ParamKind::Bytes,
                doc: "Arbitrary bytes.",
            },
        ],
        ret: None,
        notes: "Survives between invocations of the same Ingot; cleared on DELETE /ingots/{name}. Traps the invocation if the per-Ingot KV entry or byte quota is exceeded.",
        resource_limits: &[],
    },
    HostFnSpec {
        name: "kv_get",
        summary: "Read a value previously stored by kv_set under the calling Ingot's namespace.",
        params: &[HostFnParam {
            name: "key",
            kind: ParamKind::String,
            doc: "UTF-8 key.",
        }],
        ret: Some(HostFnParam {
            name: "value",
            kind: ParamKind::Bytes,
            doc: "Stored bytes, or 0 when missing.",
        }),
        notes: "Returns packed (ptr << 32) | len, or 0 when key is absent.",
        resource_limits: &[],
    },
    HostFnSpec {
        name: "get_config",
        summary: "Read a per-Ingot config value (per-call idempotency_key merged over static config).",
        params: &[HostFnParam {
            name: "key",
            kind: ParamKind::String,
            doc: "Config key, e.g. \"idempotency_key\".",
        }],
        ret: Some(HostFnParam {
            name: "value",
            kind: ParamKind::String,
            doc: "Config value, or 0 when unset.",
        }),
        notes: "Per-call idempotency_key overrides static resource_limits.config.",
        resource_limits: &["resource_limits.config"],
    },
    HostFnSpec {
        name: "http_fetch",
        summary: "Make an async outbound HTTP request gated by resource_limits.allowed_hosts.",
        params: &[HostFnParam {
            name: "request",
            kind: ParamKind::Json,
            doc: "JSON envelope: {url, method?, body?, headers?}.",
        }],
        ret: Some(HostFnParam {
            name: "response_body",
            kind: ParamKind::Bytes,
            doc: "Response bytes (capped at 1 MiB), or 0 when denied or failed.",
        }),
        notes: "Empty allowed_hosts denies all egress by default.",
        resource_limits: &["resource_limits.allowed_hosts"],
    },
    HostFnSpec {
        name: "binding_call",
        summary: "Call an operator-configured binding with host-attached credentials.",
        params: &[
            HostFnParam {
                name: "name",
                kind: ParamKind::String,
                doc: "Binding name granted in resource_limits.bindings.",
            },
            HostFnParam {
                name: "request",
                kind: ParamKind::Json,
                doc: "JSON envelope: {method?, path, body?}.",
            },
        ],
        ret: Some(HostFnParam {
            name: "envelope",
            kind: ParamKind::Json,
            doc: "{status, body} or {error, message}.",
        }),
        notes: "Never traps; credentials stay on the host. Draft invocations get no bindings.",
        resource_limits: &["resource_limits.bindings"],
    },
];

pub fn find_host_fn(name: &str) -> Option<&'static HostFnSpec> {
    CATALOG.iter().find(|f| f.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kv_isolation() {
        let p = HostFnProvider::new();
        p.kv_set("a", "b:c", b"v1".to_vec());
        p.kv_set("a:b", "c", b"v2".to_vec());
        assert_eq!(p.kv_get("a", "b:c").unwrap(), b"v1");
        assert_eq!(p.kv_get("a:b", "c").unwrap(), b"v2");
        p.delete_ingot_data("a");
        assert!(p.kv_get("a", "b:c").is_none());
        assert_eq!(p.kv_get("a:b", "c").unwrap(), b"v2");
    }

    #[test]
    fn kv_quota_overwrite_accounting_and_nul_names() {
        let p = HostFnProvider {
            max_kv_entries: 2,
            max_kv_bytes: 10,
            ..HostFnProvider::new()
        };
        assert!(p.kv_set("i", "k1", b"12345".to_vec())); // 2 + 5 = 7 bytes
        assert!(p.kv_set("i", "k2", b"1".to_vec())); // 3 bytes, 2 entries: at quota
        assert!(!p.kv_set("i", "k3", b"x".to_vec())); // 3rd entry rejected
        assert!(!p.kv_set("i", "k1", b"123456789".to_vec())); // grow past bytes
        assert!(p.kv_set("i", "k1", b"12".to_vec())); // shrink: 2+2 + 2+1 = 7
        assert_eq!(p.kv_get("i", "k1").unwrap(), b"12");
        // Quotas are per-ingot.
        assert!(p.kv_set("other", "k", b"12345678".to_vec()));
        // NUL in ingot name is rejected everywhere.
        assert!(!p.kv_set("bad\0ingot", "k", b"v".to_vec()));
        assert!(p.kv_get("bad\0ingot", "k").is_none());
        assert_eq!(
            p.kv_set_for_gen("bad\0ingot", 0, "k", b"v".to_vec()),
            Ok(false)
        );
    }

    #[test]
    fn generations_guard_writes_and_reads_across_delete() {
        let p = HostFnProvider::new();
        assert_eq!(p.current_kv_generation("i"), 0);
        assert_eq!(p.kv_set_for_gen("i", 0, "k", b"v1".to_vec()), Ok(true));
        assert_eq!(p.kv_get_for_gen("i", 0, "k").unwrap(), b"v1");
        assert_eq!(
            p.kv_set_for_gen("i", 99, "k", b"no".to_vec()),
            Err("ingot deleted")
        );
        assert!(p.kv_get_for_gen("i", 99, "k").is_none());
        p.delete_ingot_data("i");
        let generation = p.current_kv_generation("i");
        assert_eq!(generation, 1);
        assert!(p.kv_get("i", "k").is_none());
        // Stale-generation writes stay rejected after re-registering the name.
        assert_eq!(
            p.kv_set_for_gen("i", 0, "k", b"stale".to_vec()),
            Err("ingot deleted")
        );
        assert_eq!(
            p.kv_set_for_gen("i", generation, "k", b"v2".to_vec()),
            Ok(true)
        );
    }

    #[test]
    fn config_set_replace_and_delete() {
        let p = HostFnProvider::new();
        assert!(p.get_config("i", "k").is_none());
        p.set_config("i", "k", "v");
        p.set_config("i", "k2", "v2");
        assert_eq!(p.get_config("i", "k").unwrap(), "v");
        p.replace_config(
            "i",
            &HashMap::from([("only".to_string(), "one".to_string())]),
        );
        assert!(p.get_config("i", "k").is_none());
        assert_eq!(p.get_config("i", "only").unwrap(), "one");
        p.replace_config("i", &HashMap::new());
        assert!(p.get_config("i", "only").is_none());
        p.set_config("i", "k", "v");
        p.set_config("j", "k", "v");
        p.delete_ingot_data("i");
        assert!(p.get_config("i", "k").is_none());
        assert_eq!(p.get_config("j", "k").unwrap(), "v");
    }

    #[test]
    fn log_sink_caps_at_1000_and_catalog_lookup() {
        let p = HostFnProvider::new();
        for n in 0..1005 {
            p.log("i", "info", &format!("m{n}"));
        }
        let logs = p.recent_logs();
        assert_eq!(logs.len(), 1000);
        assert_eq!(logs.first().unwrap().message, "m5");
        assert_eq!(logs.last().unwrap().message, "m1004");
        assert_eq!(logs.last().unwrap().ingot, "i");
        assert_eq!(CATALOG.len(), 6);
        assert_eq!(find_host_fn("kv_get").unwrap().name, "kv_get");
        assert!(find_host_fn("http_fetch").unwrap().ret.is_some());
        assert!(find_host_fn("nope").is_none());
    }
}
