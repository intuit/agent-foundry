use std::collections::HashMap;
use std::sync::RwLock;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::binding;
use crate::error::{FoundryError, Result};

pub const DEFAULT_MAX_INGOT_MEMORY_MB: u32 = 512;
pub const DEFAULT_MAX_INGOT_TIMEOUT_MS: u32 = 300_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Ingot {
    pub name: String,
    pub version: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub language: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub owner: String,
    pub status: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub resource_limits: ResourceLimits,
    #[serde(skip)]
    pub wasm_bytes: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ResourceLimits {
    #[serde(default = "default_memory_mb")]
    pub memory_mb: u32,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_hosts: Vec<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub allowed_paths: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub config: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bindings: Vec<String>,
}

fn default_memory_mb() -> u32 {
    64
}

fn default_timeout_ms() -> u32 {
    5000
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            memory_mb: 64,
            timeout_ms: 5000,
            allowed_hosts: Vec::new(),
            allowed_paths: HashMap::new(),
            config: HashMap::new(),
            bindings: Vec::new(),
        }
    }
}

impl ResourceLimits {
    /// Resolves zero values to their configured defaults so callers always validate effective limits.
    pub fn resolve_defaults(&mut self) {
        if self.memory_mb == 0 {
            self.memory_mb = default_memory_mb();
        }
        if self.timeout_ms == 0 {
            self.timeout_ms = default_timeout_ms();
        }
    }

    pub fn validate(&self) -> Result<()> {
        if !self.allowed_paths.is_empty() {
            return Err(FoundryError::BadRequest(
                "WASI host directory mounts are disabled".into(),
            ));
        }
        let mut eff = self.clone();
        eff.resolve_defaults();
        let max_mem = std::env::var("FOUNDRY_MAX_INGOT_MEMORY_MB")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_MAX_INGOT_MEMORY_MB);
        let max_timeout = std::env::var("FOUNDRY_MAX_INGOT_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_MAX_INGOT_TIMEOUT_MS);

        if eff.memory_mb > max_mem {
            return Err(FoundryError::BadRequest(format!(
                "resource_limits.memory_mb ({}) exceeds ceiling ({max_mem})",
                eff.memory_mb
            )));
        }
        if eff.timeout_ms > max_timeout {
            return Err(FoundryError::BadRequest(format!(
                "resource_limits.timeout_ms ({}) exceeds ceiling ({max_timeout})",
                eff.timeout_ms
            )));
        }
        binding::validate_names(&eff.bindings)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateIngotRequest {
    pub name: String,
    #[serde(default)]
    pub language: String,
    #[serde(default)]
    pub owner: String,
    #[serde(default)]
    pub wasm_base64: String,
    #[serde(default)]
    pub resource_limits: Option<ResourceLimits>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateIngotRequest {
    #[serde(default)]
    pub wasm_base64: String,
    #[serde(default)]
    pub resource_limits: Option<ResourceLimits>,
}

/// Content-addressed SHA-256 hex digest helper.
pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

/// Maximum ingot name length (bytes) so JSON-escaped PostgreSQL NOTIFY
/// envelopes stay well below the 8000-byte `pg_notify` payload limit.
pub const MAX_INGOT_NAME_LEN: usize = 256;

#[derive(Debug, Clone)]
struct IngotEntry {
    ingot: Ingot,
    generation: u64,
}

pub fn validate_ingot_name(name: &str, ctx: &str) -> Result<()> {
    if name.trim().is_empty() || name.contains('\0') {
        return Err(FoundryError::BadRequest(format!(
            "{ctx}: name must be non-empty and must not contain NUL (U+0000)"
        )));
    }
    if name.len() > MAX_INGOT_NAME_LEN {
        return Err(FoundryError::BadRequest(format!(
            "{ctx}: ingot name exceeds maximum length of {MAX_INGOT_NAME_LEN} bytes"
        )));
    }
    Ok(())
}

/// Thread-safe in-memory Ingot registry (rehydrated from snapshot store at boot).
#[derive(Debug, Default)]
pub struct IngotRegistry {
    ingots: RwLock<HashMap<String, IngotEntry>>,
    next_gen: std::sync::atomic::AtomicU64,
}

impl IngotRegistry {
    pub fn new() -> Self {
        Self {
            ingots: RwLock::new(HashMap::new()),
            next_gen: std::sync::atomic::AtomicU64::new(1),
        }
    }

    fn alloc_gen(&self) -> u64 {
        self.next_gen
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            .max(1)
    }

    pub fn register(&self, mut ingot: Ingot) -> Result<Ingot> {
        validate_ingot_name(&ingot.name, "ingot")?;
        ingot.resource_limits.resolve_defaults();
        ingot.resource_limits.validate()?;

        let mut guard = self.ingots.write().expect("registry lock poisoned");
        if guard.contains_key(&ingot.name) {
            return Err(FoundryError::Conflict(format!(
                "ingot {:?} already exists",
                ingot.name
            )));
        }
        let now = Utc::now();
        ingot.version = 1;
        ingot.status = "active".to_string();
        ingot.created_at = now;
        ingot.updated_at = now;
        let generation = self.alloc_gen();
        guard.insert(
            ingot.name.clone(),
            IngotEntry {
                ingot: ingot.clone(),
                generation,
            },
        );
        Ok(ingot)
    }

    pub fn get(&self, name: &str) -> Result<Ingot> {
        let guard = self.ingots.read().expect("registry lock poisoned");
        guard
            .get(name)
            .map(|e| e.ingot.clone())
            .ok_or_else(|| FoundryError::NotFound(format!("ingot {name:?} not found")))
    }

    /// Returns the number of registered ingots without copying WASM bytes.
    pub fn count(&self) -> usize {
        self.ingots.read().expect("registry lock poisoned").len()
    }

    /// Returns metadata projections of all registered ingots without cloning `wasm_bytes`.
    pub fn list_metadata(&self) -> Vec<Ingot> {
        let guard = self.ingots.read().expect("registry lock poisoned");
        let mut items: Vec<Ingot> = guard
            .values()
            .map(|e| {
                let i = &e.ingot;
                Ingot {
                    name: i.name.clone(),
                    version: i.version,
                    language: i.language.clone(),
                    owner: i.owner.clone(),
                    status: i.status.clone(),
                    created_at: i.created_at,
                    updated_at: i.updated_at,
                    resource_limits: i.resource_limits.clone(),
                    wasm_bytes: Vec::new(),
                }
            })
            .collect();
        items.sort_by(|a, b| a.name.cmp(&b.name));
        items
    }

    pub fn list(&self) -> Vec<Ingot> {
        let guard = self.ingots.read().expect("registry lock poisoned");
        let mut items: Vec<Ingot> = guard.values().map(|e| e.ingot.clone()).collect();
        items.sort_by(|a, b| a.name.cmp(&b.name));
        items
    }

    pub fn update(
        &self,
        name: &str,
        wasm_bytes: Vec<u8>,
        limits: Option<ResourceLimits>,
    ) -> Result<Ingot> {
        self.update_tracked(name, wasm_bytes, limits)
            .map(|(updated, _, _)| updated)
    }

    /// Updates an ingot in place and returns `(updated, previous, generation)`
    /// so rollback via `restore_if_matches` cannot clobber a recreated entry.
    pub fn update_tracked(
        &self,
        name: &str,
        wasm_bytes: Vec<u8>,
        limits: Option<ResourceLimits>,
    ) -> Result<(Ingot, Ingot, u64)> {
        let resolved_limits = match limits {
            Some(mut rl) => {
                rl.resolve_defaults();
                rl.validate()?;
                Some(rl)
            }
            None => None,
        };
        let mut guard = self.ingots.write().expect("registry lock poisoned");
        let entry = guard
            .get_mut(name)
            .ok_or_else(|| FoundryError::NotFound(format!("ingot {name:?} not found")))?;
        let previous = entry.ingot.clone();
        entry.ingot.version += 1;
        entry.ingot.wasm_bytes = wasm_bytes;
        if let Some(rl) = resolved_limits {
            entry.ingot.resource_limits = rl;
        }
        entry.ingot.updated_at = Utc::now();
        Ok((entry.ingot.clone(), previous, entry.generation))
    }

    /// Inserts an ingot without mutating version, status, or timestamps (for startup hydration).
    /// Enforces current resource-limit ceilings so lowered ceilings take effect on restart.
    pub fn restore(&self, mut ingot: Ingot) -> Result<()> {
        validate_ingot_name(&ingot.name, "restore")?;
        ingot.resource_limits.resolve_defaults();
        ingot.resource_limits.validate()?;
        self.install_validated(ingot);
        Ok(())
    }

    /// Infallibly installs an already-validated ingot into the live in-memory
    /// registry (used when callers have already run `validate_ingot_name`,
    /// `resolve_defaults`, and `resource_limits.validate()` before committing).
    pub fn install_validated(&self, ingot: Ingot) {
        let mut guard = self.ingots.write().expect("registry lock poisoned");
        let generation = self.alloc_gen();
        guard.insert(ingot.name.clone(), IngotEntry { ingot, generation });
    }

    /// Conditionally restores `ingot` only if the currently live entry for
    /// `ingot.name` still has version == `expected_current_version` AND
    /// matches `expected_generation` (so a delete+recreate reaching the same
    /// version cannot be clobbered).
    pub fn restore_if_version(
        &self,
        mut ingot: Ingot,
        expected_current_version: i32,
        expected_generation: u64,
    ) -> Result<bool> {
        validate_ingot_name(&ingot.name, "restore")?;
        ingot.resource_limits.resolve_defaults();
        ingot.resource_limits.validate()?;
        let mut guard = self.ingots.write().expect("registry lock poisoned");
        let matches = guard
            .get(&ingot.name)
            .map(|cur| {
                cur.ingot.version == expected_current_version
                    && cur.generation == expected_generation
            })
            .unwrap_or(false);
        if !matches {
            return Ok(false);
        }
        guard.insert(
            ingot.name.clone(),
            IngotEntry {
                ingot,
                generation: expected_generation,
            },
        );
        Ok(true)
    }

    pub fn delete(&self, name: &str) -> Result<()> {
        let mut guard = self.ingots.write().expect("registry lock poisoned");
        guard
            .remove(name)
            .map(|_| ())
            .ok_or_else(|| FoundryError::NotFound(format!("ingot {name:?} not found")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resource_limits_reject_allowed_paths_for_standalone_runtime() {
        let limits = ResourceLimits {
            allowed_paths: HashMap::from([("example".into(), "guest".into())]),
            ..Default::default()
        };
        assert!(limits.validate().is_err());
    }

    #[test]
    fn crud_lifecycle() {
        let reg = IngotRegistry::new();
        let ing = Ingot {
            name: "echo".into(),
            version: 0,
            language: "rust".into(),
            owner: "dev".into(),
            status: String::new(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
            resource_limits: ResourceLimits::default(),
            wasm_bytes: vec![0, 97, 115, 109],
        };
        let created = reg.register(ing.clone()).unwrap();
        assert_eq!(created.version, 1);
        assert_eq!(created.status, "active");
        assert!(matches!(reg.register(ing), Err(FoundryError::Conflict(_))));

        let updated = reg.update("echo", vec![1, 2, 3], None).unwrap();
        assert_eq!(updated.version, 2);
        assert_eq!(reg.get("echo").unwrap().wasm_bytes, vec![1, 2, 3]);
        assert_eq!(reg.list().len(), 1);
        reg.delete("echo").unwrap();
        assert!(matches!(reg.get("echo"), Err(FoundryError::NotFound(_))));
        assert!(matches!(reg.delete("echo"), Err(FoundryError::NotFound(_))));
    }

    fn ingot(name: &str) -> Ingot {
        Ingot {
            name: name.into(),
            version: 0,
            language: String::new(),
            owner: String::new(),
            status: String::new(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
            resource_limits: ResourceLimits::default(),
            wasm_bytes: vec![9, 9],
        }
    }

    #[test]
    fn name_and_hash_validation() {
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        validate_ingot_name("ok", "ingot").unwrap();
        assert!(validate_ingot_name("", "ingot").is_err());
        assert!(validate_ingot_name("  ", "ingot").is_err());
        assert!(validate_ingot_name("a\0b", "ingot").is_err());
        assert!(validate_ingot_name(&"x".repeat(257), "ingot").is_err());
        validate_ingot_name(&"x".repeat(256), "ingot").unwrap();
        let reg = IngotRegistry::new();
        assert!(reg.register(ingot("")).is_err());
    }

    #[test]
    fn resource_limit_defaults_and_ceilings() {
        let mut limits = ResourceLimits {
            memory_mb: 0,
            timeout_ms: 0,
            ..Default::default()
        };
        limits.resolve_defaults();
        assert_eq!(limits.memory_mb, 64);
        assert_eq!(limits.timeout_ms, 5000);
        limits.validate().unwrap();

        let over_mem = ResourceLimits {
            memory_mb: DEFAULT_MAX_INGOT_MEMORY_MB + 1,
            ..Default::default()
        };
        assert!(matches!(
            over_mem.validate(),
            Err(FoundryError::BadRequest(_))
        ));
        let over_timeout = ResourceLimits {
            timeout_ms: DEFAULT_MAX_INGOT_TIMEOUT_MS + 1,
            ..Default::default()
        };
        assert!(over_timeout.validate().is_err());
        let dup_bindings = ResourceLimits {
            bindings: vec!["a".into(), "a".into()],
            ..Default::default()
        };
        assert!(dup_bindings.validate().is_err());
        let bad_binding = ResourceLimits {
            bindings: vec!["Bad Name".into()],
            ..Default::default()
        };
        assert!(bad_binding.validate().is_err());
    }

    #[test]
    fn restore_update_tracked_and_generation_guards() {
        let reg = IngotRegistry::new();
        assert!(matches!(
            reg.update("ghost", vec![], None),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(reg.get("ghost"), Err(FoundryError::NotFound(_))));

        let mut seeded = ingot("seeded");
        seeded.version = 7;
        reg.restore(seeded).unwrap();
        assert_eq!(reg.count(), 1);
        assert_eq!(reg.get("seeded").unwrap().version, 7);

        reg.register(ingot("zeta")).unwrap();
        reg.register(ingot("alpha")).unwrap();
        let meta = reg.list_metadata();
        assert_eq!(
            meta.iter().map(|i| i.name.as_str()).collect::<Vec<_>>(),
            vec!["alpha", "seeded", "zeta"]
        );
        assert!(meta.iter().all(|i| i.wasm_bytes.is_empty()));
        assert!(reg.list().iter().any(|i| !i.wasm_bytes.is_empty()));

        let (updated, previous, generation) = reg
            .update_tracked(
                "zeta",
                vec![1],
                Some(ResourceLimits {
                    memory_mb: 128,
                    ..Default::default()
                }),
            )
            .unwrap();
        assert_eq!(updated.version, 2);
        assert_eq!(previous.version, 1);
        assert_eq!(updated.resource_limits.memory_mb, 128);

        // Generation mismatch (delete+recreate) must not clobber the live entry.
        reg.delete("zeta").unwrap();
        reg.register(ingot("zeta")).unwrap();
        let mut stale = ingot("zeta");
        stale.version = 2;
        assert!(
            !reg.restore_if_version(stale.clone(), 2, generation)
                .unwrap()
        );
        assert_eq!(reg.get("zeta").unwrap().version, 1);
        // Matching version + generation restores in place.
        let (_, _, live_gen) = reg.update_tracked("zeta", vec![2], None).unwrap();
        stale.wasm_bytes = vec![3];
        assert!(reg.restore_if_version(stale, 2, live_gen).unwrap());
        assert_eq!(reg.get("zeta").unwrap().wasm_bytes, vec![3]);

        // Invalid limits are rejected before mutating.
        let bad = ResourceLimits {
            allowed_paths: HashMap::from([("k".to_string(), "v".to_string())]),
            ..Default::default()
        };
        assert!(reg.update("zeta", vec![], Some(bad)).is_err());
        assert_eq!(reg.get("zeta").unwrap().wasm_bytes, vec![3]);
    }
}
