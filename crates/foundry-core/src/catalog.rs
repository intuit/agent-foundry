use std::collections::HashMap;
use std::sync::RwLock;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::{FoundryError, Result};

/// Signed module import manifest entry used by preview / workspace catalog resolution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogEntry {
    pub id: String,
    pub version: String,
    #[serde(default)]
    pub imports: HashMap<String, String>,
    #[serde(default)]
    pub integrity: HashMap<String, String>,
    #[serde(default)]
    pub signature: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Default)]
pub struct MemoryCatalogStore {
    entries: RwLock<HashMap<String, CatalogEntry>>,
}

impl MemoryCatalogStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn put(&self, entry: CatalogEntry) -> Result<()> {
        if entry.id.is_empty() {
            return Err(FoundryError::BadRequest("catalog id required".into()));
        }
        let mut guard = self.entries.write().expect("catalog lock poisoned");
        guard.insert(entry.id.clone(), entry);
        Ok(())
    }

    pub fn get(&self, id: &str) -> Result<CatalogEntry> {
        let guard = self.entries.read().expect("catalog lock poisoned");
        guard
            .get(id)
            .cloned()
            .ok_or_else(|| FoundryError::NotFound(format!("catalog {id:?} not found")))
    }

    pub fn list(&self) -> Vec<CatalogEntry> {
        let guard = self.entries.read().expect("catalog lock poisoned");
        guard.values().cloned().collect()
    }

    pub fn resolve_import(&self, catalog_id: &str, specifier: &str) -> Result<String> {
        let entry = self.get(catalog_id)?;
        entry.imports.get(specifier).cloned().ok_or_else(|| {
            FoundryError::NotFound(format!("specifier {specifier:?} not in catalog"))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str) -> CatalogEntry {
        CatalogEntry {
            id: id.into(),
            version: "1.0.0".into(),
            imports: HashMap::from([("mod-a".into(), "mod-a@1.0.0".into())]),
            integrity: HashMap::from([("mod-a".into(), "sha256:abc".into())]),
            signature: "sig".into(),
            created_at: Utc::now(),
        }
    }

    #[test]
    fn put_get_list_and_resolve_import() {
        let store = MemoryCatalogStore::new();
        assert!(store.list().is_empty());
        assert!(matches!(
            store.get("missing"),
            Err(FoundryError::NotFound(_))
        ));
        store.put(entry("cat-1")).unwrap();
        store.put(entry("cat-2")).unwrap();
        let got = store.get("cat-1").unwrap();
        assert_eq!(got.version, "1.0.0");
        assert_eq!(got.integrity["mod-a"], "sha256:abc");
        let mut ids: Vec<_> = store.list().iter().map(|e| e.id.clone()).collect();
        ids.sort();
        assert_eq!(ids, vec!["cat-1", "cat-2"]);
        assert_eq!(
            store.resolve_import("cat-1", "mod-a").unwrap(),
            "mod-a@1.0.0"
        );
        assert!(matches!(
            store.resolve_import("cat-1", "unknown"),
            Err(FoundryError::NotFound(_))
        ));
        assert!(matches!(
            store.resolve_import("nope", "mod-a"),
            Err(FoundryError::NotFound(_))
        ));
        // Re-putting the same id replaces rather than duplicates.
        let mut replacement = entry("cat-1");
        replacement.version = "2.0.0".into();
        store.put(replacement).unwrap();
        assert_eq!(store.get("cat-1").unwrap().version, "2.0.0");
        assert_eq!(store.list().len(), 2);
    }

    #[test]
    fn empty_id_is_rejected() {
        let store = MemoryCatalogStore::new();
        assert!(matches!(
            store.put(entry("")),
            Err(FoundryError::BadRequest(_))
        ));
        assert!(store.list().is_empty());
    }

    #[test]
    fn entry_serde_defaults_for_optional_maps() {
        let parsed: CatalogEntry = serde_json::from_value(serde_json::json!({
            "id": "c", "version": "0.1", "created_at": "2026-01-01T00:00:00Z"
        }))
        .unwrap();
        assert!(parsed.imports.is_empty());
        assert!(parsed.integrity.is_empty());
        assert!(parsed.signature.is_empty());
    }
}
