use std::collections::HashMap;
use std::sync::{OnceLock, RwLock};

#[derive(Debug, Clone, Default)]
pub struct DBMetricsSnapshot {
    pub tx_retries_by_op: HashMap<String, u64>,
}

fn metrics_map() -> &'static RwLock<HashMap<String, u64>> {
    static MAP: OnceLock<RwLock<HashMap<String, u64>>> = OnceLock::new();
    MAP.get_or_init(|| RwLock::new(HashMap::new()))
}

pub fn record_tx_retry(op: &str) {
    if let Ok(mut guard) = metrics_map().write() {
        *guard.entry(op.to_string()).or_insert(0) += 1;
    }
}

pub fn get_db_metrics() -> DBMetricsSnapshot {
    let tx_retries_by_op = metrics_map().read().map(|g| g.clone()).unwrap_or_default();
    DBMetricsSnapshot { tx_retries_by_op }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tx_retries_are_counted_per_op() {
        // Global counters: assert deltas so parallel tests cannot flake this.
        let before = get_db_metrics()
            .tx_retries_by_op
            .get("test-op")
            .copied()
            .unwrap_or(0);
        record_tx_retry("test-op");
        record_tx_retry("test-op");
        record_tx_retry("test-other-op");
        let after = get_db_metrics();
        assert_eq!(
            after.tx_retries_by_op.get("test-op").copied().unwrap_or(0),
            before + 2
        );
        assert!(
            after
                .tx_retries_by_op
                .get("test-other-op")
                .copied()
                .unwrap_or(0)
                >= 1
        );
    }
}
