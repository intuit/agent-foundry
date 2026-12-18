//! Storage contracts for modules, workflow runs, schedules and access grants.
//!
//! [`FullStore`] is implemented by [`MemoryStore`], [`SqliteStore`] and
//! [`PostgresStore`]. The in-memory implementation lasts for one process.

pub mod memory;
pub mod metrics;
pub mod postgres;
pub mod sqlite;
pub mod traits;
pub mod types;

pub use memory::MemoryStore;
pub use metrics::{DBMetricsSnapshot, get_db_metrics, record_tx_retry};
pub use postgres::PostgresStore;
pub use sqlite::SqliteStore;
pub use traits::FullStore;
pub use types::*;
