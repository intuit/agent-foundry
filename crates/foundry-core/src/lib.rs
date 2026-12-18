//! Types shared by the WebAssembly runtime, workflow engine and gateway.
//!
//! An [`Ingot`] pairs versioned module bytes with [`ResourceLimits`].
//! The [`IngotRegistry`] holds the versions available to the running process.

pub mod binding;
pub mod catalog;
pub mod error;
pub mod hostfn;
pub mod registry;
pub mod role;

pub use error::{FoundryError, Result};
pub use registry::{CreateIngotRequest, Ingot, IngotRegistry, ResourceLimits};
pub use role::RuntimeRole;
