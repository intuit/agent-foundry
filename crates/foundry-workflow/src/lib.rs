//! Workflow graphs, module resolution and resumable execution.
//!
//! A [`Workflow`] connects [`Node`] values with conditional [`Edge`] values.
//! [`WorkflowEngine`] drives runs and records progress for recovery and forks.

pub mod condition;
pub mod engine;
pub mod metrics;
pub mod model;
pub mod resolver;

pub use condition::{evaluate_condition, resolve_jsonpath};
pub use engine::{ForkOptions, WorkflowEngine};
pub use metrics::{RunMetricsSnapshot, get_run_metrics};
pub use model::{Edge, IngotRef, Node, Step, StepResult, Workflow, WorkflowRun};
pub use resolver::{ModuleResolver, ResolvedModule};
