use std::collections::{HashMap, HashSet, VecDeque};

use chrono::{DateTime, Utc};
use foundry_core::{FoundryError, Result};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Workflow {
    pub name: String,
    #[serde(default)]
    pub version: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub owner: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<Step>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nodes: Vec<Node>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<Edge>,
    #[serde(default = "default_on_failure")]
    pub on_failure: String, // "stop" | "continue"
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: i64,
    #[serde(default = "default_max_concurrency")]
    pub max_concurrency: usize,
    #[serde(default = "Utc::now")]
    pub created_at: DateTime<Utc>,
    #[serde(default = "Utc::now")]
    pub updated_at: DateTime<Utc>,
}

fn default_on_failure() -> String {
    "stop".into()
}
fn default_timeout_ms() -> i64 {
    300_000
}
fn default_max_concurrency() -> usize {
    16
}

fn deserialize_explicit_null<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Value>, D::Error>
where
    D: Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Step {
    pub name: String,
    pub ingot: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_explicit_null"
    )]
    pub input: Option<Value>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub input_from: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub condition: String,
    #[serde(default)]
    pub parallel: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Node {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingot: Option<IngotRef>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub wasm_url: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub wasm_sha256: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub wasm_inline: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_explicit_null"
    )]
    pub input: Option<Value>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub input_from: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub condition: String,
    #[serde(default)]
    pub parallel: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub trigger: String, // all_success | any_success | all_done | none_failed | any_failure
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub idempotency_key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Edge {
    pub from: String,
    pub to: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub when: String,
}

/// Discriminated ingot reference accepting either `"name"` or `{"name":"foo","version":2}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngotRef {
    pub name: String,
    pub version: i32,
}

impl Serialize for IngotRef {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        if self.version == 0 {
            serializer.serialize_str(&self.name)
        } else {
            #[derive(Serialize)]
            struct Obj<'a> {
                name: &'a str,
                version: i32,
            }
            Obj {
                name: &self.name,
                version: self.version,
            }
            .serialize(serializer)
        }
    }
}

impl<'de> Deserialize<'de> for IngotRef {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Str(String),
            Obj {
                name: String,
                #[serde(default)]
                version: i32,
            },
        }
        match Raw::deserialize(deserializer)? {
            Raw::Str(name) => Ok(Self { name, version: 0 }),
            Raw::Obj { name, version } => Ok(Self { name, version }),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkflowRun {
    pub id: String,
    pub workflow: String,
    pub status: String, // pending | running | paused | completed | failed | cancelled
    pub input: Value,
    pub started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    pub duration_ms: i64,
    pub steps: Vec<StepResult>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub started_by: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StepResult {
    pub name: String,
    pub status: String, // completed | failed | skipped
    pub duration_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error_code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub module_hash: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inbound_edges_fired: Vec<String>,
}

impl Workflow {
    /// Lowers legacy `steps:` into `nodes:` + `edges:` and validates the DAG.
    pub fn normalize_and_validate(&mut self) -> Result<()> {
        if self.name.trim().is_empty() {
            return Err(FoundryError::BadRequest("workflow name is required".into()));
        }
        if !self.steps.is_empty() && !self.nodes.is_empty() {
            return Err(FoundryError::BadRequest(
                "workflow cannot specify both steps and nodes".into(),
            ));
        }
        if !self.steps.is_empty() {
            let mut nodes = Vec::with_capacity(self.steps.len());
            let mut edges = Vec::new();
            for (idx, step) in self.steps.iter().enumerate() {
                nodes.push(Node {
                    name: step.name.clone(),
                    ingot: Some(IngotRef {
                        name: step.ingot.clone(),
                        version: 0,
                    }),
                    wasm_url: String::new(),
                    wasm_sha256: String::new(),
                    wasm_inline: String::new(),
                    input: step.input.clone(),
                    input_from: step.input_from.clone(),
                    condition: step.condition.clone(),
                    parallel: step.parallel,
                    trigger: "all_success".into(),
                    idempotency_key: String::new(),
                });
                if idx > 0 {
                    edges.push(Edge {
                        from: self.steps[idx - 1].name.clone(),
                        to: step.name.clone(),
                        when: String::new(),
                    });
                }
            }
            self.nodes = nodes;
            self.edges = edges;
            // Clear legacy `steps` so the workflow serializes in one canonical DAG form.
            self.steps.clear();
        }

        if self.nodes.is_empty() {
            return Err(FoundryError::BadRequest(
                "workflow must define at least one step or node".into(),
            ));
        }
        if self.on_failure.is_empty() {
            self.on_failure = "stop".into();
        }
        if !matches!(self.on_failure.as_str(), "stop" | "continue") {
            return Err(FoundryError::BadRequest(format!(
                "invalid on_failure {:?}",
                self.on_failure
            )));
        }
        if self.timeout_ms <= 0 {
            self.timeout_ms = 300_000;
        }
        if self.max_concurrency == 0 {
            self.max_concurrency = 16;
        }
        if self.max_concurrency > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(FoundryError::BadRequest(format!(
                "max_concurrency {} exceeds supported limit {}",
                self.max_concurrency,
                tokio::sync::Semaphore::MAX_PERMITS
            )));
        }

        let mut seen = HashSet::new();
        for node in &mut self.nodes {
            if node.name.trim().is_empty() {
                return Err(FoundryError::BadRequest("node name is required".into()));
            }
            if !seen.insert(node.name.clone()) {
                return Err(FoundryError::BadRequest(format!(
                    "duplicate node name {:?}",
                    node.name
                )));
            }
            let sources = usize::from(node.ingot.is_some())
                + usize::from(!node.wasm_url.is_empty())
                + usize::from(!node.wasm_inline.is_empty());
            if sources != 1 {
                return Err(FoundryError::BadRequest(format!(
                    "node {:?} must specify exactly one of ingot, wasm_url, or wasm_inline",
                    node.name
                )));
            }
            if !node.wasm_url.is_empty() && node.wasm_sha256.is_empty() {
                return Err(FoundryError::BadRequest(format!(
                    "node {:?} with wasm_url requires wasm_sha256",
                    node.name
                )));
            }
            if node.input.is_some() && !node.input_from.is_empty() {
                return Err(FoundryError::BadRequest(format!(
                    "node {:?} cannot set both input and input_from",
                    node.name
                )));
            }
            if !node.condition.trim().is_empty() {
                crate::condition::validate_condition(&node.condition)?;
            }
            if node.trigger.is_empty() {
                node.trigger = "all_success".into();
            }
            if !matches!(
                node.trigger.as_str(),
                "all_success" | "any_success" | "all_done" | "none_failed" | "any_failure"
            ) {
                return Err(FoundryError::BadRequest(format!(
                    "node {:?} has invalid trigger {:?}",
                    node.name, node.trigger
                )));
            }
        }

        // Validate edges and check DAG acyclicity via Kahn's algorithm.
        let mut indegree: HashMap<&str, usize> =
            self.nodes.iter().map(|n| (n.name.as_str(), 0)).collect();
        let mut adj: HashMap<&str, Vec<&str>> = HashMap::new();
        let mut seen_edges: HashSet<(&str, &str)> = HashSet::new();
        for edge in &self.edges {
            if !seen.contains(&edge.from) || !seen.contains(&edge.to) {
                return Err(FoundryError::BadRequest(format!(
                    "edge {:?} -> {:?} references unknown node",
                    edge.from, edge.to
                )));
            }
            if edge.from == edge.to {
                return Err(FoundryError::BadRequest(format!(
                    "self-loop on node {:?}",
                    edge.from
                )));
            }
            if !seen_edges.insert((edge.from.as_str(), edge.to.as_str())) {
                return Err(FoundryError::BadRequest(format!(
                    "duplicate edge {:?} -> {:?}",
                    edge.from, edge.to
                )));
            }
            if !edge.when.trim().is_empty() {
                crate::condition::validate_condition(&edge.when)?;
            }
            adj.entry(edge.from.as_str())
                .or_default()
                .push(edge.to.as_str());
            *indegree.get_mut(edge.to.as_str()).unwrap() += 1;
        }
        let mut q: VecDeque<&str> = indegree
            .iter()
            .filter(|(_, d)| **d == 0)
            .map(|(k, _)| *k)
            .collect();
        let mut visited = 0usize;
        while let Some(u) = q.pop_front() {
            visited += 1;
            if let Some(nbrs) = adj.get(u) {
                for &v in nbrs {
                    let d = indegree.get_mut(v).unwrap();
                    *d -= 1;
                    if *d == 0 {
                        q.push_back(v);
                    }
                }
            }
        }
        if visited != self.nodes.len() {
            return Err(FoundryError::BadRequest(
                "workflow DAG contains a cycle".into(),
            ));
        }

        Ok(())
    }

    pub fn referenced_ingots(&self) -> Vec<String> {
        let mut set = HashSet::new();
        for n in &self.nodes {
            if let Some(r) = &n.ingot {
                set.insert(r.name.clone());
            }
        }
        let mut out: Vec<String> = set.into_iter().collect();
        out.sort();
        out
    }
}

#[cfg(test)]
mod validation_tests {
    use super::*;
    use serde_json::json;

    fn node(name: &str) -> Node {
        Node {
            name: name.into(),
            ingot: Some(IngotRef {
                name: "echo".into(),
                version: 0,
            }),
            wasm_url: String::new(),
            wasm_sha256: String::new(),
            wasm_inline: String::new(),
            input: None,
            input_from: String::new(),
            condition: String::new(),
            parallel: false,
            trigger: String::new(),
            idempotency_key: String::new(),
        }
    }

    fn workflow(nodes: Vec<Node>, edges: Vec<Edge>) -> Workflow {
        Workflow {
            name: "test".into(),
            version: 0,
            owner: String::new(),
            steps: vec![],
            nodes,
            edges,
            on_failure: String::new(),
            timeout_ms: 0,
            max_concurrency: 0,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        }
    }

    #[test]
    fn legacy_steps_normalize_and_referenced_ingots_are_sorted_unique() {
        let mut wf = workflow(vec![], vec![]);
        wf.steps = vec![
            Step {
                name: "a".into(),
                ingot: "z".into(),
                input: Some(json!(null)),
                input_from: String::new(),
                condition: String::new(),
                parallel: false,
            },
            Step {
                name: "b".into(),
                ingot: "a".into(),
                input: None,
                input_from: String::new(),
                condition: String::new(),
                parallel: true,
            },
            Step {
                name: "c".into(),
                ingot: "z".into(),
                input: None,
                input_from: String::new(),
                condition: String::new(),
                parallel: false,
            },
        ];
        wf.normalize_and_validate().unwrap();
        assert!(wf.steps.is_empty());
        assert_eq!(wf.edges.len(), 2);
        assert_eq!(wf.referenced_ingots(), vec!["a", "z"]);
        assert_eq!(wf.nodes[0].input, Some(json!(null)));
    }

    #[test]
    fn validation_rejects_duplicate_nodes_bad_sources_and_cycles() {
        let mut duplicate = workflow(vec![node("a"), node("a")], vec![]);
        assert!(duplicate.normalize_and_validate().is_err());
        let mut source = node("a");
        source.ingot = None;
        let mut bad_source = workflow(vec![source], vec![]);
        assert!(bad_source.normalize_and_validate().is_err());
        let mut cycle = workflow(
            vec![node("a"), node("b")],
            vec![
                Edge {
                    from: "a".into(),
                    to: "b".into(),
                    when: String::new(),
                },
                Edge {
                    from: "b".into(),
                    to: "a".into(),
                    when: String::new(),
                },
            ],
        );
        assert!(cycle.normalize_and_validate().is_err());
    }

    #[test]
    fn ingot_reference_accepts_both_wire_forms() {
        let by_name: IngotRef = serde_json::from_value(json!("echo")).unwrap();
        let pinned: IngotRef = serde_json::from_value(json!({"name":"echo","version":3})).unwrap();
        assert_eq!(
            by_name,
            IngotRef {
                name: "echo".into(),
                version: 0
            }
        );
        assert_eq!(
            serde_json::to_value(pinned).unwrap(),
            json!({"name":"echo","version":3})
        );
    }

    fn edge(from: &str, to: &str) -> Edge {
        Edge {
            from: from.into(),
            to: to.into(),
            when: String::new(),
        }
    }

    #[test]
    fn validation_rejects_remaining_wire_and_graph_branches() {
        // Empty workflow name.
        let mut wf = workflow(vec![node("a")], vec![]);
        wf.name = "  ".into();
        assert!(wf.normalize_and_validate().is_err());
        // Both legacy steps and nodes.
        let mut wf = workflow(vec![node("a")], vec![]);
        wf.steps = vec![Step {
            name: "s".into(),
            ingot: "echo".into(),
            input: None,
            input_from: String::new(),
            condition: String::new(),
            parallel: false,
        }];
        assert!(wf.normalize_and_validate().is_err());
        // No nodes at all.
        assert!(workflow(vec![], vec![]).normalize_and_validate().is_err());
        // Bad on_failure.
        let mut wf = workflow(vec![node("a")], vec![]);
        wf.on_failure = "explode".into();
        assert!(wf.normalize_and_validate().is_err());
        // Excessive concurrency.
        let mut wf = workflow(vec![node("a")], vec![]);
        wf.max_concurrency = usize::MAX;
        assert!(wf.normalize_and_validate().is_err());
        // Empty node name.
        let mut wf = workflow(vec![node("a")], vec![]);
        wf.nodes[0].name = " ".into();
        assert!(wf.normalize_and_validate().is_err());
        // Two module sources on one node.
        let mut both = node("a");
        both.wasm_inline = "(module)".into();
        assert!(
            workflow(vec![both], vec![])
                .normalize_and_validate()
                .is_err()
        );
        // wasm_url without checksum.
        let mut url_node = node("a");
        url_node.ingot = None;
        url_node.wasm_url = "https://example.test/m.wasm".into();
        assert!(
            workflow(vec![url_node], vec![])
                .normalize_and_validate()
                .is_err()
        );
        // input and input_from together.
        let mut conflict = node("a");
        conflict.input = Some(json!(1));
        conflict.input_from = "$.x".into();
        assert!(
            workflow(vec![conflict], vec![])
                .normalize_and_validate()
                .is_err()
        );
        // Bad node condition / trigger.
        let mut bad_cond = node("a");
        bad_cond.condition = "$.a ==".into();
        assert!(
            workflow(vec![bad_cond], vec![])
                .normalize_and_validate()
                .is_err()
        );
        let mut bad_trigger = node("a");
        bad_trigger.trigger = "whenever".into();
        assert!(
            workflow(vec![bad_trigger], vec![])
                .normalize_and_validate()
                .is_err()
        );
    }

    #[test]
    fn validation_rejects_bad_edges_and_applies_defaults() {
        // Unknown endpoint, self-loop, duplicate edge, bad edge condition.
        assert!(
            workflow(vec![node("a")], vec![edge("a", "ghost")])
                .normalize_and_validate()
                .is_err()
        );
        assert!(
            workflow(vec![node("a")], vec![edge("a", "a")])
                .normalize_and_validate()
                .is_err()
        );
        assert!(
            workflow(
                vec![node("a"), node("b")],
                vec![edge("a", "b"), edge("a", "b")]
            )
            .normalize_and_validate()
            .is_err()
        );
        let mut bad_when = edge("a", "b");
        bad_when.when = "$.x ==".into();
        assert!(
            workflow(vec![node("a"), node("b")], vec![bad_when])
                .normalize_and_validate()
                .is_err()
        );

        // Valid graph: defaults repaired, empty trigger defaulted, wasm_url source ok.
        let mut url_node = node("b");
        url_node.ingot = None;
        url_node.wasm_url = "https://example.test/m.wasm".into();
        url_node.wasm_sha256 = "deadbeef".into();
        let mut wf = workflow(vec![node("a"), url_node], vec![edge("a", "b")]);
        wf.normalize_and_validate().unwrap();
        assert_eq!(wf.on_failure, "stop");
        assert_eq!(wf.timeout_ms, 300_000);
        assert_eq!(wf.max_concurrency, 16);
        assert_eq!(wf.nodes[0].trigger, "all_success");
        assert_eq!(wf.referenced_ingots(), vec!["echo"]);
    }
}
