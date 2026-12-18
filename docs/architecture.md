# How Agent Foundry runs a workflow

A workflow names the tools to run and the conditions that connect them. The gateway accepts the request, the workflow engine decides which nodes are ready, and Wasmtime executes each module. The host controls access to storage and external services.

```mermaid
flowchart TB
    client["CLI · Rust SDK · HTTP clients"] --> gateway
    agent["MCP client"] -->|HTTP| gateway
    agent -->|stdio| proxy["foundry-mcp"]
    proxy -->|HTTP| gateway
    gateway["Gateway · identity and authorization"] -->|run a graph| workflow["Workflow engine"]
    gateway -->|invoke one tool| engine["Wasmtime"]
    gateway -->|register a module| registry["Ingot registry"]
    workflow -->|ready nodes| engine
    registry -->|module and limits| engine
    engine -->|permitted calls| host["Host functions and bindings"]
    workflow <-->|runs and snapshots| store[("Memory · SQLite · PostgreSQL")]
    gateway <-->|definitions and grants| store
    scheduler["Scheduler"] -->|due invocations| engine
    gateway --> preview["Live previews and project drafts"]
```

The diagram shows the default single process. A direct tool invocation skips graph scheduling. Preview files and project drafts have a separate lifetime from workflow snapshots.

## Follow an event through the graph

The [event routing example](../examples/README.md#route-an-event-to-one-of-two-queues) shows how data and control move through the runtime.

1. **Register.** The [gateway](../crates/foundry-gateway/src/ingots.rs) decodes the module, checks compilation and resource limits, and stores its bytes by hash. The registry makes the active version available by name.
2. **Start.** A client submits JSON to `POST /workflows/route-event/run`. The gateway checks the caller's permission to invoke the workflow. It returns a run ID unless the caller requests a synchronous wait.
3. **Execute.** The [workflow engine](../crates/foundry-workflow/src/engine.rs) resolves the first node, checks access to the ingot and calls the [WebAssembly engine](../crates/foundry-engine/src/lib.rs). The module reads the input length and returns a JSON decision.
4. **Branch.** Each outgoing edge tests `$.steps.measure.output.large`. One destination runs, and the other appears as skipped. The selected step records its output and the module hash.
5. **Inspect.** Read the run to see step results. Use the [snapshot endpoints](api.md#workflows-and-runs) to inspect saved state or start a fork without changing the original run.

## Choose what survives a restart

| State | Where it lives | After restart |
| --- | --- | --- |
| Ingot bytes, workflow definitions, run snapshots, schedules and grants | [Snapshot store](../crates/foundry-snapshot/src/traits.rs) | Retained with SQLite or PostgreSQL. A memory store starts empty. |
| Active modules and workflow definitions | Process-local registry and caches | Rebuilt from the selected store at startup. |
| Preview sources, bundles and publish history | [Preview manager](../crates/foundry-preview/src/lib.rs) | Cleared, even with a SQL store. |
| Optional file projects, edits and verification results | [Workspace store](../crates/foundry-workspace/src/lib.rs) | Cleared. Export files you need to keep. |

A **staging workspace** groups draft ingots and workflows for promotion. A **project draft** holds editable files. A **preview publication** records a bundle of artifacts. Each has its own [API](api.md) and version history.

## Split work across processes

The [server](../crates/foundry-server/src/main.rs) reads `FOUNDRY_ROLE`. The default `all` handles API calls and schedules in one process. Set `FOUNDRY_DISTRIBUTED=1` to exercise queued execution with all roles enabled, or run separate processes.

| Role | Responsibility |
| --- | --- |
| `api` | Serve HTTP and MCP, handle direct invocations and enqueue workflow runs. |
| `scheduler` | Evaluate UTC schedules and enqueue due invocations. |
| `runner` | Claim queued work, renew leases and recover expired runs. |

Split roles require a shared SQL store. Use PostgreSQL for separate hosts. Give each process a unique `FOUNDRY_POD_NAME` without a colon. Workers expose probes and metrics. Route application traffic to the API. The standalone scheduler uses an always-leader elector, so run one active scheduler.

## Host boundaries

Treat module registration as a privileged operation. Configure per-module limits and allow only the host functions and network destinations a tool needs. A saved snapshot can restore workflow state. It cannot undo an external request that already succeeded. Give externally visible writes stable idempotency keys when supporting retries or recovery.

See [deployment boundaries](../README.md#deployment-boundaries) for authentication, network policy and preview isolation.
