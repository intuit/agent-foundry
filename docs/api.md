# Agent Foundry HTTP API

Use `http://127.0.0.1:8080` for a default local server. Start with the [quickstart](../README.md#quickstart) to register `echo` and `echo-pipeline`. The full API runs on the `all` and `api` roles. The `runner` and `scheduler` roles serve only probes and metrics.

- Send JSON with `Content-Type: application/json` unless a route takes raw bytes. The gateway sets a 16 MiB request body limit. Base64 encoding counts toward this limit.
- For static JWT, OIDC and session authentication, send `Authorization: Bearer <token>`. Session tokens are restricted to `/whoami`, the session's preview path and scoped MCP tools. See [deployment boundaries](../README.md#deployment-boundaries) before allowing remote access.
- Replace path parameters such as `{name}` with URL-encoded values. A field marked `{*path}` can span multiple path segments.
- Gateway errors generally contain `{"error":"..."}`. HTTP 400 indicates invalid input, 401 missing or invalid credentials, 403 denied access, 404 a missing or hidden resource, and 409 a conflict. A quota violation returns 429. Check the run's own status even when HTTP succeeds.

## Ingots

An ingot is a named, versioned WebAssembly module. [Registration and invocation handlers](../crates/foundry-gateway/src/ingots.rs) use the [registry types](../crates/foundry-core/src/registry.rs).

| Method and path | Request and result |
| --- | --- |
| `POST /ingots` | Send `name` and standard base64 in `wasm_base64`. Optional fields include `language` and `resource_limits`. Returns 201 with the new version. The `mod_` prefix is reserved. |
| `GET /ingots` · `GET /ingots/{name}` | List visible modules or read a single definition. |
| `PUT /ingots/{name}` · `DELETE /ingots/{name}` | Replace module bytes with `wasm_base64` or remove the active registration. |
| `POST /ingots/{name}/invoke` | Pass the body bytes directly to the module. The response carries the module's output bytes. |
| `GET /ingots/{name}/invoke` | Pass the query parameters as a JSON object of string values. |
| `GET /host-fns` | Inspect available WebAssembly host functions. |

```sh
base=http://127.0.0.1:8080
curl -fsS "$base/ingots/echo/invoke" -H 'Content-Type: application/json' \
  -d '{"event":"ping"}'
```

The echo module returns `{"event":"ping"}`. Resource limits default to 64 MiB of memory and 5,000 ms. Set `resource_limits.memory_mb` and `resource_limits.timeout_ms` at registration to request other limits within the host's ceilings.

## Workflows and runs

Use the [two-node graph](../examples/echo-pipeline.json) as a starting point. Each node has a unique name and one module source. Use `ingot` for a registered name, `wasm_inline` for base64 bytes, or `wasm_url` with `wasm_sha256` for a remote module. The [routing graph](../examples/route-event.json) shows conditional edges.

| Method and path | Behavior |
| --- | --- |
| `POST /workflows` · `GET /workflows` | Create a graph with `name`, `nodes` and `edges`, or list visible definitions. The `wf_` prefix is reserved. |
| `GET /workflows/{name}` · `PUT /workflows/{name}` · `DELETE /workflows/{name}` | Read, replace or remove a definition. |
| `POST /workflows/{name}/run` | Send the run input directly as JSON. By default, 202 returns a receipt with `run_id`. Add `?wait=true` to wait for the status to reach `completed`, `failed`, `cancelled` or `paused`. |
| `GET /workflows/{name}/runs` | List runs visible to the caller. |

```sh
curl -fsS "$base/workflows/echo-pipeline/run?wait=true" \
  -H 'Content-Type: application/json' -d '{"event":"ping"}'
```

Read `status`, `steps` and any `error` on the returned run. A successful example has `status` equal to `completed`. The default wait limit is 300 seconds. For long jobs, keep the asynchronous receipt and poll its ID.

All suffixes below follow `/workflows/{name}/runs/{run_id}`.

| Method and suffix | Behavior |
| --- | --- |
| `GET` with no suffix | Inspect the run, including each step's status and available output. |
| `POST /pause` · `POST /resume` · `POST /cancel` | Request a state change. Read the run again to check progress. |
| `GET /snapshots` · `GET /snapshots/{snapshot_id}` | List snapshot metadata or read a saved snapshot. |
| `POST /fork` | Start a separate run. The optional JSON object accepts `from_snapshot`, `input` and `node_overrides`. |

See [workflow routes](../crates/foundry-gateway/src/workflows.rs) and [graph and result types](../crates/foundry-workflow/src/model.rs).

## Schedules

`POST /schedules` creates a recurring ingot invocation. Supply `name`, `ingot` and a five-field UTC `cron` expression. Optional settings include `input`, `enabled` and `retry_policy`. Each cron field accepts a number, `*` or a step such as `*/15`. Use the returned ID for subsequent operations.

| Method and path | Behavior |
| --- | --- |
| `GET /schedules` · `GET /schedules/{id}` | List schedules or inspect one. |
| `PUT /schedules/{id}` · `DELETE /schedules/{id}` | Change settings or delete the schedule. |
| `POST /schedules/{id}/trigger` | Execute immediately and return a schedule run. Check its `status` and `output` or `error`. |

Try the [hourly heartbeat](../examples/README.md#schedule-a-heartbeat-and-trigger-it-immediately).

## MCP

The HTTP gateway takes JSON-RPC requests at `POST /mcp`. With the quickstart module installed, call the tool directly.

```sh
curl -fsS "$base/mcp" -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"ingot:echo","arguments":{"event":"ping"}}}'
```

Use `tools/list` to discover the tools available to the caller. The [stdio executable](../crates/foundry-mcp-bin/src/main.rs) connects to the gateway over HTTP. Its generic `foundry_invoke_ingot` tool takes `name` and `input`. The optional [Golem bridge](../integrations/golem-foundry/README.md) exposes publish, history and rollback for an authorized app session.

## Preview apps

The following paths are relative to `/preview/{app}`. Preview state lives in the serving process. See the [publish and rollback example](../examples/README.md#publish-a-preview-and-roll-back-a-change).

| Method and suffix | Behavior |
| --- | --- |
| `PUT` with no suffix | Register an app. The JSON body accepts `template` and `import_map`. |
| `GET /` · `GET /ssg` | Render the preview page. |
| `POST /source/{*path}` · `POST /hot/{*path}` | Send the source file as raw text. |
| `POST /revision` | Submit a `files` map and an optional numeric `revision`. |
| `GET /module/{*path}` · `GET /snapshot/{hash}/{*path}` | Read the current module or a published artifact by bundle hash. |
| `GET /events` · `GET /errors` | Subscribe to server-sent events or read build and client errors. |
| `POST /client-error` · `POST /module-status` · `GET /module-status` | Report a client failure or update and inspect module state. |
| `POST /publish` · `GET /publishes` | Publish a bundle or list versions and hashes. |
| `POST /rollback` | Send `{"to_version":1}` to append a publication referencing version 1. |

The [preview router](../crates/foundry-gateway/src/preview.rs) also defines asset paths, lifecycle aliases and the `/apps/` renderer.

## Staging and the version catalog

[Staging](../crates/foundry-gateway/src/staging.rs) groups changes to runtime definitions. Create a staging workspace with `POST /v1/workspaces` and a body such as `{"display":"Review"}`. Use `GET /v1/workspaces` to list workspaces and `GET`, `PUT` or `DELETE` on `/v1/workspaces/{id}` for an individual workspace.

- Select draft definitions with `?stage=draft&workspace={id}` on `/v1/ingots` and `/v1/workflows`. Omit both parameters for production. You can invoke a draft ingot. Workflow execution requires a production definition.
- Read or update policy with `GET` or `PUT /v1/stages/{stage}`.
- Send `workspace` and `workflow` to `POST /v1/publish/preview` to inspect a plan. `POST /v1/publish` commits it and accepts an optional `expect_target_version`.
- List publications with `GET /v1/publishes?workflow={name}`. Send `workflow` and `to_version` to `POST /v1/rollback` to restore an earlier publication.

The [catalog](../crates/foundry-gateway/src/workflows.rs) uses IDs under `/v1/foundry`. Use `POST` or `GET` on `/modules` and `/workflows` to create or list entries. Append `/{id}` to read one, and `/{id}/versions` to create or list versions. Read a version at `/module-versions/{id}` or `/workflow-versions/{id}`. A workflow version references a runtime workflow by name. Submit input to `POST /workflow-versions/{id}/runs` and poll `GET /runs/{id}`.

## File projects and drafts

Set `FOUNDRY_WORKSPACE_API=1` to use the [in-memory file API](../crates/foundry-gateway/src/workspace_api.rs). A project draft belongs to a project and has its own revision history.

1. `POST /v1/projects` accepts a `files` map and optional `id` and `catalog_id`. Create a draft with `POST /v1/projects/{project}/drafts`.
2. Under `/v1/drafts/{draft}`, use `GET /files`, `GET /files/{*path}` and `POST /search` with a `query`.
3. `POST /patches` accepts `base_revision`, `operations` and an optional `idempotency_key`. See the [patch types](../crates/foundry-workspace/src/lib.rs).
4. `POST /verifications` starts verification. Inspect a job at `GET /v1/verifications/{job}`. Use `POST /previews` or `POST /publish` on the draft for its next step.

Workspace tools also accept JSON-RPC at `POST /v1/workspace/mcp`.

## Identity and health

`GET /whoami` returns the active subject and groups. For [access grants](../crates/foundry-gateway/src/auth_routes.rs), append `/grants` to an ingot, workflow, schedule or staging workspace path. List with GET, create with POST using `grantee_id`, `grantee_type` and `role`, and revoke with `DELETE /grants/{grant_id}` under that resource. Roles are `viewer`, `invoker`, `editor` and `owner`.

Use `GET` or `POST /groups` to list or create groups. Read or delete a group at `/groups/{id}`. List or add members at `/groups/{id}/members` with GET or POST. Adding a member takes a `subject`. Remove one with `DELETE /groups/{id}/members/{subject}`.

The gateway exempts these routes from application authentication. Restrict access at the network boundary.

| Route | Meaning |
| --- | --- |
| `GET /health` · `GET /healthz` | Basic JSON health response. Workers expose the `/healthz` spelling. |
| `GET /livez` | Process liveness. |
| `GET /readyz` | Storage ping with a 200 ms timeout. Returns 503 when unavailable. |
| `GET /metrics` | Text metrics for monitoring. |
